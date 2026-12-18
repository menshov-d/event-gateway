import { EventEmitter } from 'node:events';
import { connect, type Channel, type ConfirmChannel } from 'amqplib';
import { logger } from '../config/logger.js';

// Тип соединения, возвращаемый connect (в актуальных @types/amqplib — ChannelModel).
type ConnectionModel = Awaited<ReturnType<typeof connect>>;

// Публичный контракт MQ-соединения, используемый приложением и роутами.
// Каналы разнесены по назначению:
// - publisher (ConfirmChannel) — публикация с подтверждением брокера;
// - consumer (Channel) — чтение очереди с ручным ack;
// - reports (Channel) — независимый канал для мониторинга (checkQueue).
// Разделение изолирует подтверждения публикации и служебные запросы от потока
// чтения: ошибка/блокировка на одном канале не влияет на остальные.
export interface Mq {
    readonly publisher: ConfirmChannel;
    readonly consumer: Channel;
    readonly reports: Channel;
    close(): Promise<void>;
}

const INITIAL_RECONNECT_DELAY_MS = 1_000;
const MAX_RECONNECT_DELAY_MS = 30_000;

// Соединение с RabbitMQ с автоматическим переподключением.
//
// При обрыве (событие 'close' на connection) каналы обнуляются, а попытка
// переподключения планируется с экспоненциальной задержкой. После успешного
// восстановления эмитится событие 'reconnect' — на него подписывается сервер,
// чтобы повторно объявить топологию и возобновить консьюминг (см. server.ts).
export class MqConnection extends EventEmitter implements Mq {
    private connection: ConnectionModel | undefined;
    private _publisher: ConfirmChannel | undefined;
    private _consumer: Channel | undefined;
    private _reports: Channel | undefined;
    private closing = false;
    private reconnectAttempts = 0;
    private reconnectTimer: NodeJS.Timeout | undefined;

    constructor(private readonly url: string) {
        super();
    }

    get publisher(): ConfirmChannel {
        return this.mustGet(this._publisher, 'publisher');
    }

    get consumer(): Channel {
        return this.mustGet(this._consumer, 'consumer');
    }

    get reports(): Channel {
        return this.mustGet(this._reports, 'reports');
    }

    private mustGet<T>(value: T | undefined, name: string): T {
        if (!value) {
            throw new Error('Канал MQ "' + name + '" недоступен (соединение переподключается)');
        }
        return value;
    }

    /** Устанавливает соединение и создаёт каналы. Бросает ошибку при неудаче. */
    async connect(): Promise<void> {
        const connection = await connect(this.url);
        const publisher = await connection.createConfirmChannel();
        const consumer = await connection.createChannel();
        const reports = await connection.createChannel();

        connection.on('error', (err) => logger.error('ошибка соединения MQ', { error: err.message }));
        connection.on('close', () => this.onConnectionClose());

        const named: Array<[string, Channel]> = [
            ['publisher', publisher],
            ['consumer', consumer],
            ['reports', reports],
        ];
        for (const [name, ch] of named) {
            ch.on('error', (err) => logger.error('ошибка канала MQ', { channel: name, error: err.message }));
            ch.on('close', () => logger.warn('канал MQ закрыт', { channel: name }));
        }

        this.connection = connection;
        this._publisher = publisher;
        this._consumer = consumer;
        this._reports = reports;
    }

    private onConnectionClose(): void {
        this.connection = undefined;
        this._publisher = undefined;
        this._consumer = undefined;
        this._reports = undefined;
        if (this.closing) return;
        logger.warn('соединение MQ закрыто, планируется переподключение');
        this.scheduleReconnect();
    }

    private scheduleReconnect(): void {
        if (this.closing || this.reconnectTimer) return;
        const delay = Math.min(INITIAL_RECONNECT_DELAY_MS * 2 ** this.reconnectAttempts, MAX_RECONNECT_DELAY_MS);
        this.reconnectAttempts++;
        logger.info('переподключение MQ запланировано', { delayMs: delay, attempt: this.reconnectAttempts });
        this.reconnectTimer = setTimeout(() => {
            this.reconnectTimer = undefined;
            void this.attemptReconnect();
        }, delay);
    }

    private async attemptReconnect(): Promise<void> {
        if (this.closing) return;
        try {
            await this.connect();
            this.reconnectAttempts = 0;
            logger.info('соединение MQ восстановлено');
            await this.emitReconnect();
        } catch (err) {
            logger.error('не удалось переподключиться к MQ', { error: (err as Error).message });
            this.scheduleReconnect();
        }
    }

    // Слушатели 'reconnect' вызываются последовательно; ошибка одного не мешает
    // остальным (например, падение объявления топологии не блокирует перезапуск).
    private async emitReconnect(): Promise<void> {
        for (const listener of this.listeners('reconnect')) {
            try {
                await (listener as () => void | Promise<void>)();
            } catch (err) {
                logger.error('сбой обработчика переподключения MQ', { error: (err as Error).message });
            }
        }
    }

    async close(): Promise<void> {
        this.closing = true;
        if (this.reconnectTimer) {
            clearTimeout(this.reconnectTimer);
            this.reconnectTimer = undefined;
        }
        // Порядок закрытия: сначала каналы, затем соединение. channel.close()
        // дожидается обработки незаподтверждённых (unacked) сообщений.
        await closeQuietly(this._publisher);
        await closeQuietly(this._consumer);
        await closeQuietly(this._reports);
        await closeQuietly(this.connection);
        this.connection = this._publisher = this._consumer = this._reports = undefined;
    }
}

async function closeQuietly(closable?: { close(): Promise<void> }): Promise<void> {
    if (!closable) return;
    try {
        await closable.close();
    } catch {
        // Соединение могло быть уже закрыто (например, при обрыве связи с брокером).
    }
}

export async function connectMq(url: string): Promise<MqConnection> {
    const mq = new MqConnection(url);
    await mq.connect();
    return mq;
}
