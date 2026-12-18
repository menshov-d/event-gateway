import { type ConfirmChannel } from 'amqplib';
import { type IncomingEvent, SCHEMA_VERSION } from '../events/model.js';
import { EVENTS_EXCHANGE } from './topology.js';
import { eventsPublished, publishDuration } from '../metrics/metrics.js';
import { logger } from '../config/logger.js';

const DEFAULT_CONFIRM_TIMEOUT_MS = 10_000;

// Публикация события в ВЫХОДНОЙ exchange `events` с routing key = accessPointId.
// Используется консьюмером для рассылки подписчикам после успешной записи в БД.
//
// Сообщение persistent и подтверждается брокером (publisher confirm): промис
// resolve выполняется только после подтверждения.
//
// `mandatory` по умолчанию false: у выходного exchange может не быть привязанных
// очередей подписчиков, и это нормально (pub/sub — сообщение без подписчиков
// отбрасывается). Если включить mandatory, отсутствие подписчиков приводило бы к
// «возврату» сообщения и повторным попыткам вплоть до DLQ.
//
// Канал запрашивается лениво через getChannel(): после реконнекта MqConnection
// подменяет канал, и publisher должен работать с актуальным, а не с закрытым.
export class Publisher {
    private readonly pending = new Map<string, (err: Error) => void>();
    private bound?: ConfirmChannel;

    constructor(
        private readonly getChannel: () => ConfirmChannel,
        private readonly confirmTimeoutMs = DEFAULT_CONFIRM_TIMEOUT_MS,
        private readonly mandatory = false,
    ) { }

    private channel(): ConfirmChannel {
        const ch = this.getChannel();
        if (ch !== this.bound) {
            this.bound = ch;
            ch.on('return', (msg) => {
                const messageId = String(msg.properties.messageId ?? '');
                logger.error('сообщение возвращено как немаршрутизируемое', { messageId });
                const reject = messageId ? this.pending.get(messageId) : undefined;
                reject?.(new Error('сообщение не маршрутизируется (нет привязанной очереди): ' + messageId));
            });
        }
        return ch;
    }

    async publish(event: IncomingEvent): Promise<void> {
        const channel = this.channel();
        const payload = Buffer.from(JSON.stringify(event));
        const headers: Record<string, unknown> = { 'x-schema-version': SCHEMA_VERSION };
        const startedAt = process.hrtime.bigint();

        await new Promise<void>((resolve, reject) => {
            let settled = false;
            const finish = (err?: Error | null): void => {
                if (settled) return;
                settled = true;
                clearTimeout(timer);
                this.pending.delete(event.eventId);
                if (err) {
                    reject(err);
                    return;
                }
                eventsPublished.inc();
                resolve();
            };
            const timer = setTimeout(
                () => finish(new Error('таймаут подтверждения публикации для события ' + event.eventId)),
                this.confirmTimeoutMs,
            );

            this.pending.set(event.eventId, (err) => finish(err));

            channel.publish(
                EVENTS_EXCHANGE,
                event.accessPointId,
                payload,
                {
                    persistent: true,
                    contentType: 'application/json',
                    messageId: event.eventId,
                    timestamp: Date.now(),
                    mandatory: this.mandatory,
                    headers,
                },
                finish,
            );
        });

        publishDuration.observe(Number(process.hrtime.bigint() - startedAt) / 1e9);
    }
}
