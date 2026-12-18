import { type Channel, type ConsumeMessage } from 'amqplib';
import { MikroORM } from '@mikro-orm/core';
import { PostgreSqlDriver } from '@mikro-orm/postgresql';
import { type IncomingEvent, validateIncomingEvent, SCHEMA_VERSION } from '../events/model.js';
import { type Mq } from './connection.js';
import { type Publisher } from './publisher.js';
import {
    INBOUND_QUEUE,
    INBOUND_RETRY_QUEUE,
    IN_DLX_EXCHANGE,
    INBOUND_DLQ_ROUTING_KEY,
} from './topology.js';
import { eventsPersisted, eventsRetried, eventsDlq, eventsInvalid, persistBatchSize } from '../metrics/metrics.js';
import { logger } from '../config/logger.js';

const BATCH_SIZE = 100;
const FLUSH_INTERVAL_MS = 500;
const MAX_ATTEMPTS = 8;

interface PendingItem {
    msg: ConsumeMessage;
    event: IncomingEvent;
    receivedAt: string;
}

// Консьюмер входной очереди `events.inbound`: звено шины.
//
// На каждый батч: валидация → запись в PostgreSQL → перепубликация в выходной
// exchange `events` для подписчиков → ack. Только валидные и записанные события
// уходят подписчикам.
//
// Гарантии:
// - manual ack: сообщения подтверждаются только после COMMIT и публикации;
// - prefetch ограничивает число unacked сообщений (backpressure);
// - идемпотентность: `ON CONFLICT (event_id) DO NOTHING` (at-least-once → effectively-once);
// - retry: transient-ошибка → переотправка в `events.inbound.retry` (TTL) и ack оригинала;
// - DLQ: невалидное сообщение, несовместимая версия схемы или превышение
//   MAX_ATTEMPTS → `events.in.dlx` и ack (poison message не блокирует очередь).
export class PersistConsumer {
    private buffer: ConsumeMessage[] = [];
    private flushTimer: NodeJS.Timeout | undefined;
    private inFlight: Promise<void> = Promise.resolve();
    private consumerTag: string | undefined;
    private channel: Channel | undefined;
    private stopped = true;

    constructor(
        private readonly mq: Mq,
        private readonly orm: MikroORM<PostgreSqlDriver>,
        private readonly publisher: Publisher,
        private readonly batchSize = BATCH_SIZE,
        private readonly flushIntervalMs = FLUSH_INTERVAL_MS,
    ) { }

    async start(): Promise<void> {
        const channel = this.mq.consumer;
        this.channel = channel;
        this.stopped = false;
        await channel.prefetch(this.batchSize);
        const { consumerTag } = await channel.consume(INBOUND_QUEUE, (msg) => {
            if (!msg) return;
            this.buffer.push(msg);
            if (this.buffer.length >= this.batchSize) this.scheduleFlush();
        });
        this.consumerTag = consumerTag;
        this.flushTimer = setInterval(() => this.scheduleFlush(), this.flushIntervalMs);
        // Таймер не должен удерживать процесс живым (сервер держит loop сам).
        this.flushTimer.unref?.();
    }

    // Перезапуск после реконнекта: полностью останавливаемся и поднимаемся заново
    // на новом канале. Буфер выгружается в stop() до сброса ссылки на канал.
    async restart(): Promise<void> {
        await this.stop();
        await this.start();
    }

    async stop(): Promise<void> {
        this.stopped = true;
        if (this.flushTimer) {
            clearInterval(this.flushTimer);
            this.flushTimer = undefined;
        }
        if (this.consumerTag && this.channel) {
            try {
                await this.channel.cancel(this.consumerTag);
            } catch {
                // канал мог быть уже закрыт
            }
        }
        this.consumerTag = undefined;
        await this.inFlight;
        await this.flush();
    }

    private scheduleFlush(): void {
        if (this.stopped) return;
        this.inFlight = this.inFlight.then(() => this.flush()).catch(() => undefined);
    }

    private async flush(): Promise<void> {
        if (this.buffer.length === 0) return;
        const channel = this.channel;
        if (!channel) return;
        const batch = this.buffer;
        this.buffer = [];

        const valid: PendingItem[] = [];
        for (const msg of batch) {
            const requestId = this.header(msg, 'x-request-id');
            const version = this.schemaVersion(msg);
            if (version !== undefined && version > SCHEMA_VERSION) {
                eventsInvalid.inc();
                logger.warn('неподдерживаемая версия схемы', { messageId: msg.properties.messageId, version, requestId });
                this.toDlq(channel, msg, 'неподдерживаемая-версия-схемы:' + version);
                continue;
            }
            try {
                const event = validateIncomingEvent(JSON.parse(msg.content.toString()));
                valid.push({ msg, event, receivedAt: this.receivedAt(msg) });
            } catch (err) {
                eventsInvalid.inc();
                logger.warn('невалидное сообщение', { messageId: msg.properties.messageId, requestId, error: (err as Error).message });
                this.toDlq(channel, msg, 'невалидное-сообщение');
            }
        }
        if (valid.length === 0) return;

        try {
            await this.persist(valid);
            // Рассылка подписчикам — только после успешного COMMIT. Сообщение
            // подтверждается (ack) после публикации: при краше между публикацией
            // и ack возможна повторная доставка → подписчики дедуплицируют по eventId.
            await this.publishOutbound(valid);
            eventsPersisted.inc(valid.length);
            persistBatchSize.observe(valid.length);
            for (const { msg } of valid) this.ack(channel, msg);
        } catch (err) {
            logger.error('не удалось сохранить батч', { error: (err as Error).message, size: valid.length });
            for (const { msg } of valid) {
                const attempts = this.attempts(msg) + 1;
                if (attempts >= MAX_ATTEMPTS) {
                    eventsDlq.inc();
                    this.toDlq(channel, msg, String(err));
                } else {
                    eventsRetried.inc();
                    this.sendToRetry(channel, msg, attempts);
                }
            }
        }
    }

    private header(msg: ConsumeMessage, name: string): string | undefined {
        const v = msg.properties.headers?.[name];
        return typeof v === 'string' ? v : undefined;
    }

    private schemaVersion(msg: ConsumeMessage): number | undefined {
        const v = msg.properties.headers?.['x-schema-version'];
        if (typeof v === 'number') return v;
        if (typeof v === 'string') {
            const n = Number(v);
            return Number.isFinite(n) ? n : undefined;
        }
        return undefined;
    }

    private receivedAt(msg: ConsumeMessage): string {
        const ts = msg.properties.timestamp;
        return typeof ts === 'number' ? new Date(ts).toISOString() : new Date().toISOString();
    }

    private attempts(msg: ConsumeMessage): number {
        const headers = msg.properties.headers ?? {};
        const own = headers['x-attempts'];
        if (typeof own === 'number') return own;
        const death = headers['x-death'];
        if (Array.isArray(death) && death.length > 0) {
            const count = (death[0] as { count?: number }).count;
            if (typeof count === 'number') return count;
        }
        return 0;
    }

    private ack(channel: Channel, msg: ConsumeMessage): void {
        try {
            channel.ack(msg);
        } catch (err) {
            logger.warn('не удалось подтвердить сообщение (ack)', { error: (err as Error).message, messageId: msg.properties.messageId });
        }
    }

    private sendToRetry(channel: Channel, msg: ConsumeMessage, attempts: number): void {
        try {
            channel.sendToQueue(INBOUND_RETRY_QUEUE, msg.content, {
                persistent: true,
                contentType: msg.properties.contentType,
                messageId: msg.properties.messageId,
                headers: { ...(msg.properties.headers ?? {}), 'x-attempts': attempts },
            });
            this.ack(channel, msg);
        } catch (err) {
            logger.warn('не удалось переопубликовать в retry-очередь', { error: (err as Error).message, messageId: msg.properties.messageId });
        }
    }

    private toDlq(channel: Channel, msg: ConsumeMessage, reason: string): void {
        try {
            channel.publish(IN_DLX_EXCHANGE, INBOUND_DLQ_ROUTING_KEY, msg.content, {
                persistent: true,
                contentType: msg.properties.contentType,
                messageId: msg.properties.messageId,
                headers: { ...(msg.properties.headers ?? {}), 'x-error': reason },
            });
            this.ack(channel, msg);
        } catch (err) {
            logger.warn('не удалось опубликовать в DLQ', { error: (err as Error).message, messageId: msg.properties.messageId });
        }
    }

    // Перепубликация валидного батча в выходной exchange для подписчиков.
    // Publisher подтверждает каждое сообщение (confirm); при ошибке — reject,
    // батч уходит в retry/DLQ.
    private async publishOutbound(items: PendingItem[]): Promise<void> {
        await Promise.all(items.map(({ event }) => this.publisher.publish(event)));
    }

    // Батч-вставка в одной транзакции: авто-провижн точек доступа, затем события.
    private async persist(items: PendingItem[]): Promise<void> {
        const em = this.orm.em.fork();
        await em.transactional(async (tx) => {
            const points = [...new Set(items.map((i) => i.event.accessPointId))];
            for (const id of points) {
                await tx.execute(
                    'INSERT INTO access_points (id, name) VALUES (?, ?) ON CONFLICT (id) DO NOTHING',
                    [id, id],
                );
            }

            const values: unknown[] = [];
            const rows = items.map(({ event, receivedAt }) => {
                values.push(event.eventId, event.accessPointId, event.type, event.occurredAt, JSON.stringify(event.payload), receivedAt);
                return '(?, ?, ?, ?, ?, ?)';
            });
            await tx.execute(
                'INSERT INTO events (event_id, access_point, type, occurred_at, payload, received_at) VALUES ' +
                rows.join(', ') +
                ' ON CONFLICT (event_id) DO NOTHING',
                values,
            );
        });
    }
}
