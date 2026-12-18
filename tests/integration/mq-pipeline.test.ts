import { describe, it, expect, beforeAll, afterAll, beforeEach } from '@jest/globals';
import { MikroORM } from '@mikro-orm/core';
import { PostgreSqlDriver } from '@mikro-orm/postgresql';
import { loadEnv } from '../../src/config/env.js';
import { connectMq, type Mq } from '../../src/mq/connection.js';
import {
    assertTopology,
    EVENTS_EXCHANGE,
    IN_EVENTS_EXCHANGE,
    INBOUND_QUEUE,
    INBOUND_RETRY_QUEUE,
    INBOUND_DLQ_QUEUE,
} from '../../src/mq/topology.js';
import { Publisher } from '../../src/mq/publisher.js';
import { PersistConsumer } from '../../src/mq/persist-consumer.js';
import { validateIncomingEvent, type IncomingEvent } from '../../src/events/model.js';
import { initTestOrm, resetDb, withRetry } from '../helpers/test-db.js';

// Интеграционный тест полного пути: producer → events.in → events.inbound →
// PostgreSQL → events (подписчики).
// Требует запущенных postgres-test и rabbitmq-test (docker compose --profile test up -d).
describe('Конвейер MQ: events.in → persist → events', () => {
    let orm: MikroORM<PostgreSqlDriver>;
    let mq: Mq;
    let publisher: Publisher;
    let consumer: PersistConsumer;

    beforeAll(async () => {
        const env = loadEnv();
        orm = await initTestOrm(env);
        mq = await connectMq(env.RABBITMQ_URL);
        await assertTopology(mq.consumer);
        publisher = new Publisher(() => mq.publisher);
        consumer = new PersistConsumer(mq, orm, publisher, 1, 100); // батч=1: сброс сразу по получении
        await consumer.start();
    }, 30_000);

    afterAll(async () => {
        await consumer.stop();
        await mq.close();
        await orm.close(true);
    });

    beforeEach(async () => {
        await resetDb(orm);
        await mq.reports.purgeQueue(INBOUND_QUEUE);
        await mq.reports.purgeQueue(INBOUND_RETRY_QUEUE);
        await mq.reports.purgeQueue(INBOUND_DLQ_QUEUE);
    });

    async function count(): Promise<number> {
        const rows = await withRetry(() => orm.em.execute<Array<{ c: number }>>('SELECT count(*)::int AS c FROM events'));
        return rows[0]!.c;
    }

    async function waitForCount(expected: number, timeoutMs = 10_000): Promise<number> {
        const deadline = Date.now() + timeoutMs;
        let c = 0;
        while (Date.now() < deadline) {
            c = await count();
            if (c === expected) return c;
            await sleep(500);
        }
        return c;
    }

    // Продюсер: публикуем событие напрямую во входной exchange (как это делает
    // внешний источник), rk = accessPointId.
    async function produce(event: IncomingEvent): Promise<void> {
        await new Promise<void>((resolve, reject) => {
            mq.publisher.publish(IN_EVENTS_EXCHANGE, event.accessPointId, Buffer.from(JSON.stringify(event)), {
                persistent: true,
                contentType: 'application/json',
                messageId: event.eventId,
                timestamp: Date.now(),
            }, (err) => (err ? reject(err) : resolve()));
        });
    }

    it('сохраняет опубликованное событие и идемпотентен по eventId', async () => {
        const event = validateIncomingEvent({
            eventId: 'evt-int-1',
            accessPointId: 'ap-1',
            type: 'PASS',
            occurredAt: '2026-11-28T10:00:00.000Z',
            payload: { door: 1 },
        });

        await produce(event);
        // Второе сообщение с тем же eventId: ON CONFLICT (event_id) DO NOTHING не создаёт дубль.
        await produce(event);

        expect(await waitForCount(1)).toBe(1);
    }, 30_000);

    it('переопубликовывает сохранённые события подписчикам', async () => {
        // Подписчик: отдельная очередь на выходном exchange `events`.
        const queue = 'sub.test.' + Date.now();
        const received: string[] = [];
        await mq.reports.assertQueue(queue, { durable: false, autoDelete: true });
        await mq.reports.bindQueue(queue, EVENTS_EXCHANGE, '#');
        await mq.reports.consume(queue, (msg) => {
            if (!msg) return;
            received.push((JSON.parse(msg.content.toString()) as { eventId: string }).eventId);
            mq.reports.ack(msg);
        });

        try {
            const event = validateIncomingEvent({
                eventId: 'evt-int-sub-1',
                accessPointId: 'ap-2',
                type: 'DENY',
                occurredAt: '2026-11-28T10:05:00.000Z',
                payload: {},
            });
            await produce(event);

            const deadline = Date.now() + 10_000;
            while (Date.now() < deadline && !received.includes(event.eventId)) await sleep(200);
            expect(received).toContain(event.eventId);
        } finally {
            await mq.reports.deleteQueue(queue);
        }
    }, 30_000);
});

function sleep(ms: number): Promise<void> {
    return new Promise((r) => setTimeout(r, ms));
}
