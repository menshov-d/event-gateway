import { describe, it, expect, beforeAll, afterAll, beforeEach } from '@jest/globals';
import { MikroORM } from '@mikro-orm/core';
import { PostgreSqlDriver } from '@mikro-orm/postgresql';
import { loadEnv } from '../../src/config/env.js';
import { connectMq, type Mq } from '../../src/mq/connection.js';
import { assertTopology, INBOUND_QUEUE, INBOUND_RETRY_QUEUE, INBOUND_DLQ_QUEUE } from '../../src/mq/topology.js';
import { Publisher } from '../../src/mq/publisher.js';
import { PersistConsumer } from '../../src/mq/persist-consumer.js';
import { SCHEMA_VERSION } from '../../src/events/model.js';
import { initTestOrm, resetDb } from '../helpers/test-db.js';

// End-to-end проверка обработки «отравленных» сообщений: невалидное тело и
// несовместимая версия схемы должны попадать в DLQ, не блокируя очередь.
// Требует запущенных postgres-test и rabbitmq-test.
describe('Маршрутизация в DLQ', () => {
    let orm: MikroORM<PostgreSqlDriver>;
    let mq: Mq;
    let consumer: PersistConsumer;

    beforeAll(async () => {
        const env = loadEnv();
        orm = await initTestOrm(env);
        mq = await connectMq(env.RABBITMQ_URL);
        await assertTopology(mq.consumer);
        const publisher = new Publisher(() => mq.publisher);
        consumer = new PersistConsumer(mq, orm, publisher, 10, 100);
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

    // Поллинг глубины DLQ: сообщение обрабатывается по таймеру консьюмера,
    // поэтому ждём появления, а не фиксированную паузу.
    async function waitForDlq(min: number, timeoutMs = 6000): Promise<number> {
        const deadline = Date.now() + timeoutMs;
        let count = 0;
        while (Date.now() < deadline) {
            count = (await mq.reports.checkQueue(INBOUND_DLQ_QUEUE)).messageCount;
            if (count >= min) return count;
            await sleep(300);
        }
        return count;
    }

    it('направляет невалидное сообщение в DLQ', async () => {
        await mq.reports.sendToQueue(INBOUND_QUEUE, Buffer.from('not-json'), {
            persistent: true,
            contentType: 'application/json',
            messageId: 'bad-1',
        });
        expect(await waitForDlq(1)).toBeGreaterThanOrEqual(1);
    }, 20_000);

    it('направляет сообщение с неподдерживаемой версией схемы в DLQ', async () => {
        const body = Buffer.from(JSON.stringify({
            eventId: 'e2', accessPointId: 'ap-1', type: 'PASS', occurredAt: '2026-11-28T10:00:00.000Z', payload: {},
        }));
        await mq.reports.sendToQueue(INBOUND_QUEUE, body, {
            persistent: true,
            contentType: 'application/json',
            messageId: 'bad-2',
            headers: { 'x-schema-version': SCHEMA_VERSION + 1 },
        });
        expect(await waitForDlq(1)).toBeGreaterThanOrEqual(1);
    }, 20_000);
});

function sleep(ms: number): Promise<void> {
    return new Promise((r) => setTimeout(r, ms));
}
