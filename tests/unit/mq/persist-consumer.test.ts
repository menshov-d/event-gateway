import { describe, it, expect, jest } from '@jest/globals';
import { type ConsumeMessage } from 'amqplib';
import { MikroORM } from '@mikro-orm/core';
import { PostgreSqlDriver } from '@mikro-orm/postgresql';
import { PersistConsumer } from '../../../src/mq/persist-consumer.js';
import { type Mq } from '../../../src/mq/connection.js';
import { type Publisher } from '../../../src/mq/publisher.js';
import { INBOUND_RETRY_QUEUE, IN_DLX_EXCHANGE, INBOUND_DLQ_ROUTING_KEY } from '../../../src/mq/topology.js';
import { type IncomingEvent, SCHEMA_VERSION } from '../../../src/events/model.js';

// White-box fault-injection тест консьюмера: проверяем поведение при сбое БД
// (retry → DLQ), при «отравленном» сообщении, при несовместимой версии схемы,
// а также перепубликацию записанных событий подписчикам (outbound publisher).
// Внешние зависимости (канал, ORM, publisher) заменены управляемыми двойниками.

interface Sent { queue: string; headers: Record<string, unknown>; }
interface Published { ex: string; rk: string; headers: Record<string, unknown>; }

function makeMsg(content: string, headers: Record<string, unknown> = {}, messageId = 'm1'): ConsumeMessage {
    return {
        content: Buffer.from(content),
        properties: { messageId, contentType: 'application/json', timestamp: Date.now(), headers },
    } as unknown as ConsumeMessage;
}

function makeChannel() {
    const acks: ConsumeMessage[] = [];
    const sent: Sent[] = [];
    const published: Published[] = [];
    let handler: ((msg: ConsumeMessage | null) => void) | undefined;
    const channel = {
        prefetch: jest.fn(async () => undefined),
        consume: jest.fn(async (_q: string, cb: (msg: ConsumeMessage | null) => void) => {
            handler = cb;
            return { consumerTag: 'ct' };
        }),
        cancel: jest.fn(async () => undefined),
        ack: (m: ConsumeMessage) => { acks.push(m); },
        sendToQueue: (q: string, _c: Buffer, opts: { headers?: Record<string, unknown> }) => {
            sent.push({ queue: q, headers: opts.headers ?? {} });
            return true;
        },
        publish: (ex: string, rk: string, _c: Buffer, opts: { headers?: Record<string, unknown> }) => {
            published.push({ ex, rk, headers: opts.headers ?? {} });
            return true;
        },
    };
    return { channel, acks, sent, published, deliver: (m: ConsumeMessage) => handler?.(m) };
}

function makeOrm(failPersist: boolean): MikroORM<PostgreSqlDriver> {
    const tx = { execute: jest.fn(async () => undefined) };
    const em = {
        fork: () => ({
            transactional: async (fn: (t: typeof tx) => Promise<void>) => {
                if (failPersist) throw new Error('БД недоступна');
                await fn(tx);
            },
        }),
    };
    return { em } as unknown as MikroORM<PostgreSqlDriver>;
}

function makePublisher() {
    const outbound: IncomingEvent[] = [];
    const publisher = {
        publish: jest.fn(async (e: IncomingEvent) => { outbound.push(e); }),
    };
    return { publisher: publisher as unknown as Publisher, outbound };
}

async function flush(c: PersistConsumer): Promise<void> {
    await (c as unknown as { flush: () => Promise<void> }).flush();
}

async function setup(failPersist: boolean) {
    const { channel, acks, sent, published, deliver } = makeChannel();
    const { publisher, outbound } = makePublisher();
    const mq = { consumer: channel } as unknown as Mq;
    // Большой батч и редкий таймер: сброс инициируем вручную, детерминированно.
    const consumer = new PersistConsumer(mq, makeOrm(failPersist), publisher, 1000, 60_000);
    await consumer.start();
    return { consumer, acks, sent, published, outbound, deliver };
}

const validBody = JSON.stringify({
    eventId: 'e1', accessPointId: 'ap-1', type: 'PASS', occurredAt: '2026-11-28T10:00:00.000Z', payload: {},
});

describe('PersistConsumer', () => {
    it('подтверждает после успешного батча и переопубликовывает подписчикам', async () => {
        const { consumer, acks, sent, published, outbound, deliver } = await setup(false);
        deliver(makeMsg(validBody));
        await flush(consumer);
        expect(acks).toHaveLength(1);
        expect(sent).toHaveLength(0);
        expect(published).toHaveLength(0);
        expect(outbound).toHaveLength(1);
        expect(outbound[0]!.eventId).toBe('e1');
    });

    it('направляет в retry-очередь при временном сбое БД и подтверждает оригинал', async () => {
        const { consumer, acks, sent, published, outbound, deliver } = await setup(true);
        deliver(makeMsg(validBody));
        await flush(consumer);
        expect(sent).toHaveLength(1);
        expect(sent[0]!.queue).toBe(INBOUND_RETRY_QUEUE);
        expect(sent[0]!.headers['x-attempts']).toBe(1);
        expect(published).toHaveLength(0);
        expect(outbound).toHaveLength(0);
        expect(acks).toHaveLength(1);
    });

    it('направляет в DLQ после превышения MAX_ATTEMPTS', async () => {
        const { consumer, acks, sent, published, outbound, deliver } = await setup(true);
        deliver(makeMsg(validBody, { 'x-attempts': 7 })); // 7 + 1 >= 8 → DLQ
        await flush(consumer);
        expect(published).toHaveLength(1);
        expect(published[0]!.ex).toBe(IN_DLX_EXCHANGE);
        expect(published[0]!.rk).toBe(INBOUND_DLQ_ROUTING_KEY);
        expect(sent).toHaveLength(0);
        expect(outbound).toHaveLength(0);
        expect(acks).toHaveLength(1);
    });

    it('направляет невалидное («отравленное») сообщение в DLQ', async () => {
        const { consumer, acks, sent, published, outbound, deliver } = await setup(false);
        deliver(makeMsg('not-json'));
        await flush(consumer);
        expect(published).toHaveLength(1);
        expect(published[0]!.ex).toBe(IN_DLX_EXCHANGE);
        expect(sent).toHaveLength(0);
        expect(outbound).toHaveLength(0);
        expect(acks).toHaveLength(1);
    });

    it('направляет сообщение с неподдерживаемой версией схемы в DLQ', async () => {
        const { consumer, acks, published, outbound, deliver } = await setup(false);
        deliver(makeMsg(validBody, { 'x-schema-version': SCHEMA_VERSION + 1 }));
        await flush(consumer);
        expect(published).toHaveLength(1);
        expect(published[0]!.headers['x-error']).toContain('неподдерживаемая-версия-схемы');
        expect(outbound).toHaveLength(0);
        expect(acks).toHaveLength(1);
    });
});
