import { describe, it, expect } from '@jest/globals';
import { type ConfirmChannel } from 'amqplib';
import { Publisher } from '../../../src/mq/publisher.js';
import { EVENTS_EXCHANGE } from '../../../src/mq/topology.js';

interface PublishCall {
    ex: string;
    rk: string;
    content: Buffer;
    opts: Record<string, unknown>;
    cb: (e: Error | null) => void;
}

function mockChannel(): { channel: ConfirmChannel; calls: PublishCall[]; emitReturn: (messageId: string) => void } {
    const calls: PublishCall[] = [];
    let returnHandler: ((msg: { properties: { messageId?: string } }) => void) | undefined;
    const channel = {
        on: (event: string, cb: (msg: { properties: { messageId?: string } }) => void) => {
            if (event === 'return') returnHandler = cb;
            return channel;
        },
        publish: (ex: string, rk: string, content: Buffer, opts: Record<string, unknown>, cb: (e: Error | null) => void) => {
            calls.push({ ex, rk, content, opts, cb });
            return true;
        },
    } as unknown as ConfirmChannel;
    return { channel, calls, emitReturn: (messageId: string) => returnHandler?.({ properties: { messageId } }) };
}

const event = {
    eventId: 'evt-1',
    accessPointId: 'ap-1',
    type: 'PASS',
    occurredAt: '2026-11-28T10:00:00.000Z',
    payload: { door: 1 },
};

describe('Publisher', () => {
    it('публикует persistent-сообщение с routing key = accessPointId', async () => {
        const { channel, calls } = mockChannel();
        const publisher = new Publisher(() => channel);
        const promise = publisher.publish(event);
        calls[0]!.cb(null); // брокер подтвердил публикацию
        await promise;

        expect(calls).toHaveLength(1);
        const call = calls[0]!;
        expect(call.ex).toBe(EVENTS_EXCHANGE);
        expect(call.rk).toBe('ap-1');
        expect(call.opts.persistent).toBe(true);
        // По умолчанию mandatory=false: у выходного exchange может не быть
        // подписчиков, и это нормально (сообщение отбрасывается, а не возвращается).
        expect(call.opts.mandatory).toBe(false);
        expect(call.opts.messageId).toBe('evt-1');
        expect(JSON.parse(call.content.toString())).toMatchObject({ eventId: 'evt-1' });
    });

    it('использует mandatory=true, когда он задан', async () => {
        const { channel, calls } = mockChannel();
        const publisher = new Publisher(() => channel, 10_000, true);
        const promise = publisher.publish(event);
        calls[0]!.cb(null);
        await promise;
        expect(calls[0]!.opts.mandatory).toBe(true);
    });

    it('отклоняет, когда брокер не подтверждает сообщение', async () => {
        const { channel, calls } = mockChannel();
        const publisher = new Publisher(() => channel);
        const promise = publisher.publish({ ...event, eventId: 'evt-2' });
        calls[0]!.cb(new Error('nack'));
        await expect(promise).rejects.toThrow('nack');
    });

    it('отклоняет, когда сообщение возвращается как немаршрутизируемое', async () => {
        const { channel, emitReturn } = mockChannel();
        const publisher = new Publisher(() => channel, 10_000, true);
        const promise = publisher.publish({ ...event, eventId: 'evt-3' });
        emitReturn('evt-3'); // брокер вернул сообщение: нет привязанной очереди
        await expect(promise).rejects.toThrow('не маршрутизируется');
    });

    it('отклоняет при таймауте подтверждения', async () => {
        const { channel } = mockChannel();
        const publisher = new Publisher(() => channel, 20);
        await expect(publisher.publish({ ...event, eventId: 'evt-4' })).rejects.toThrow('таймаут');
    });
});
