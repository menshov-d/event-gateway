#!/usr/bin/env tsx
// Эмулятор получателя событий (subscriber).
//
// Имитирует внешний сервис-подписчик: заводит собственную durable-очередь,
// привязанную к exchange `events`, и получает только «свои» события
// (по routing key = точке прохода или `#` — все точки).
//
// Параметры:
//   --url URL        строка подключения (по умолчанию amqp://guest:guest@localhost:5672 или RABBITMQ_URL)
//   --exchange NAME  exchange (по умолчанию events)
//   --queue NAME     имя очереди подписчика (по умолчанию subscriber.demo)
//   --rk PATTERN     routing key (по умолчанию # — все точки; либо ap-1)
//   --prefetch N     prefetch (по умолчанию 50)
//   --duration S     авто-выход через S секунд; 0 — до сигнала (по умолчанию 0)
import { connect, type ConsumeMessage } from 'amqplib';

const args = parseArgs(process.argv.slice(2));
const URL = String(args.get('--url') ?? process.env.RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5672');
const EXCHANGE = String(args.get('--exchange') ?? 'events');
const QUEUE = String(args.get('--queue') ?? 'subscriber.demo');
const RK = String(args.get('--rk') ?? '#');
const PREFETCH = Math.max(1, Number(args.get('--prefetch') ?? 50));
const DURATION = Number(args.get('--duration') ?? 0);

const connection = await connect(URL);
const channel = await connection.createChannel();
await channel.assertExchange(EXCHANGE, 'topic', { durable: true });
await channel.assertQueue(QUEUE, { durable: true });
await channel.bindQueue(QUEUE, EXCHANGE, RK);
await channel.prefetch(PREFETCH);

console.log('подписчик слушает: queue=' + QUEUE + ' exchange=' + EXCHANGE + ' rk=' + RK);

let received = 0;
const { consumerTag } = await channel.consume(QUEUE, (msg: ConsumeMessage | null) => {
    if (!msg) return;
    received++;
    try {
        const event = JSON.parse(msg.content.toString());
        console.log(JSON.stringify({
            received,
            eventId: event.eventId,
            accessPointId: event.accessPointId,
            type: event.type,
            occurredAt: event.occurredAt,
        }));
        channel.ack(msg);
    } catch (err) {
        console.error('невалидное сообщение, nack без повторной постановки в очередь:', (err as Error).message);
        channel.nack(msg, false, false);
    }
});

let closing = false;
async function shutdown(signal: string): Promise<void> {
    if (closing) return;
    closing = true;
    console.log(signal + ': остановка (получено=' + received + ')');
    try {
        await channel.cancel(consumerTag);
    } catch {
        // канал мог быть уже закрыт
    }
    await channel.close();
    await connection.close();
    process.exit(0);
}
process.on('SIGINT', () => void shutdown('SIGINT'));
process.on('SIGTERM', () => void shutdown('SIGTERM'));
if (DURATION > 0) setTimeout(() => void shutdown('duration'), DURATION * 1000);

function parseArgs(argv: string[]): Map<string, string | boolean> {
    const m = new Map<string, string | boolean>();
    for (let i = 0; i < argv.length; i++) {
        const a = argv[i]!;
        if (a.startsWith('--')) {
            const next = argv[i + 1];
            if (next && !next.startsWith('--')) {
                m.set(a, next);
                i++;
            } else {
                m.set(a, true);
            }
        }
    }
    return m;
}
