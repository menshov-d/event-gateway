#!/usr/bin/env tsx
// Возврат «отравленных» сообщений из DLQ во входную очередь для повторной
// обработки.
//
// Параметры:
//   --limit N   сколько сообщений вернуть за запуск (1..1000, по умолчанию 100)
//   --url URL   строка подключения AMQP (по умолчанию RABBITMQ_URL)
import { connect } from 'amqplib';
import { type Mq } from '../src/mq/connection.js';
import { redriveDlq } from '../src/mq/dlq.js';
import { assertTopology } from '../src/mq/topology.js';

const args = parseArgs(process.argv.slice(2));
const URL = String(args.get('--url') ?? process.env.RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5672');
const raw = Number(args.get('--limit') ?? 100);
const LIMIT = Math.min(Math.max(Number.isFinite(raw) ? raw : 100, 1), 1000);

const connection = await connect(URL);
const channel = await connection.createChannel();
await assertTopology(channel); // гарантируем, что очереди объявлены

const mq = { reports: channel } as unknown as Mq;
const moved = await redriveDlq(mq, LIMIT);
console.log('redrive: перенесено=' + moved + ' лимит=' + LIMIT);

await channel.close();
await connection.close();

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

export { };
