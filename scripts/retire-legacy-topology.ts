#!/usr/bin/env tsx
// Вывод legacy-топологии из эксплуатации (миграция на приём через шину).
//
// Удаляет неиспользуемые сущности прежней топологии:
//   queues:    events.persist, events.persist.retry, events.persist.dlq
//   exchange:  events.dlx
//
// Сохраняет рабочие сущности новой топологии:
//   exchange:  events (выходной), events.in (входной), events.in.dlx
//   queues:    events.inbound, events.inbound.retry, events.inbound.dlq
//
// По умолчанию очереди с непрочитанными сообщениями НЕ удаляются (сначала
// drain); для принудительного удаления — флаг --force.
//
// Параметры:
//   --url URL   строка подключения AMQP (по умолчанию RABBITMQ_URL)
//   --force     удалять очереди даже при наличии сообщений
import { connect } from 'amqplib';

const LEGACY_QUEUES = ['events.persist', 'events.persist.retry', 'events.persist.dlq'];
const LEGACY_EXCHANGES = ['events.dlx'];

const args = parseArgs(process.argv.slice(2));
const URL = String(args.get('--url') ?? process.env.RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5672');
const FORCE = args.has('--force');

const connection = await connect(URL);
const channel = await connection.createChannel();

let removedQueues = 0;
let removedExchanges = 0;

for (const queue of LEGACY_QUEUES) {
    try {
        const info = await channel.checkQueue(queue);
        if (info.messageCount > 0 && !FORCE) {
            console.warn('пропуск ' + queue + ': ' + info.messageCount + ' сообщений (используйте --force для удаления)');
            continue;
        }
        const deleted = await channel.deleteQueue(queue);
        console.log('очередь удалена ' + queue + ' (сообщений=' + deleted.messageCount + ')');
        removedQueues++;
    } catch (err) {
        if (isNotFound(err)) {
            console.log('очередь ' + queue + ' не найдена — пропуск');
            continue;
        }
        throw err;
    }
}

for (const exchange of LEGACY_EXCHANGES) {
    try {
        await channel.deleteExchange(exchange);
        console.log('exchange удалён ' + exchange);
        removedExchanges++;
    } catch (err) {
        if (isNotFound(err)) {
            console.log('exchange ' + exchange + ' не найден — пропуск');
            continue;
        }
        throw err;
    }
}

console.log('---');
console.log('выведено из эксплуатации: очередей=' + removedQueues + ' exchange=' + removedExchanges);

await channel.close();
await connection.close();

function isNotFound(err: unknown): boolean {
    const message = err instanceof Error ? err.message : String(err);
    return message.includes('NOT_FOUND');
}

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
