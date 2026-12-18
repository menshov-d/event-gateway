#!/usr/bin/env tsx
// Эмулятор источника событий (producer).
//
// Имитирует точки прохода, которые публикуют события напрямую в RabbitMQ —
// во входной exchange `events.in` (routing key = accessPointId).
//
// Параметры:
//   --url URL       строка подключения AMQP (по умолчанию RABBITMQ_URL или amqp://guest:guest@localhost:5672)
//   --rate N        событий в секунду (по умолчанию 5)
//   --points LIST   список accessPointId через запятую (по умолчанию ap-1,ap-2)
//   --types LIST    список типов событий через запятую (по умолчанию PASS,DENY)
//   --duration S    длительность в секундах; 0 — до сигнала (по умолчанию 0)
//
// Раз в секунду печатает: sent / ok / failed.
import { connect } from 'amqplib';
import { IN_EVENTS_EXCHANGE } from '../src/mq/topology.js';
import { SCHEMA_VERSION } from '../src/events/model.js';

const TICK_MS = 100;

const args = parseArgs(process.argv.slice(2));
const URL = String(args.get('--url') ?? process.env.RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5672');
const RATE = Math.max(1, Number(args.get('--rate') ?? 5));
const POINTS = String(args.get('--points') ?? 'ap-1,ap-2')
    .split(',').map((s) => s.trim()).filter(Boolean);
const TYPES = String(args.get('--types') ?? 'PASS,DENY')
    .split(',').map((s) => s.trim()).filter(Boolean);
const DURATION = Number(args.get('--duration') ?? 0);

const connection = await connect(URL);
const channel = await connection.createConfirmChannel();
await channel.assertExchange(IN_EVENTS_EXCHANGE, 'topic', { durable: true });

let sent = 0;
let ok = 0;
let failed = 0;
let seq = 0;
let stopping = false;

const started = Date.now();
const perTick = Math.max(1, Math.round(RATE / (1000 / TICK_MS)));

const sendTimer = setInterval(() => {
    for (let i = 0; i < perTick; i++) void sendOne();
}, TICK_MS);

const statsTimer = setInterval(() => {
    const sec = Math.round((Date.now() - started) / 1000);
    console.log('t=' + sec + 's отправлено=' + sent + ' успешно=' + ok + ' ошибок=' + failed + ' (' + RATE + '/s)');
}, 1000);

if (DURATION > 0) setTimeout(() => void stop(), DURATION * 1000);

process.on('SIGINT', () => void stop());
process.on('SIGTERM', () => void stop());

async function sendOne(): Promise<void> {
    if (stopping) return;
    const point = POINTS[seq % POINTS.length]!;
    const type = TYPES[seq % TYPES.length]!;
    const n = seq++;
    const eventId = point + '-' + Date.now().toString(36) + '-' + n.toString(36);
    sent++;
    const body = Buffer.from(JSON.stringify({
        eventId,
        accessPointId: point,
        type,
        occurredAt: new Date().toISOString(),
        payload: { door: n % 4, direction: n % 2 === 0 ? 'in' : 'out', cardId: 'card-' + (n % 1000) },
    }));
    try {
        await new Promise<void>((resolve, reject) => {
            channel.publish(IN_EVENTS_EXCHANGE, point, body, {
                persistent: true,
                contentType: 'application/json',
                messageId: eventId,
                timestamp: Date.now(),
                headers: { 'x-schema-version': SCHEMA_VERSION },
            }, (err) => (err ? reject(err) : resolve()));
        });
        ok++;
    } catch {
        failed++;
    }
}

async function stop(): Promise<void> {
    if (stopping) return;
    stopping = true;
    clearInterval(sendTimer);
    clearInterval(statsTimer);
    const sec = Math.round((Date.now() - started) / 1000);
    console.log('---');
    console.log('остановлено: отправлено=' + sent + ' успешно=' + ok + ' ошибок=' + failed + ' прошло=' + sec + 's');
    try {
        await channel.close();
        await connection.close();
    } catch {
        // соединение могло быть уже закрыто
    }
    process.exit(0);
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
