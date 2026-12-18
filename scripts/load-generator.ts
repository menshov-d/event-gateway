#!/usr/bin/env tsx
// Генератор синтетической нагрузки для тестирования сервиса.
//
// Публикует события напрямую во входной exchange `events.in` (routing key =
// accessPointId). Нагрузка идёт на полный путь обработки: RabbitMQ → консьюмер
// → валидация → PostgreSQL → рассылка подписчикам.
//
// Параметры:
//   --rate N       целевая частота событий в секунду (1000–5000, по умолчанию 2000)
//   --duration S   длительность тестирования в секундах (по умолчанию 30)
//   --point P      accessPointId для генерации (по умолчанию "ap-demo")
//   --ramp         плавный разгон: первые 5 секунд линейное увеличение
//                  частоты от 100 до --rate (предотвращает пиковую нагрузку на старте)
//   --url URL      строка подключения AMQP (по умолчанию RABBITMQ_URL)
//
// Метрики (выводятся каждую секунду), берутся из глубины очередей:
//   sent    — общее число опубликованных событий
//   inbound — глубина входной очереди events.inbound (ещё не записанные)
//   retry   — глубина retry-очереди
//   dlq     — глубина DLQ
//   lag     — inbound + retry: сколько событий ещё не записано в БД
import { connect } from 'amqplib';
import { assertTopology, IN_EVENTS_EXCHANGE, INBOUND_QUEUE, INBOUND_RETRY_QUEUE, INBOUND_DLQ_QUEUE } from '../src/mq/topology.js';
import { SCHEMA_VERSION } from '../src/events/model.js';

const URL = process.env.RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5672';
const args = parseArgs(process.argv.slice(2));

const RATE = clamp(Number(args.get('--rate') ?? 2000), 1000, 5000);
const DURATION = Number(args.get('--duration') ?? 30);
const POINT = String(args.get('--point') ?? 'ap-demo');
const RAMP = args.has('--ramp');

const connection = await connect(URL);
const pub = await connection.createConfirmChannel();
const admin = await connection.createChannel();
// Объявляем топологию сами: генератору нужны очереди для измерения глубины,
// даже если сервис ещё не запущен.
await assertTopology(admin);

let totalSent = 0;
const start = Date.now();

for (let sec = 0; sec < DURATION; sec++) {
  const target = RAMP && sec < 5
    ? Math.round(100 + (RATE - 100) * (sec / 4))
    : RATE;

  // Распределение публикаций по времени: 100 тиков × 10 мс.
  const perMs = target / 1000;
  const perTick = Math.max(1, Math.round(perMs * 10));
  const ticks = 100;

  const batch: Promise<void>[] = [];
  for (let t = 0; t < ticks; t++) {
    batch.push(
      new Promise<void>((resolve) => {
        setTimeout(() => {
          for (let i = 0; i < perTick; i++) {
            const eventId = POINT + '-' + sec + '-' + t + '-' + i + '-' + Math.random().toString(36).slice(2, 8);
            pub.publish(IN_EVENTS_EXCHANGE, POINT, Buffer.from(JSON.stringify({
              eventId,
              accessPointId: POINT,
              type: sec % 2 === 0 ? 'PASS' : 'DENY',
              occurredAt: new Date().toISOString(),
              payload: { door: (sec + t) % 3 },
            })), {
              persistent: true,
              contentType: 'application/json',
              messageId: eventId,
              timestamp: Date.now(),
              headers: { 'x-schema-version': SCHEMA_VERSION },
            });
            totalSent++;
          }
          resolve();
        }, t * 10);
      }),
    );
  }
  await Promise.all(batch);
  // Дожидаемся подтверждений батча — естественный backpressure, чтобы не
  // накапливать неограниченный объём неподтверждённых сообщений в памяти.
  await pub.waitForConfirms();

  const stats = await fetchQueues();
  const lag = stats.inbound + stats.retry;
  console.log('t=' + sec + ' sent=' + totalSent + ' inbound=' + stats.inbound + ' retry=' + stats.retry + ' dlq=' + stats.dlq + ' lag=' + lag);
}

const elapsed = (Date.now() - start) / 1000;
const final = await fetchQueues();
console.log('---');
console.log('rate_requested=' + RATE + '/s duration=' + DURATION + 's elapsed=' + elapsed.toFixed(1) + 's');
console.log('total_sent=' + totalSent);
console.log('avg_sent_per_s=' + Math.round(totalSent / elapsed));
console.log('final_inbound=' + final.inbound);
console.log('final_lag=' + (final.inbound + final.retry));

await pub.close();
await admin.close();
await connection.close();

interface QueueStats {
  inbound: number;
  retry: number;
  dlq: number;
}

// Чтение состояния очередей с ретраями: под высокой нагрузкой операция может
// завершиться транзиентной ошибкой канала, это не отказ сервиса.
async function fetchQueues(retries = 5): Promise<QueueStats> {
  let lastErr: unknown;
  for (let attempt = 0; attempt < retries; attempt++) {
    try {
      const [inbound, retry, dlq] = await Promise.all([
        admin.checkQueue(INBOUND_QUEUE),
        admin.checkQueue(INBOUND_RETRY_QUEUE),
        admin.checkQueue(INBOUND_DLQ_QUEUE),
      ]);
      return {
        inbound: inbound.messageCount,
        retry: retry.messageCount,
        dlq: dlq.messageCount,
      };
    } catch (err) {
      lastErr = err;
      await new Promise((r) => setTimeout(r, 300));
    }
  }
  throw lastErr;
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

function clamp(n: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, n));
}

// Явно помечаем файл как модуль, чтобы разрешить top-level await.
export { };
