import { type Channel } from 'amqplib';

// Топология RabbitMQ (объявляется идемпотентно при старте).
//
// Сервис — звено шины: продюсеры публикуют во ВХОДНОЙ exchange, сервис читает
// входную очередь, пишет в БД и перепубликует события в ВЫХОДНОЙ exchange, к
// которому привязывают свои очереди подписчики.
//
// ВХОД (ingestion):
//   exchange `events.in` (topic, durable)
//     └─ queue `events.inbound`   (bind rk `#`)            — читает этот сервис
//   retry: queue `events.inbound.retry` (x-message-ttl → dead-letter в `events.in` rk `events.inbound`)
//   dlq:   exchange `events.in.dlx` (direct) → queue `events.inbound.dlq`
//
// ВЫХОД (distribution):
//   exchange `events` (topic, durable) — сервис публикует после COMMIT,
//     подписчики привязывают свои очереди (rk = accessPointId).
export const EVENTS_EXCHANGE = 'events';          // выходной exchange для подписчиков

export const IN_EVENTS_EXCHANGE = 'events.in';    // входной exchange для продюсеров
export const INBOUND_QUEUE = 'events.inbound';
export const INBOUND_RETRY_QUEUE = 'events.inbound.retry';
export const IN_DLX_EXCHANGE = 'events.in.dlx';
export const INBOUND_DLQ_QUEUE = 'events.inbound.dlq';
export const INBOUND_DLQ_ROUTING_KEY = 'inbound.dlq';

// TTL retry-очереди: сообщение вылежит 5 секунд и будет переотправлено
// во входную очередь `events.inbound` через dead-letter механизм.
const RETRY_TTL_MS = 5_000;

export interface TopologyOptions {
    // x-single-active-consumer: одновременно читает только один консьюмер.
    // Гарантирует порядок событий по точке при нескольких инстансах сервиса,
    // но отключает горизонтальное масштабирование записи (competing consumers).
    // Включается через MQ_SINGLE_ACTIVE_CONSUMER.
    singleActiveConsumer?: boolean;
}

export async function assertTopology(channel: Channel, options: TopologyOptions = {}): Promise<void> {
    // Выходной exchange: только объявляем — очереди заводят подписчики.
    await channel.assertExchange(EVENTS_EXCHANGE, 'topic', { durable: true });

    // Входной контур.
    await channel.assertExchange(IN_EVENTS_EXCHANGE, 'topic', { durable: true });
    await channel.assertExchange(IN_DLX_EXCHANGE, 'direct', { durable: true });

    await channel.assertQueue(INBOUND_QUEUE, {
        durable: true,
        arguments: options.singleActiveConsumer ? { 'x-single-active-consumer': true } : {},
    });
    await channel.bindQueue(INBOUND_QUEUE, IN_EVENTS_EXCHANGE, '#');

    await channel.assertQueue(INBOUND_RETRY_QUEUE, {
        durable: true,
        arguments: {
            'x-message-ttl': RETRY_TTL_MS,
            'x-dead-letter-exchange': IN_EVENTS_EXCHANGE,
            'x-dead-letter-routing-key': INBOUND_QUEUE,
        },
    });

    await channel.assertQueue(INBOUND_DLQ_QUEUE, { durable: true });
    await channel.bindQueue(INBOUND_DLQ_QUEUE, IN_DLX_EXCHANGE, INBOUND_DLQ_ROUTING_KEY);
}
