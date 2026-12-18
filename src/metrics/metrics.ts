import { Registry, Counter, Histogram, collectDefaultMetrics } from 'prom-client';

// Метрики на базе prom-client. Помимо счётчиков исходов обработки событий
// экспортируются гистограммы латентности (подход RED: Rate/Errors/Duration)
// и process-метрики. Лейблы ограничены (route = шаблон, а не сырой путь) —
// чтобы не раздувать кардинальность.
const registry = new Registry();
collectDefaultMetrics({ register: registry });

// --- HTTP (RED) ---
export const httpRequests = new Counter({
    name: 'event_gateway_http_requests_total',
    help: 'Общее число HTTP-запросов',
    labelNames: ['method', 'route', 'status', 'aborted'],
    registers: [registry],
});

export const httpDuration = new Histogram({
    name: 'event_gateway_http_request_duration_seconds',
    help: 'Длительность HTTP-запроса в секундах',
    labelNames: ['method', 'route', 'status', 'aborted'],
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
    registers: [registry],
});

// --- Broker: публикация ---
export const publishDuration = new Histogram({
    name: 'event_gateway_publish_duration_seconds',
    help: 'Задержка подтверждения публикации в секундах',
    buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
    registers: [registry],
});

export const persistBatchSize = new Histogram({
    name: 'event_gateway_persist_batch_size',
    help: 'Число сообщений в сохраняемом батче',
    buckets: [1, 5, 10, 25, 50, 100],
    registers: [registry],
});

// --- Исходы обработки событий ---
export const eventsPublished = new Counter({
    name: 'event_gateway_events_published_total',
    help: 'События, успешно опубликованные в брокер',
    registers: [registry],
});
export const eventsPersisted = new Counter({
    name: 'event_gateway_events_persisted_total',
    help: 'События, успешно сохранённые в PostgreSQL',
    registers: [registry],
});
export const eventsRetried = new Counter({
    name: 'event_gateway_events_retried_total',
    help: 'События, запланированные на повторную обработку',
    registers: [registry],
});
export const eventsDlq = new Counter({
    name: 'event_gateway_events_dlq_total',
    help: 'События, направленные в очередь недоставленных (DLQ)',
    registers: [registry],
});
export const eventsInvalid = new Counter({
    name: 'event_gateway_events_invalid_total',
    help: 'События, отклонённые как невалидные',
    registers: [registry],
});

/** Сериализует все метрики реестра в текстовый формат Prometheus. */
export function renderPrometheus(): Promise<string> {
    return registry.metrics();
}
