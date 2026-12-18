// IncomingEvent — контракт события, приходящего в очередь events.inbound.
// Используется plain object вместо MikroORM entity: доступ к данным идёт через
// em.execute (raw SQL), отдельная ORM-сущность не нужна. Валидация входящего
// сообщения — validateIncomingEvent().
export interface IncomingEvent {
  eventId: string;
  accessPointId: string;
  type: string;
  occurredAt: string;   // Строка ISO-8601, передаётся клиентом без модификации
  payload: Record<string, unknown>;
}

// Версия контракта сообщения (заголовок x-schema-version). Консьюмер принимает
// сообщения с версией <= SCHEMA_VERSION и отправляет более новые в DLQ —
// forward-compatibility при rolling-деплое продюсера и консьюмера.
export const SCHEMA_VERSION = 1;

// ValidationError — ошибка валидации входящего события: содержит имя поля,
// не прошедшего проверку. Консьюмер обрабатывает её как «отравленное» сообщение.
export class ValidationError extends Error {
  constructor(field: string, message: string) {
    super(field + ': ' + message);
    this.name = 'ValidationError';
  }
}

const EVENT_ID_RE = /^[A-Za-z0-9_-]{1,64}$/;
const ACCESS_POINT_ID_RE = /^[A-Za-z0-9_-]{1,64}$/;
const TYPE_RE = /^[A-Za-z0-9_]{1,64}$/;
const MAX_PAYLOAD_BYTES = 8192;

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

export function validateIncomingEvent(raw: unknown): IncomingEvent {
  if (!isPlainObject(raw)) {
    throw new ValidationError('body', 'должно быть JSON-объектом');
  }

  const eventId = raw.eventId;
  if (typeof eventId !== 'string' || !EVENT_ID_RE.test(eventId)) {
    throw new ValidationError('eventId', 'строка длиной 1..64 из [A-Za-z0-9_-]');
  }

  const accessPointId = raw.accessPointId;
  if (typeof accessPointId !== 'string' || !ACCESS_POINT_ID_RE.test(accessPointId)) {
    throw new ValidationError('accessPointId', 'строка длиной 1..64 из [A-Za-z0-9_-]');
  }

  const type = raw.type;
  if (typeof type !== 'string' || !TYPE_RE.test(type)) {
    throw new ValidationError('type', 'строка длиной 1..64 из [A-Za-z0-9_]');
  }

  const occurredAt = raw.occurredAt;
  if (typeof occurredAt !== 'string') {
    throw new ValidationError('occurredAt', 'должно быть строкой ISO-8601');
  }
  const t = new Date(occurredAt);
  if (Number.isNaN(t.getTime())) {
    throw new ValidationError('occurredAt', 'должно быть корректной датой ISO-8601');
  }

  const payload = raw.payload ?? {};
  if (!isPlainObject(payload)) {
    throw new ValidationError('payload', 'должно быть JSON-объектом, если указано');
  }
  const payloadJson = JSON.stringify(payload);
  if (Buffer.byteLength(payloadJson, 'utf8') > MAX_PAYLOAD_BYTES) {
    throw new ValidationError('payload', 'должно быть не более ' + MAX_PAYLOAD_BYTES + ' байт JSON');
  }

  return { eventId, accessPointId, type, occurredAt, payload };
}