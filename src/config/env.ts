export interface Env {
  DATABASE_HOST: string;
  DATABASE_PORT: number;
  DATABASE_USER: string;
  DATABASE_PASSWORD: string;
  DATABASE_NAME: string;
  RABBITMQ_URL: string;
  APP_PORT: number;
  APP_HOST: string;
  /** Число сообщений, которые консьюмер держит в обработке (prefetch = batch). */
  MQ_BATCH_SIZE: number;
  /** Таймаут ожидания publisher confirm, мс. */
  PUBLISH_CONFIRM_TIMEOUT_MS: number;
  /** Жёсткий таймаут graceful shutdown, мс. */
  SHUTDOWN_TIMEOUT_MS: number;
  /** x-single-active-consumer для очереди persist: гарантия порядка по точке. */
  MQ_SINGLE_ACTIVE_CONSUMER: boolean;
}

/** Ошибка валидации переменной окружения. */
class EnvError extends Error {
  constructor(public readonly field: string, message: string) {
    super(field + ': ' + message);
    this.name = 'EnvError';
  }
}

/**
 * Проверяет, что значение — непустая строка.
 * @throws EnvError если значение отсутствует или пустое.
 */
function requireString(name: string, value: unknown): string {
  if (typeof value !== 'string' || value.trim() === '') {
    throw new EnvError(name, 'требуется непустая строка');
  }
  return value.trim();
}

/**
 * Проверяет, что значение — целое число в диапазоне [min, max].
 * Строковое значение автоматически преобразуется в число.
 * @throws EnvError если значение не является допустимым числом.
 */
function requireInt(name: string, value: unknown, min: number, max: number): number {
  const n = typeof value === 'number' ? value : Number(value);
  if (!Number.isInteger(n) || n < min || n > max) {
    throw new EnvError(name, 'должно быть целым числом в диапазоне [' + min + ', ' + max + ']');
  }
  return n;
}

/**
 * Проверяет, что значение — булево (true/false/1/0), иначе — ошибка.
 * Значения true/false/1/0 принимаются как в boolean, так и в строковом виде.
 */
function requireBool(name: string, value: unknown): boolean {
  if (value === true || String(value).toLowerCase() === 'true' || value === '1') return true;
  if (value === false || String(value).toLowerCase() === 'false' || value === '0' || value === undefined) return false;
  throw new EnvError(name, 'должно быть булевым значением (true/false)');
}

/**
 * Возвращает fallback-значение, если переданное значение не определено, равно null или пустой строке.
 */
function withDefault<T>(value: unknown, fallback: T): T {
  if (value === undefined || value === null || value === '') {
    return fallback;
  }
  return value as T;
}

/**
 * Загружает и валидирует переменные окружения из process.env.
 * Обязательные переменные (DATABASE_*, RABBITMQ_URL) вызывают ошибку при отсутствии.
 * Переменные APP_PORT, APP_HOST имеют значения по умолчанию.
 * @throws Error с перечнем всех ошибок валидации, если конфигурация некорректна.
 */
export function loadEnv(): Env {
  const errors: string[] = [];
  const env: Partial<Env> = {};

  const set = (fn: () => void) => {
    try { fn(); } catch (e) { if (e instanceof EnvError) errors.push(e.message); else throw e; }
  };

  set(() => { env.DATABASE_HOST = requireString('DATABASE_HOST', process.env.DATABASE_HOST); });
  set(() => { env.DATABASE_PORT = requireInt('DATABASE_PORT', process.env.DATABASE_PORT, 1, 65535); });
  set(() => { env.DATABASE_USER = requireString('DATABASE_USER', process.env.DATABASE_USER); });
  set(() => { env.DATABASE_PASSWORD = requireString('DATABASE_PASSWORD', process.env.DATABASE_PASSWORD); });
  set(() => { env.DATABASE_NAME = requireString('DATABASE_NAME', process.env.DATABASE_NAME); });
  set(() => { env.RABBITMQ_URL = requireString('RABBITMQ_URL', process.env.RABBITMQ_URL); });
  set(() => { env.APP_PORT = requireInt('APP_PORT', withDefault(process.env.APP_PORT, 3000), 1, 65535); });
  set(() => { env.APP_HOST = requireString('APP_HOST', withDefault(process.env.APP_HOST, '0.0.0.0')); });
  set(() => { env.MQ_BATCH_SIZE = requireInt('MQ_BATCH_SIZE', withDefault(process.env.MQ_BATCH_SIZE, 100), 1, 10_000); });
  set(() => { env.PUBLISH_CONFIRM_TIMEOUT_MS = requireInt('PUBLISH_CONFIRM_TIMEOUT_MS', withDefault(process.env.PUBLISH_CONFIRM_TIMEOUT_MS, 10_000), 100, 120_000); });
  set(() => { env.SHUTDOWN_TIMEOUT_MS = requireInt('SHUTDOWN_TIMEOUT_MS', withDefault(process.env.SHUTDOWN_TIMEOUT_MS, 15_000), 100, 120_000); });
  set(() => { env.MQ_SINGLE_ACTIVE_CONSUMER = requireBool('MQ_SINGLE_ACTIVE_CONSUMER', withDefault(process.env.MQ_SINGLE_ACTIVE_CONSUMER, 'true')); });

  if (errors.length > 0) {
    throw new Error('Некорректная конфигурация окружения:\n  ' + errors.join('\n  '));
  }

  return env as Env;
}