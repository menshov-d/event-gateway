import { MikroORM } from '@mikro-orm/core';
import { PostgreSqlDriver } from '@mikro-orm/postgresql';
import { type Env } from '../../src/config/env.js';
import { initOrm } from '../../src/config/orm.js';

// Транзиентные сетевые ошибки, которые на CI/локально (особенно Windows+Docker)
// не означают отказ сервиса — соединение просто сброшено NAT/прокси. Повторяем.
const RETRYABLE = new Set(['ECONNRESET', 'EPIPE', 'ECONNREFUSED', 'ETIMEDOUT', 'EHOSTUNREACH']);

export async function withRetry<T>(fn: () => Promise<T>, attempts = 6, delayMs = 300): Promise<T> {
    let lastErr: unknown;
    for (let i = 0; i < attempts; i++) {
        try {
            return await fn();
        } catch (err) {
            const code = (err as { code?: string }).code;
            if (code && !RETRYABLE.has(code)) throw err;
            lastErr = err;
            await new Promise((r) => setTimeout(r, delayMs));
        }
    }
    throw lastErr;
}

// Инициализация ORM для интеграционных тестов: подключение, миграции и
// «прогрев» соединения — с ретраями на транзиентные сетевые ошибки.
export async function initTestOrm(env: Env): Promise<MikroORM<PostgreSqlDriver>> {
    return withRetry(async () => {
        const orm = await initOrm(env);
        await withRetry(() => orm.migrator.up());
        await withRetry(() => orm.em.execute('SELECT 1'));
        return orm;
    });
}

// Очистка данных между тестами (с ретраями).
export async function resetDb(orm: MikroORM<PostgreSqlDriver>): Promise<void> {
    await withRetry(() => orm.em.execute('DELETE FROM events'));
    await withRetry(() => orm.em.execute('DELETE FROM access_points'));
}
