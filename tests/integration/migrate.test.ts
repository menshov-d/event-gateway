import { describe, it, expect, beforeAll, afterAll } from '@jest/globals';
import { type MikroORM } from '@mikro-orm/core';
import { type PostgreSqlDriver } from '@mikro-orm/postgresql';
import { loadEnv } from '../../src/config/env.js';
import { initOrm } from '../../src/config/orm.js';
import { MIGRATION_LOCK_KEY, runMigrations } from '../../src/config/migrate.js';
import { initTestOrm } from '../helpers/test-db.js';

// Интеграционный тест автоматического применения миграций против реального PostgreSQL.
// Проверяем идемпотентность и сериализацию экземпляров через advisory-lock.
// Требует запущенного postgres-test (docker compose --profile test up -d); если БД
// недоступна — тесты пропускаются, а не падают.
describe('runMigrations (integration)', () => {
    const env = loadEnv();
    const orms: MikroORM<PostgreSqlDriver>[] = [];
    let dbUp = false;

    async function isDbUp(): Promise<boolean> {
        try {
            const orm = await initOrm(env);
            try {
                await orm.em.execute('SELECT 1');
            } finally {
                await orm.close(true);
            }
            return true;
        } catch {
            return false;
        }
    }

    beforeAll(async () => {
        dbUp = await isDbUp();
        if (!dbUp) console.warn('postgres недоступен — интеграционный тест миграций пропущен');
    }, 30_000);

    afterAll(async () => {
        for (const orm of orms) await orm.close(true);
    });

    async function makeOrm(): Promise<MikroORM<PostgreSqlDriver>> {
        const orm = await initTestOrm(env);
        orms.push(orm);
        return orm;
    }

    it('идемпотентно: повторный запуск не применяет миграции', async () => {
        if (!dbUp) return;
        const orm = await makeOrm();
        await expect(runMigrations(orm)).resolves.toBeUndefined();
        await expect(runMigrations(orm)).resolves.toBeUndefined();
    }, 30_000);

    it('сериализуется advisory-lock: ждёт освобождения блокировки', async () => {
        if (!dbUp) return;
        const holder = await makeOrm();
        const runner = await makeOrm();

        let locked!: () => void;
        const lockedP = new Promise<void>((resolve) => { locked = resolve; });
        let release!: () => void;
        const releaseP = new Promise<void>((resolve) => { release = resolve; });

        // Держим тот же advisory-lock в отдельной транзакции на другом соединении.
        const holderTx = holder.em.transactional(async (em) => {
            await em.execute('select pg_advisory_xact_lock(?)', [MIGRATION_LOCK_KEY]);
            locked();
            await releaseP;
        });
        await lockedP;

        let done = false;
        const run = runMigrations(runner).then(() => { done = true; });

        // Пока лок занят, runMigrations не может завершиться.
        await new Promise((resolve) => setTimeout(resolve, 200));
        expect(done).toBe(false);

        release();
        await run;
        await holderTx;
        expect(done).toBe(true);
    }, 30_000);
});
