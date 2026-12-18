import { type MikroORM } from '@mikro-orm/core';
import { type PostgreSqlDriver } from '@mikro-orm/postgresql';
import { logger } from './logger.js';

// Ключ PostgreSQL advisory-lock (bigint) для сериализации применения миграций.
// Значение произвольное, но должно быть уникальным для сервиса в пределах кластера БД.
// Экспортируется для тестов (проверка сериализации на реальном PostgreSQL).
export const MIGRATION_LOCK_KEY = 7_778_001;

/**
 * Автоматически применяет миграции при старте, сериализуя их между экземплярами
 * через PostgreSQL advisory-lock. Это делает безопасным запуск нескольких
 * экземпляров (pm2 cluster, несколько реплик): первый применяет миграции,
 * остальные дожидаются освобождения блокировки и выполняют no-op.
 *
 * Блокировка `pg_advisory_xact_lock` берётся внутри транзакции и снимается
 * автоматически при её завершении (commit/rollback), поэтому не «утечёт» при
 * падении процесса. Транзакция передаётся Migrator'у как master-transaction,
 * чтобы миграции выполнялись на том же соединении, где взята блокировка.
 */
export async function runMigrations(orm: MikroORM<PostgreSqlDriver>): Promise<void> {
    await orm.em.transactional(async (em) => {
        await em.execute('select pg_advisory_xact_lock(?)', [MIGRATION_LOCK_KEY]);
        const tx = em.getTransactionContext();
        // Транзакционный контекст есть — миграции идут на том же соединении, где
        // взят advisory-lock; иначе передаём undefined (поведение Migrator по умолчанию).
        const applied = await orm.migrator.up(tx ? { transaction: tx } : undefined);

        if (applied.length > 0) {
            logger.info('применены миграции', {
                count: applied.length,
                names: applied.map((m) => m.name),
            });
        }
    });
}

