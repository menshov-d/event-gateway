import { describe, it, expect, jest, beforeEach, afterEach } from '@jest/globals';
import { type MikroORM } from '@mikro-orm/core';
import { type PostgreSqlDriver } from '@mikro-orm/postgresql';
import { runMigrations } from '../../../src/config/migrate.js';

interface AppliedMigration {
    name: string;
    path?: string;
}

interface ExecuteCall {
    sql: string;
    params: unknown[];
}

// White-box тест runMigrations: внешние зависимости (EM, Migrator) заменены
// управляемыми двойниками. Проверяем ключевое — что перед применением миграций
// берётся advisory-lock и Migrator'у передаётся та же транзакция.
function makeOrm(applied: AppliedMigration[] = []) {
    const executeCalls: ExecuteCall[] = [];
    const upCalls: unknown[] = [];
    const tx = { marker: 'tx' };

    const execute = jest.fn(async (sql: string, params: unknown[] = []): Promise<unknown[]> => {
        executeCalls.push({ sql, params });
        return [];
    });
    const getTransactionContext = jest.fn((): unknown => tx);
    const innerEm = { execute, getTransactionContext };

    const transactional = jest.fn(async (fn: (em: typeof innerEm) => Promise<void>): Promise<void> => {
        await fn(innerEm);
    });
    const up = jest.fn(async (options?: unknown): Promise<unknown[]> => {
        upCalls.push(options);
        return applied;
    });

    const orm = { em: { transactional }, migrator: { up } } as unknown as MikroORM<PostgreSqlDriver>;

    return { orm, execute, getTransactionContext, up, transactional, executeCalls, upCalls, tx };
}

describe('runMigrations', () => {
    const originalLevel = process.env.LOG_LEVEL;
    const spyOnWrite = () => jest.spyOn(process.stdout, 'write');
    let writeSpy: ReturnType<typeof spyOnWrite>;

    beforeEach(() => {
        process.env.LOG_LEVEL = 'info';
        writeSpy = spyOnWrite().mockImplementation(() => true);
    });

    afterEach(() => {
        writeSpy.mockRestore();
        if (originalLevel === undefined) delete process.env.LOG_LEVEL;
        else process.env.LOG_LEVEL = originalLevel;
    });

    it('берёт advisory-lock до применения миграций и передаёт транзакцию', async () => {
        const { orm, execute, getTransactionContext, up, executeCalls, upCalls, tx } = makeOrm([
            { name: 'MigrationA' },
        ]);

        await runMigrations(orm);

        // Лок берётся ровно один раз через pg_advisory_xact_lock с ключом-числом.
        expect(executeCalls).toHaveLength(1);
        const lockCall = executeCalls[0]!;
        expect(lockCall.sql).toMatch(/pg_advisory_xact_lock/);
        expect(lockCall.params).toHaveLength(1);
        expect(typeof lockCall.params[0]).toBe('number');

        // Транзакция берётся из контекста EM и передаётся Migrator'у как master-transaction.
        expect(getTransactionContext).toHaveBeenCalledTimes(1);
        expect(upCalls).toHaveLength(1);
        expect(upCalls[0]).toEqual({ transaction: tx });

        // Порядок: сначала блокировка, потом применение миграций.
        expect(execute.mock.invocationCallOrder[0]!).toBeLessThan(up.mock.invocationCallOrder[0]!);
    });

    it('передаёт undefined, если транзакционный контекст недоступен', async () => {
        const { orm, getTransactionContext, upCalls } = makeOrm();
        getTransactionContext.mockReturnValue(undefined);

        await runMigrations(orm);

        expect(upCalls).toEqual([undefined]);
    });

    it('логирует число и имена применённых миграций', async () => {
        const { orm } = makeOrm([{ name: 'MigrationA' }, { name: 'MigrationB' }]);

        await runMigrations(orm);

        const output = writeSpy.mock.calls.map((call) => String(call[0])).join('');
        expect(output).toContain('применены миграции');
        expect(output).toContain('MigrationA');
        expect(output).toContain('MigrationB');
    });

    it('не логирует, когда применять нечего', async () => {
        const { orm } = makeOrm([]);

        await runMigrations(orm);

        const output = writeSpy.mock.calls.map((call) => String(call[0])).join('');
        expect(output).not.toContain('применены миграции');
    });
});
