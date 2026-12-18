// Конфигурация Jest для ESM + TypeScript.
// Проект использует "type": "module" и NodeNext-резолвинг с .js-суффиксами
// в импортах, поэтому тесты запускаются в ESM-режиме Jest
// (node --experimental-vm-modules), а ts-jest компилирует TS через useESM.
export default {
    testEnvironment: 'node',
    roots: ['<rootDir>/tests'],
    testMatch: ['**/*.test.ts'],
    extensionsToTreatAsEsm: ['.ts'],
    transform: {
        '^.+\\.ts$': ['ts-jest', {
            useESM: true,
            tsconfig: 'tsconfig.test.json',
            // TS151002: NodeNext-модуль в ts-jest — предупреждение, не ошибка.
            diagnostics: { ignoreCodes: [151002] },
        }],
    },
    // Позволяет импортам вида './x.js' (NodeNext) резолвиться в './x.ts' под Jest.
    moduleNameMapper: {
        '^(\\.{1,2}/.*)\\.js$': '$1',
    },
};
