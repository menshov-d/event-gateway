// Минимальный структурный логгер: одна JSON-строка на событие.
// Уровень задаётся переменной окружения LOG_LEVEL (debug|info|warn|error).
type Level = 'debug' | 'info' | 'warn' | 'error';

const LEVELS: Record<Level, number> = { debug: 10, info: 20, warn: 30, error: 40 };
const LEVEL_NAMES: readonly string[] = ['debug', 'info', 'warn', 'error'];

function currentLevel(): Level {
    const raw = process.env.LOG_LEVEL;
    return raw && LEVEL_NAMES.includes(raw) ? (raw as Level) : 'info';
}

function write(level: Level, msg: string, fields?: Record<string, unknown>): void {
    if (LEVELS[level] < LEVELS[currentLevel()]) return;
    const line = JSON.stringify({
        ts: new Date().toISOString(),
        level,
        msg,
        ...fields,
    });
    if (level === 'error' || level === 'warn') process.stderr.write(line + '\n');
    else process.stdout.write(line + '\n');
}

export const logger = {
    debug: (msg: string, fields?: Record<string, unknown>) => write('debug', msg, fields),
    info: (msg: string, fields?: Record<string, unknown>) => write('info', msg, fields),
    warn: (msg: string, fields?: Record<string, unknown>) => write('warn', msg, fields),
    error: (msg: string, fields?: Record<string, unknown>) => write('error', msg, fields),
};
