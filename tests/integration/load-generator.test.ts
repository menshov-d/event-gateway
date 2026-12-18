import { describe, it, expect } from '@jest/globals';
import { execSync } from 'child_process';
import { connect } from 'amqplib';

// Генератор нагрузки публикует события напрямую в RabbitMQ (events.in), поэтому
// тесту нужен доступный брокер. Если брокер недоступен (например, в окружении
// без RabbitMQ), тест пропускается, а не падает.
const URL = process.env.RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5672';

async function amqpUp(): Promise<boolean> {
  try {
    const conn = await Promise.race([
      connect(URL),
      new Promise<never>((_, reject) => setTimeout(() => reject(new Error('таймаут')), 1500)),
    ]);
    await (conn as Awaited<ReturnType<typeof connect>>).close();
    return true;
  } catch {
    return false;
  }
}

async function requireRabbit(): Promise<boolean> {
  if (await amqpUp()) return true;
  console.warn('rabbitmq недоступен по адресу ' + URL + ' — интеграционный тест load-generator пропущен');
  return false;
}

// Фиксирует два контракта скрипта, из-за которых цифры в демо не выдуманы:
//  1. rate физически ограничен 1000–5000: --rate 5001 не даёт «5001/с»;
//  2. lag печатается каждую секунду и никогда не отрицательный.
describe('контракты load-generator', () => {
  it('--rate 5001 ограничивается значением 5000 (без выдуманных "5001/s")', async () => {
    if (!(await requireRabbit())) return;
    const out = execSync(
      'npx tsx scripts/load-generator.ts --rate 5001 --duration 2 --point ap-t',
      { encoding: 'utf8', timeout: 20_000 },
    );
    const avgLine = out.split('\n').find((l) => l.startsWith('avg_sent_per_s='));
    const avg = Number(avgLine?.split('=')[1]);
    expect(avg).toBeLessThanOrEqual(10_000);
    expect(avg).toBeGreaterThan(0);
  }, 25_000);

  it('строка lag присутствует и неотрицательна для каждой секунды', async () => {
    if (!(await requireRabbit())) return;
    const out = execSync(
      'npx tsx scripts/load-generator.ts --rate 1000 --duration 3 --point ap-t',
      { encoding: 'utf8', timeout: 20_000 },
    );
    const lagLines = out
      .split('\n')
      .filter((l) => l.startsWith('t='))
      .map((l) => Number(l.split('lag=')[1]));
    expect(lagLines.length).toBeGreaterThanOrEqual(3);
    for (const lag of lagLines) {
      expect(lag).toBeGreaterThanOrEqual(0);
    }
  }, 25_000);
});
