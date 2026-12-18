import { createServer } from 'http';
import { loadEnv } from './config/env.js';
import { initOrm } from './config/orm.js';
import { runMigrations } from './config/migrate.js';
import { connectMq } from './mq/connection.js';
import { assertTopology } from './mq/topology.js';
import { Publisher } from './mq/publisher.js';
import { PersistConsumer } from './mq/persist-consumer.js';
import { createApp } from './app.js';
import { logger } from './config/logger.js';

async function main(): Promise<void> {
  const env = loadEnv();
  const orm = await initOrm(env);
  // Автоприменение миграций при старте. Сериализовано между экземплярами через
  // PostgreSQL advisory-lock: безопасно при нескольких репликах / pm2 cluster.
  await runMigrations(orm);

  // Подключение к RabbitMQ и объявление топологии (exchange/queues) при старте.
  const mq = await connectMq(env.RABBITMQ_URL);
  const topologyOptions = { singleActiveConsumer: env.MQ_SINGLE_ACTIVE_CONSUMER };
  await assertTopology(mq.consumer, topologyOptions);

  // Publisher используется консьюмером для рассылки подписчикам в выходной
  // exchange `events` (канал берётся лениво — переживает реконнект).
  const publisher = new Publisher(() => mq.publisher, env.PUBLISH_CONFIRM_TIMEOUT_MS);
  const consumer = new PersistConsumer(mq, orm, publisher, env.MQ_BATCH_SIZE);
  await consumer.start();

  // После реконнекта к брокеру повторно объявляется топология и возобновляется
  // консьюминг на новых каналах.
  mq.on('reconnect', async () => {
    await assertTopology(mq.consumer, topologyOptions);
    await consumer.restart();
  });

  const app = createApp({ mq, orm });

  // HTTP-сервер создаётся явно через createServer для контроля над graceful shutdown.
  const httpServer = createServer(app);

  let shuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info('остановка начата', { signal });

    // Жёсткий таймаут: если корректная остановка затянулась — выход форсируется
    const hardTimeout = setTimeout(() => {
      logger.error('таймаут остановки, принудительный выход');
      process.exit(1);
    }, env.SHUTDOWN_TIMEOUT_MS);
    hardTimeout.unref();

    try {
      // Этап 1: прекращение приёма новых HTTP-соединений.
      await new Promise<void>((resolve) => httpServer.close(() => resolve()));
      // Этап 2: остановка консьюмера (ожидание текущего сброса и выгрузка буфера).
      await consumer.stop();
      // Этап 3: закрытие каналов/соединений RabbitMQ и ORM.
      await mq.close();
      await orm.close(true);
      clearTimeout(hardTimeout);
      logger.info('остановка завершена');
      process.exit(0);
    } catch (err) {
      logger.error('ошибка при остановке', { error: (err as Error).message });
      clearTimeout(hardTimeout);
      process.exit(1);
    }
  };
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));

  httpServer.listen(env.APP_PORT, env.APP_HOST, () => {
    logger.info('event-gateway слушает', { host: env.APP_HOST, port: env.APP_PORT });
  });
}

main().catch((err) => {
  logger.error('фатальная ошибка', { error: (err as Error).message });
  process.exit(1);
});
