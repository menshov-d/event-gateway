import express from 'express';
import { MikroORM } from '@mikro-orm/core';
import { PostgreSqlDriver } from '@mikro-orm/postgresql';
import { Mq } from './mq/connection.js';
import { httpDuration, httpRequests, renderPrometheus } from './metrics/metrics.js';
import { INBOUND_QUEUE } from './mq/topology.js';
import { logger } from './config/logger.js';

// HTTP-слой сервиса — только операционный (health/ready/metrics).
// Приём событий идёт исключительно через RabbitMQ.
export interface AppDeps {
  mq: Mq;
  orm: MikroORM<PostgreSqlDriver>;
}

export function createApp(deps: AppDeps): express.Express {
  const app = express();

  // HTTP-метрики (подход RED). Лейбл route — шаблон маршрута, а не сырой путь:
  // ограничивает кардинальность метрики. Лейбл aborted отделяет запросы,
  // оборванные клиентом до завершения ответа.
  // Защита от двойного учёта: метрика пишется на первом из событий
  // finish (ответ отправлен) или close (соединение закрыто, в т.ч. аварийно).
  app.use((req, res, next) => {
    if (req.path === '/metrics' || req.path === '/health') return next();
    const start = process.hrtime.bigint();
    let counted = false;

    const record = (aborted: boolean) => {
      if (counted) return;
      counted = true;

      const seconds = Number(process.hrtime.bigint() - start) / 1e9;
      const route = (req.route?.path as string | undefined) ?? 'unmatched';
      const labels = {
        method: req.method,
        route,
        status: String(res.statusCode),
        aborted: String(aborted),
      };
      httpRequests.inc(labels);
      httpDuration.observe(labels, seconds);
    };

    res.on('finish', () => record(false));
    res.on('close', () => record(!res.writableEnded));
    next();
  });


  // Liveness: процесс жив (без проверки зависимостей) — для рестарта контейнера.
  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', service: 'event-gateway' });
  });

  // Readiness: зависимости (БД и брокер) доступны — можно направлять трафик.
  app.get('/ready', async (_req, res) => {
    try {
      await deps.orm.em.execute('SELECT 1');
      await deps.mq.reports.checkQueue(INBOUND_QUEUE);
      res.json({ status: 'ready' });
    } catch (err) {
      logger.warn('проверка готовности не пройдена', { error: (err as Error).message });
      res.status(503).json({ status: 'not_ready' });
    }
  });

  // Метрики в формате Prometheus.
  app.get('/metrics', async (_req, res) => {
    try {
      res.type('text/plain; version=0.0.4').send(await renderPrometheus());
    } catch (err) {
      logger.error('не удалось сформировать метрики', { error: (err as Error).message });
      res.status(500).end();
    }
  });

  return app;
}
