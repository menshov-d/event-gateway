# Event Gateway

Сервис-звено шины данных: **принимает события точек прохода через RabbitMQ**, надёжно пишет их батчами в PostgreSQL и **рассылает подписчикам** через выходной exchange. Подписчики получают события как независимые очереди RabbitMQ. Приём событий — только через шину, HTTP-слой — исключительно операционный.

## Что это

- **Вход (ingestion):** продюсеры публикуют события в exchange `events.in` (topic), routing key = `accessPointId`.
- **Обработка:** очередь `events.inbound` → сервис-консьюмер валидирует, пишет батч в PostgreSQL идемпотентно.
- **Выход (distribution):** после COMMIT сервис публикует событие в exchange `events` — подписчики получают только «свои» события.
- retry-очередь с TTL и DLQ — для повторных попыток и «отравленных» сообщений (входной контур).
- `GET /health` — liveness; `GET /ready` — readiness (проверка БД и брокера); `GET /metrics` — метрики Prometheus.
- Сквозная корреляция: заголовок `x-request-id` сообщения попадает в логи консьюмера.
- Версионирование контракта: заголовок `x-schema-version` (forward-compatibility при rolling-деплое).

Идемпотентность обеспечивается ограничением `UNIQUE(event_id)` и `INSERT ... ON CONFLICT DO NOTHING`: доставка at-least-once превращается в effectively-once. Приём событий выполняется только через шину.

## Цели и ключевые решения

Сервис **экспериментальный**: цель — отработать на практике набор архитектурных решений для высоконагруженного звена шины данных. Ключевые решения, которые сознательно заложены в проект:

- **Приём событий только через шину, HTTP — исключительно операционный.** REST-эндпоинтов для приёма нет: единственный вход — RabbitMQ. HTTP-слой (`/health`, `/ready`, `/metrics`) существует только для эксплуатации, middleware под request-processing API не используются.
- **Append-only писатель без ORM-сущностей.** Данные только вставляются (батчами, `INSERT ... ON CONFLICT DO NOTHING`) и не читаются/не обновляются. Доступ к БД идёт через raw SQL (`em.execute`), а не через entity-модель: это убирает накладные расходы ORM на горячем пути и исключает дублирование описания схемы.
- **Схема управляется миграциями.** Структура БД задана версионированным SQL в `src/migrations/` — единый источник схемы, а не вывод из моделей.
- **Миграции применяются автоматически и безопасно при нескольких экземплярах.** При старте сервис сам применяет миграции, сериализуя их между процессами через PostgreSQL advisory-lock (`pg_advisory_xact_lock`). Это позволяет запускать несколько реплик / pm2 cluster без ручного шага миграции и без гонок на DDL.
- **Идемпотентность и порядок — на уровне инфраструктуры.** effectively-once обеспечивают ограничения БД; порядок по точке — `x-single-active-consumer`.
- **Наблюдаемость встроена.** Сквозная корреляция (`x-request-id`), RED-метрики, пробы liveness/readiness, graceful shutdown.

## Архитектура

```mermaid
flowchart LR
    Prod[Продюсеры] -->|publish rk=accessPointId| EIn[Exchange events.in topic]
    EIn -->|bind hash| QIn[Queue events.inbound]
    QIn --> Cons[Gateway consumer batch]
    Cons -->|INSERT ON CONFLICT| PG[(PostgreSQL)]
    Cons -->|transient error| RQ[Queue events.inbound.retry]
    RQ -->|dead-letter| EIn
    Cons -->|invalid / version / N attempts| DLX[Exchange events.in.dlx]
    DLX --> DLQ[Queue events.inbound.dlq]
    Cons -->|publish after COMMIT| EOut[Exchange events topic]
    EOut -->|bind подписчика| QS[Очереди подписчиков]
    QS --> Sub[Внешние сервисы-консьюмеры]
```

Стек: **RabbitMQ + PostgreSQL + Express (ops-only HTTP)**.

## Гарантии доставки

- **Вход:** продюсер публикует persistent-сообщение в `events.in` (при желании — с publisher confirm); сервис читает с manual ack.
- **Консьюмер:** manual ack, prefetch, батч-вставка, ack после COMMIT **и** после рассылки подписчикам.
- **Выход:** публикация в `events` с publisher confirm (persistent, `messageId = eventId`).
- **Повторы:** retry-очередь с `x-message-ttl`, после N попыток — DLQ; счётчик попыток в `x-attempts` с fallback на `x-death`.
- **Порядок:** события одной точки идут в одну очередь (routing key = точка). Для гарантии порядка при нескольких инстансах очередь объявляется с `x-single-active-consumer` (флаг `MQ_SINGLE_ACTIVE_CONSUMER`, по умолчанию `true`).
- **Реконнект:** при обрыве связи с брокером соединение и каналы пересоздаются с экспоненциальной задержкой, топология объявляется повторно, консьюминг возобновляется.
- **Graceful shutdown:** остановка HTTP → остановка консьюмера → `channel.close()` (дожидается unacked) → `connection.close()`; жёсткий таймаут на всю процедуру.

## Наблюдаемость и защита

- **Логи**: структурный JSON (`LOG_LEVEL`) с примесью `requestId` из заголовка сообщения (сквозная корреляция продюсер → консьюмер).
- **Метрики**: `GET /metrics` (Prometheus, `prom-client`) — RED-гистограммы HTTP, латентность publish, размер батча, исходы событий, process-метрики. Лейбл `route` — шаблон маршрута (ограничение кардинальности).
- **Пробы**: `/health` — liveness; `/ready` — readiness (БД + брокер), используется healthcheck контейнера.

## Документация

- **Эксплуатация** (SLO, алерты, runbook): [`operations.md`](operations.md).

## Быстрый старт

```bash
docker compose up --build
curl http://localhost:3000/health
```

RabbitMQ management UI: `http://localhost:15672` (guest / guest).

Отправить событие (продюсер публикует в брокер):

```bash
npm run emulate:source -- --rate 10 --points ap-1,ap-2 --types PASS,DENY --duration 30
```

## Переменные окружения

| Переменная | Назначение |
|---|---|
| `DATABASE_HOST` / `DATABASE_PORT` / `DATABASE_USER` / `DATABASE_PASSWORD` / `DATABASE_NAME` | подключение к PostgreSQL |
| `RABBITMQ_URL` | строка подключения, например `amqp://guest:guest@rabbitmq:5672` |
| `APP_PORT` / `APP_HOST` | адрес HTTP-сервера (ops-эндпоинты) |
| `MQ_BATCH_SIZE` | размер батча и prefetch консьюмера (по умолчанию `100`) |
| `PUBLISH_CONFIRM_TIMEOUT_MS` | таймаут ожидания publisher confirm при рассылке подписчикам (по умолчанию `10000`) |
| `SHUTDOWN_TIMEOUT_MS` | жёсткий таймаут graceful shutdown (по умолчанию `15000`) |
| `LOG_LEVEL` | уровень логов: `debug` / `info` / `warn` / `error` (по умолчанию `info`) |
| `MQ_SINGLE_ACTIVE_CONSUMER` | `x-single-active-consumer` для входной очереди: гарантия порядка по точке (по умолчанию `true`) |

## Структура проекта

- `src/mq/` — подключение (с реконнектом), топология, публикация (outbound), консьюмер, redrive DLQ.
- `src/events/` — модель и валидация события.
- `src/metrics/` — счётчики и экспорт в формате Prometheus.
- `src/config/` — env, логгер, ORM, автоприменение миграций (`migrate.ts`).
- `src/migrations/` — миграции схемы (компилируются в `dist/migrations`); применяются автоматически при старте.

## Тесты

```bash
docker compose --profile test up -d
npm test
```

- unit — валидация, публикация (мок канала), консьюмер (идемпотентность, retry/DLQ, republish), автоприменение миграций (advisory-lock, передача транзакции, логирование).
- integration — `events.in → consumer → PostgreSQL → events`, retry/DLQ, graceful shutdown, а также применение миграций (идемпотентность и сериализация экземпляров через advisory-lock).
- CI — [`.github/workflows/ci.yml`](.github/workflows/ci.yml): lint → build → unit → integration (сервисы PostgreSQL и RabbitMQ поднимаются автоматически).

Отдельные команды:

```bash
npm run test:unit           # только unit-тесты (без БД и брокера)
npm run test:integration:db # интеграция с БД (нужен postgres-test)
```

Интеграционный тест миграций ([`tests/integration/migrate.test.ts`](tests/integration/migrate.test.ts)) требует доступного PostgreSQL; если БД недоступна, он пропускается с предупреждением, а не падает. Запустить только его:

```bash
npx dotenv -e .env.test cross-env NODE_OPTIONS=--experimental-vm-modules jest --config jest.config.mjs tests/integration/migrate.test.ts --runInBand
```

## Демонстрация нагрузки

```bash
npx tsx scripts/load-generator.ts --rate 2000 --duration 30 --point ap-demo --ramp
```

Скрипт публикует события в `events.in` и каждую секунду печатает `sent / inbound / retry / dlq / lag`, читая глубину очередей напрямую из брокера.

## Эмуляторы источника и получателя

Эмулятор **источника** (producer) имитирует точки прохода и публикует события в `events.in`:

```bash
npm run emulate:source -- --rate 10 --points ap-1,ap-2 --types PASS,DENY --duration 30
```

Эмулятор **получателя** (subscriber) — отдельный сервис-подписчик: заводит свою очередь на выходном exchange `events` и получает только «свои» события:

```bash
npm run emulate:subscriber -- --rk ap-1     # только точка ap-1
npm run emulate:subscriber -- --rk '#'      # все точки
```

Параметры subscriber: `--url` (строка подключения), `--queue` (имя очереди), `--rk` (routing key), `--prefetch`, `--duration` (авто-выход через N секунд).

## Возврат сообщений из DLQ

```bash
npm run dlq:redrive -- --limit 100
```
