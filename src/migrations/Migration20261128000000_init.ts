import { Migration } from '@mikro-orm/migrations';

// Первая миграция: создание таблиц access_points и events.
// Используется миграция вместо `schema:create` в рантайме: схема должна быть
// версионирована и применяться тем же механизмом, что и все последующие миграции.
// Это обеспечивает одинаковый процесс деплоя на всех этапах.
export class Migration20261128000000_init extends Migration {
    async up(): Promise<void> {
        this.addSql(`
      CREATE TABLE access_points (
        id          VARCHAR(64) PRIMARY KEY,
        name        VARCHAR(255) NOT NULL,
        created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
      );
    `);

        this.addSql(`
      CREATE TABLE events (
        id            BIGSERIAL PRIMARY KEY,
        event_id      VARCHAR(64) NOT NULL,
        access_point  VARCHAR(64) NOT NULL REFERENCES access_points(id),
        type          VARCHAR(64) NOT NULL,
        occurred_at   TIMESTAMPTZ NOT NULL,
        payload       JSONB NOT NULL DEFAULT '{}',
        received_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
        UNIQUE (event_id)
      );
    `);

        this.addSql(`
      CREATE INDEX events_access_point_idx ON events (access_point, occurred_at);
    `);
    }

    async down(): Promise<void> {
        this.addSql('DROP INDEX IF EXISTS events_access_point_idx;');
        this.addSql('DROP TABLE IF EXISTS events;');
        this.addSql('DROP TABLE IF EXISTS access_points;');
    }
}
