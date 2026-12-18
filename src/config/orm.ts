import { MikroORM } from '@mikro-orm/core';
import { Migrator } from '@mikro-orm/migrations';
import { PostgreSqlDriver } from '@mikro-orm/postgresql';
import { type Env } from './env.js';

export async function initOrm(env: Env) {
  const orm = await MikroORM.init({
    driver: PostgreSqlDriver,          // Драйвер PostgreSQL
    // Сущности не используются: доступ к данным — через em.execute (raw SQL),
    // схема управляется миграциями. Пустой массив + warnWhenNoEntities=false
    // отключают авто-обнаружение сущностей: без этого MikroORM 7 падает
    // с "No entities were discovered".
    entities: [],
    discovery: { warnWhenNoEntities: false },
    host: env.DATABASE_HOST,           // Хост базы данных
    port: env.DATABASE_PORT,           // Порт PostgreSQL
    user: env.DATABASE_USER,           // Имя пользователя
    password: env.DATABASE_PASSWORD,   // Пароль
    dbName: env.DATABASE_NAME,         // Имя базы данных
    migrations: {
      path: 'dist/migrations', // path — каталог скомпилированных миграций (.js) для рантайма.
      pathTs: 'src/migrations', // pathTs — каталог исходных миграций (.ts) для CLI (mikro-orm migration:create). 
      // Без pathTs CLI генерирует файлы в dist/, которые затираются при пересборке.
      glob: '!(*.d).{js,ts}', // Фильтр файлов миграций: пропускает declaration-файлы (.d.ts).
    },
    extensions: [Migrator], // Подключает расширение Migrator для выполнения миграций через Migrator.execute().
  });
  return orm;
}