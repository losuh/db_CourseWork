# Citi Bike · локальная инфраструктура

Docker Compose запускает API учебного проката, Apache Airflow, PostgreSQL, MinIO и ClickHouse в одной сети `citibike_default`. Конфигурация рассчитана на локальную разработку. Порты опубликованы только на `127.0.0.1`.

## Запуск

Нужны Docker с Linux-контейнерами и Docker Compose v2 с поддержкой `--wait`. В Windows запустите Docker Desktop и откройте PowerShell в корне проекта.

```powershell
# Только если .env ещё нет
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

В Linux и macOS можно использовать `cp -n .env.example .env`. В существующем рабочем каталоге локальный `.env` уже подготовлен. При новой установке замените демонстрационные пароли и ключи в копии **до первого запуска**. Для логинов и паролей используйте латинские буквы, цифры, дефис и подчёркивание. Пароль MinIO должен содержать минимум 8 символов. Пример генерации ключа Fernet и отдельного секрета через Python приведён ниже.

```shell
python -c "import secrets; print(secrets.token_urlsafe(32) + '=')"
python -c "import secrets; print(secrets.token_hex(32))"
```

Вторую команду запускайте отдельно для каждого пароля и секрета. Сохраняйте `AIRFLOW_FERNET_KEY` вместе с локальной конфигурацией. Файл `.env` исключён из Git.

```shell
docker compose config -q
docker compose up -d --wait --wait-timeout 240
docker compose ps -a
```

При первом запуске Docker скачает образы. PostgreSQL создаст две базы с отдельными владельцами. В базе `citibike` сервис `postgres-init` создаёт схемы `staging` и `synthetic`, применяет миграцию проката и загружает начальные данные. `clickhouse-init` создаёт таблицы и представления базы `analytics`, `minio-init` создаёт бакет и ключ, а `airflow-init` подготавливает метаданные Airflow. API проката ждёт успешного `postgres-init`. Ожидается **восемь контейнеров healthy** и **четыре init-контейнера Exited (0)**. При повторном запуске данные сохраняются.

## Адреса и доступ

В таблице приведены значения портов из [.env.example](.env.example). При конфликте поменяйте только внешний порт в `.env` и повторите `docker compose up -d --wait`. Между контейнерами используются имена сервисов и постоянные внутренние порты.

| Сервис | С компьютера | Внутри Docker | Параметры в `.env` |
|---|---|---|---|
| API учебного проката | [Swagger UI](http://127.0.0.1:8081/docs) | `rental-api:8080` | `RENTAL_API_PORT`, `RENTAL_APP_PASSWORD` |
| Airflow UI и API | [127.0.0.1:8080](http://127.0.0.1:8080) | `airflow-api:8080` | `AIRFLOW_USER`, `AIRFLOW_PASSWORD` |
| PostgreSQL, учебный прокат | `127.0.0.1:5433` | `postgres:5432` | `SOURCE_DB`, `app_user`, `RENTAL_APP_PASSWORD` |
| PostgreSQL, метаданные Airflow | `127.0.0.1:5433` | `postgres:5432` | `AIRFLOW_DB`, `AIRFLOW_DB_USER`, `AIRFLOW_DB_PASSWORD` |
| MinIO, консоль | [127.0.0.1:9001](http://127.0.0.1:9001) | `minio:9001` | `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` |
| MinIO, S3 API | [127.0.0.1:9000](http://127.0.0.1:9000/minio/health/ready) | `minio:9000` | `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, бакет `MINIO_BUCKET` |
| ClickHouse, HTTP | [127.0.0.1:8123](http://127.0.0.1:8123/ping) | `clickhouse:8123` | `CLICKHOUSE_DB`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` |
| ClickHouse, native | `127.0.0.1:9002` | `clickhouse:9000` | Те же учётные данные ClickHouse |

Для DataGrip выберите PostgreSQL с базой `citibike` или ClickHouse с базой `analytics`. База `airflow` служит только для метаданных. Роль источника не может подключаться к базе Airflow и наоборот. Администратор PostgreSQL задаётся через `POSTGRES_USER` и `POSTGRES_PASSWORD`.

## Состав проекта

- [compose.yaml](compose.yaml) задаёт образы, сеть, тома, зависимости, подключения и healthcheck.
- [docker/postgres/01-databases.sql](docker/postgres/01-databases.sql) создаёт базы и владельцев при первом запуске PostgreSQL с пустым томом.
- [docker/postgres/loader.sql](docker/postgres/loader.sql) создаёт роли загрузчика и приложения. Права загрузчика на исходные партии выдаёт [staging.sql](docker/postgres/staging.sql).
- [dags/](dags/) подключается в Airflow только для чтения. Встроенные примеры отключены.
- [SYNTHETIC.md](SYNTHETIC.md) описывает учебный прокат в PostgreSQL, операции и проверку требований по БД.
- [ANALYTICS.md](ANALYTICS.md) описывает таблицы и отчёты ClickHouse, правила очистки и загрузку за выбранный месяц.
- [SUMMARY.md](SUMMARY.md) описывает план курсового проекта.

## Демонстрация проката

Откройте [Swagger UI](http://127.0.0.1:8081/docs) или [схему OpenAPI](http://127.0.0.1:8081/openapi.json). В API доступны справочники клиентов, станций и типов транспорта, выдача, возврат с оплатой, открытие и закрытие ремонта и три отчёта. Параметры фильтрации, сортировки и страниц описаны в OpenAPI. API использует роль `app_user` и вызывает бизнес-функции в PostgreSQL.

Для нового типа велосипеда вызовите `POST /bicycle-types`, затем `POST /tariffs` с полученным `type_id`, стоимостью разблокировки `unlock_fee` и ценой за минуту `price_per_minute`. Без `valid_from` тариф действует сразу. Для отложенного вступления в силу укажите дату и время с часовым поясом, например `2099-01-01T00:00:00Z`. Затем зарегистрируйте велосипед через `POST /bicycles` и выдайте его через `POST /rentals`. Если действующего тарифа ещё нет, выдача возвращает HTTP 409 с кодом `P2005`.

Полную проверку проката можно запустить на временной базе командой `./scripts/test-rental.ps1` из PowerShell 7 при работающем PostgreSQL. Скрипт проверяет миграцию, SQL, HTTP и конфликт двух подключений, затем удаляет тестовую базу. [Порядок демонстрации](docs/DEFENSE.md)

Чтобы вернуть учебный прокат к исходным демоданным, выполните в PowerShell 7 при работающем PostgreSQL.

```powershell
./scripts/reset-synthetic.ps1
```

После подтверждения скрипт удаляет данные проката вместе с историей и заново загружает демоданные в одной транзакции. Схема, права API, `staging`, ClickHouse, MinIO и Airflow сохраняются. Параметр `-WhatIf` показывает действие без обращения к базе.

**Образы.** Apache Airflow `3.4.1`, PostgreSQL `16.14-bookworm`, ClickHouse `26.3.78.119`. Для MinIO используется [сборка CoolLabs](https://github.com/coollabsio/minio/pkgs/container/minio/557103840) с фиксированным тегом `RELEASE.2025-10-15T17-29-55Z` и SHA-256 образа. [Последний релиз MinIO Community](https://github.com/minio/minio/releases/tag/RELEASE.2025-10-15T17-29-55Z) опубликован в исходниках. Для локального стенда Airflow использует SimpleAuthManager. Не публикуйте этот стенд в интернете.

## Как Airflow видит сервисы

Airflow использует LocalExecutor. Задачи выполняет локально планировщик, поэтому Redis и отдельные воркеры не нужны. `airflow-api` обслуживает UI и API, `airflow-dag-processor` разбирает файлы DAG, `airflow-triggerer` обслуживает отложенные задачи.

| Connection ID | Провайдер | Назначение |
|---|---|---|
| `source_postgres` | PostgresHook | База `citibike`, чтение и запись партий схемы `staging`. Учётные данные `LOADER_USER` и `LOADER_PASSWORD` |
| `minio` | S3Hook | S3 по адресу `http://minio:9000`, регион `us-east-1`, path-style |
| `clickhouse` | HTTP-клиент загрузчика | POST на `http://clickhouse:8123/` с Basic Auth и параметром `database` |

API и планировщик получают подключения к данным. Права MinIO ограничены просмотром содержимого бакета, чтением и записью объектов в нём. Удаление объектов и управление бакетами не разрешены. Ключи администратора MinIO и владельца базы источника в Airflow не передаются.

Подключения передаются через [переменные AIRFLOW_CONN_*](https://airflow.apache.org/docs/apache-airflow/stable/howto/connection.html). Они доступны во время выполнения и не отображаются в разделе Connections. Строка подключения к служебной базе задаётся отдельно через `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`.

## Сбор RAW в MinIO

При первом развёртывании включите оба DAG в [Airflow](http://127.0.0.1:8080) или через CLI после того, как процессор обнаружит файлы.

```shell
docker compose exec airflow-scheduler airflow dags unpause citibike_trips_raw
docker compose exec airflow-scheduler airflow dags unpause citibike_gbfs_raw
```

| DAG | Расписание UTC | Объекты в бакете `MINIO_BUCKET` |
|---|---|---|
| [citibike_trips_raw](dags/citibike_trips_raw.py) | Первого числа месяца в 00:00 за завершившийся месяц | `raw/trips/year=YYYY/month=MM/YYYYMM-citibike-tripdata.zip` |
| [citibike_gbfs_raw](dags/citibike_gbfs_raw.py) | Каждые 15 минут | `raw/gbfs/<feed>/date=YYYY-MM-DD/HH-MM-00.json`. У снимков `station_status` перед датой добавлен каталог `version=2.3/` |

**Архивы.** Каждый запуск ищет в [публичном S3](https://s3.amazonaws.com/tripdata/index.html) ровно один ZIP Нью-Йорка. Месяц определяется по началу интервала Airflow. Например, интервал с 1 ноября до 1 декабря соответствует `202611-citibike-tripdata.zip`. При ответе `404` за последний завершившийся месяц UTC сенсор проверяет архив каждые 6 часов до 21 дня и освобождает слот между проверками. Для более раннего месяца `404` сразу завершает задачу ошибкой без повторных попыток. Для запуска без интервала Airflow выводит сообщение с рекомендацией использовать Backfill. Проверяем размер, ETag источника, наличие CSV и CRC записей ZIP. ZIP сохраняется в исходном виде. Для каждого одновременного скачивания требуется временное место под один архив сверх объёма бакета.

После сохранения ZIP задача `load_postgres` фиксирует исходные CSV-строки в `staging`. Задача `publish_month` получает ID партии, читает её из PostgreSQL и публикует очищенные строки в ClickHouse. Для исторических месяцев откройте в [Airflow](http://127.0.0.1:8080) DAG `citibike_trips_raw`, выберите **Backfill** и задайте логические даты первого и последнего месяцев. Для одного месяца используйте одну дату в обоих полях. Сначала проверьте список дат через **Dry Run**, затем запускайте с **Max active runs = 1**. Для повтора успешно завершённого месяца выберите **All Runs**. При совпадении ETag и размера используется копия ZIP в MinIO. Исправленная версия архива записывается в `revision=<etag>/`. Автоматический catchup отключён.

Пример Backfill за январь 2026 года, включая повтор уже завершённого месяца.

```powershell
docker compose exec -T airflow-scheduler airflow backfill create --dag-id citibike_trips_raw --from-date 2026-01-01T00:00:00Z --to-date 2026-01-01T00:00:00Z --max-active-runs 1 --reprocess-behavior completed
```

**Профили и статусы станций.** Адреса берутся из [каталога GBFS](https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json). Сохраняем исходные JSON без преобразования. DAG запускается каждые 15 минут. Новый снимок `station_status` сохраняется для каждой фактической четверти часа, а `station_information` — один раз за сутки UTC. Точный момент получения хранится в метаданных `ingested_at`, время источника — в `source_last_updated`. Повторный запуск использует сохранённый снимок. В рамках того же запуска `load_postgres` загружает снимки в PostgreSQL, а `publish_snapshots` публикует новые партии в ClickHouse.

Результаты видны в [MinIO](http://127.0.0.1:9001) в бакете `citibike`, префикс `raw/`. Автоматического удаления RAW нет.

## Схемы проекта

При чистой инициализации `staging` и ClickHouse `analytics` создаются пустыми, а `synthetic` получает демонстрационные данные из [synthetic_seed.sql](docker/postgres/synthetic_seed.sql).

Схему ClickHouse при чистом запуске целиком создаёт [analytics.sql](docker/clickhouse/analytics.sql). Для GBFS она создаёт объекты только для сведений о станциях и снимков их состояния.

Для заполнения `staging` из сохранённых ZIP запускайте DAG `citibike_analytics` с параметром `month` для каждого нужного месяца. Параметры `gbfs_date_from` и `gbfs_date_to` выбирают диапазон снимков GBFS по датам UTC включительно. При пустых границах обрабатываются все сохранённые снимки. Партии с уже обработанным ETag переиспользуются. Формат партий и порядок публикации описаны в [ANALYTICS.md](ANALYTICS.md).

Для явного сброса аналитических данных дождитесь завершения активных запусков Citi Bike и выполните из корня проекта в PowerShell 7.

```powershell
./scripts/reset-analytics.ps1
```

Скрипт на время останавливает планировщик, удаляет и заново создаёт PostgreSQL `staging` и базу ClickHouse `analytics`. MinIO, `synthetic` и историю Airflow сброс сохраняет. Чтобы повторно загрузить данные после сброса, запустите DAG заново с этапа загрузки в PostgreSQL. ID партий из прежних запусков относятся к удалённой схеме.

## Проверка и управление

Откройте [диагностику Airflow](http://127.0.0.1:8080/api/v2/monitor/health). У `metadatabase`, `scheduler`, `dag_processor` и `triggerer` должен быть статус `healthy`. Для проверки подключений из планировщика без создания DAG выполните следующие команды из корня проекта.

```shell
docker compose exec airflow-scheduler airflow db check
docker compose exec airflow-scheduler python -c "from airflow.providers.postgres.hooks.postgres import PostgresHook; print(PostgresHook(postgres_conn_id='source_postgres').get_first('SELECT current_database(), current_user'))"
docker compose exec airflow-scheduler python -c "import os, sys; from airflow.providers.amazon.aws.hooks.s3 import S3Hook; ok = S3Hook(aws_conn_id='minio').check_for_bucket(os.environ['MINIO_BUCKET']); print(ok); sys.exit(0 if ok else 1)"
docker compose exec airflow-scheduler python -c "from airflow.providers.http.hooks.http import HttpHook; print(HttpHook(method='POST', http_conn_id='clickhouse').run('/', data='SELECT currentDatabase(), currentUser()').text)"
```

При стандартных именах ожидаются успешное подключение к метаданным, `citibike` с ролью `airflow_loader`, `True` и `analytics`. Для MinIO проверяем доступ к бакету напрямую, без AWS STS.

```shell
docker compose logs --tail 60 airflow-init
docker compose logs --tail 60 airflow-scheduler airflow-api
docker compose down
docker compose up -d --wait --wait-timeout 240
```

Команда `down` останавливает проект и удаляет контейнеры, сохраняя именованные тома `postgres_data`, `clickhouse_data`, `minio_data` и `airflow_logs`. Флаг `-v` удалит и данные. Изменение логинов, паролей или имён баз PostgreSQL в `.env` не меняет уже созданные роли и базы. Для существующего тома обновляйте их в PostgreSQL и конфигурации согласованно.

На заполненном томе ClickHouse изменение `CLICKHOUSE_DB` само по себе не создаёт новую базу. Сначала создайте её с нужными правами и только затем меняйте подключение, иначе healthcheck может не пройти.
