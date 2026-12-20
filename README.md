# Citi Bike · локальная инфраструктура

Docker Compose запускает Apache Airflow, PostgreSQL, MinIO и ClickHouse в одной сети `citibike_default`. Конфигурация рассчитана на локальную разработку. Порты опубликованы только на `127.0.0.1`.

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

При первом запуске Docker скачает образы. PostgreSQL создаст две базы с отдельными владельцами. `postgres-init` создаёт учебный прокат и журнал загрузок, `clickhouse-init` создаёт аналитическую схему, `minio-init` создаёт бакет и ключ, а `airflow-init` подготавливает метаданные Airflow. Ожидается **семь контейнеров healthy** и **четыре init-контейнера Exited (0)**. При повторном запуске данные сохраняются.

## Адреса и доступ

В таблице приведены значения портов из [.env.example](.env.example). При конфликте поменяйте только внешний порт в `.env` и повторите `docker compose up -d --wait`. Между контейнерами используются имена сервисов и постоянные внутренние порты.

| Сервис | С компьютера | Внутри Docker | Параметры в `.env` |
|---|---|---|---|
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
- [docker/postgres/loader.sql](docker/postgres/loader.sql) создаёт роли загрузчика и приложения. `LOADER_USER` работает с журналом `analytics.ingest_files`.
- [dags/](dags/) подключается в Airflow только для чтения. Содержит два DAG для RAW. Встроенные примеры отключены.
- [RENTAL.md](RENTAL.md) описывает учебный прокат в PostgreSQL, операции и проверку требований по БД.
- [ANALYTICS.md](ANALYTICS.md) описывает таблицы и отчёты ClickHouse, правила очистки и загрузку за выбранный месяц.
- [SUMMARY.md](SUMMARY.md) описывает план курсового проекта.

**Образы.** Apache Airflow `3.4.1`, PostgreSQL `16.14-bookworm`, ClickHouse `26.3.78.119`. Для MinIO используется [сборка CoolLabs](https://github.com/coollabsio/minio/pkgs/container/minio/557103840) с фиксированным тегом `RELEASE.2025-10-15T17-29-55Z` и SHA-256 образа. [Последний релиз MinIO Community](https://github.com/minio/minio/releases/tag/RELEASE.2025-10-15T17-29-55Z) опубликован в исходниках. Для локального стенда Airflow использует SimpleAuthManager. Не публикуйте этот стенд в интернете.

## Как Airflow видит сервисы

Airflow использует LocalExecutor. Задачи выполняет локально планировщик, поэтому Redis и отдельные воркеры не нужны. `airflow-api` обслуживает UI и API, `airflow-dag-processor` разбирает файлы DAG, `airflow-triggerer` обслуживает отложенные задачи.

| Connection ID | Провайдер | Назначение |
|---|---|---|
| `source_postgres` | PostgresHook | База `citibike`, временные таблицы передачи в ClickHouse и журнал загрузок. Учётные данные `LOADER_USER` и `LOADER_PASSWORD` |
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

Для штатного Backfill откройте DAG `citibike_trips_raw`, выберите **Backfill** и задайте логические даты первого и последнего месяцев, например **2026-09-01 00:00 UTC** и **2026-11-01 00:00 UTC**. Сначала проверьте список интервалов через **Dry Run**, затем запускайте с **Max active runs = 1**. Airflow создаст отдельный запуск на каждый месяц, который подпадает под выбранный режим повторной обработки. При повторном запуске месяца ZIP с теми же ETag и размером не скачивается. Исправленная версия архива записывается в `revision=<etag>/`. Автоматический catchup отключён.

**Станции, регионы и типы велосипедов.** Адреса берутся из [каталога GBFS](https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json). Сохраняем исходные JSON без преобразования. Для `station_status` имя файла обозначает начало фактической четверти часа, для `station_information`, `system_regions` и `vehicle_types` — начало суток UTC. Точный момент получения хранится в метаданных `ingested_at`, время источника — в `source_last_updated`. Повторный запуск в том же интервале использует существующий снимок. После сбора `publish_snapshots` публикует сохранённые снимки и справочники в ClickHouse. Для регулярного сбора Docker и Airflow должны работать.

Результаты видны в [MinIO](http://127.0.0.1:9001) в бакете `citibike`, префикс `raw/`. Автоматического удаления RAW нет.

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

При обновлении старого стенда добавьте в `.env` четыре параметра из шаблона — `LOADER_USER`, `LOADER_PASSWORD`, `MINIO_ACCESS_KEY` и `MINIO_SECRET_KEY`. Задайте новые независимые учётные данные. Для существующей роли PostgreSQL пароль автоматически не меняется.

На заполненном томе ClickHouse изменение `CLICKHOUSE_DB` само по себе не создаёт новую базу. Сначала создайте её с нужными правами и только затем меняйте подключение, иначе healthcheck может не пройти.
