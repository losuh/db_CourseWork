# Citi Bike

Курсовой проект по базам данных. PostgreSQL обслуживает учебный прокат, а Airflow загружает поездки Citi Bike и снимки станций GBFS по цепочке MinIO → PostgreSQL (`staging`) → ClickHouse (`analytics`).

## Запуск

Установите Docker с Linux-контейнерами и Compose v2. Если `.env` ещё нет, скопируйте [.env.example](.env.example) в `.env` и замените демонстрационные пароли и ключи.

```sh
docker compose up -d --wait --wait-timeout 240
docker compose ps -a
```

| Сервис | Адрес по умолчанию |
|---|---|
| API проката | [Swagger UI](http://127.0.0.1:8081/docs) |
| Airflow | [Веб-интерфейс](http://127.0.0.1:8080) |
| PostgreSQL | `127.0.0.1:5433`, база `citibike` |
| MinIO | [Консоль](http://127.0.0.1:9001), S3 на `127.0.0.1:9000` |
| ClickHouse | `127.0.0.1:8123` (HTTP), `127.0.0.1:9002` (native), база `analytics` |

## Демонстрация проката

1. В Swagger создайте тип велосипеда через `POST /bicycle-types` и добавьте для него действующий тариф через `POST /tariffs`.
2. Зарегистрируйте велосипед через `POST /bicycles` и оформите выдачу через `POST /rentals`.
3. Верните велосипед через `POST /rentals/{trip_id}/return` и проверьте платёж через `GET /rentals/{trip_id}/payment`. На свежих демоданных возврат на заполненную станцию 50 даёт HTTP 409 (`P2004`). Повторите возврат на станцию 49.

На существующей базе обновите права API командой `docker compose run --rm --no-deps postgres-init`. Для проверки проката на временной базе запустите [`./scripts/test-rental.ps1`](scripts/test-rental.ps1) в PowerShell 7 при работающем PostgreSQL.

## Загрузка данных

- Включите `citibike_trips_raw` для ежемесячной загрузки поездок. Для прошлых месяцев используйте **Backfill** по первым числам месяца (UTC).
- Включите `citibike_gbfs_raw` для сбора статусов станций каждые 15 минут и сведений о станциях раз в сутки.
- Для повторной загрузки из MinIO запустите `citibike_analytics` с параметром `month` для поездок или парой `gbfs_date_from` и `gbfs_date_to` для диапазона снимков.

## Материалы курсовой

- [Пояснительная записка](report/Курсовая.docx)
- [Отчёты PostgreSQL](docker/postgres/synthetic_reports.sql) и [отчёты ClickHouse](docker/clickhouse/trip_reports.sql)
- [Замеры PostgreSQL до и после добавления индексов](report/postgresql-benchmark.md)
