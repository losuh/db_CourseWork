$ErrorActionPreference = 'Stop'

function Invoke-Compose {
    if ($MyInvocation.ExpectingInput) {
        $input | & docker compose @args
    } else {
        & docker compose @args
    }
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose failed: $($args[0]) (exit $LASTEXITCODE)"
    }
}

function Start-Scheduler($container) {
    & docker start $container
    if ($LASTEXITCODE -ne 0) {
        throw "Could not restart the Airflow scheduler (exit $LASTEXITCODE)"
    }
}

Push-Location (Join-Path $PSScriptRoot '..')
try {
    $activeRuns = @'
SELECT count(*) FROM dag_run
WHERE dag_id IN ('citibike_trips_raw', 'citibike_gbfs_raw', 'citibike_analytics')
  AND state IN ('running', 'queued');
'@
    $running = $activeRuns | Invoke-Compose exec -T postgres sh -ec 'psql -XAt -U "$POSTGRES_USER" -d "$AIRFLOW_DB" -v ON_ERROR_STOP=1'
    if ("$running".Trim() -ne '0') {
        throw 'Wait for the active Citi Bike DAG runs to finish before resetting analytics.'
    }

    $scheduler = Invoke-Compose ps --status running --quiet airflow-scheduler
    if ($scheduler) {
        Invoke-Compose stop airflow-scheduler
    }
    $running = $activeRuns | Invoke-Compose exec -T postgres sh -ec 'psql -XAt -U "$POSTGRES_USER" -d "$AIRFLOW_DB" -v ON_ERROR_STOP=1'
    if ("$running".Trim() -ne '0') {
        if ($scheduler) {
            Start-Scheduler $scheduler
        }
        throw 'A DAG run started during shutdown. Wait for it to finish before resetting analytics.'
    }
    'DROP SCHEMA IF EXISTS staging CASCADE;' |
        Invoke-Compose run --rm --no-deps -T postgres-init psql -X -v ON_ERROR_STOP=1 -1 -f - -f /staging.sql

    $resetClickHouse = @'
client() {
    clickhouse-client --host clickhouse --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"
}
client --database default --param_target "$CLICKHOUSE_DB" --multiquery --query 'DROP DATABASE IF EXISTS {target:Identifier} SYNC; CREATE DATABASE {target:Identifier};'
client --database "$CLICKHOUSE_DB" --multiquery < /analytics.sql
'@
    $resetClickHouse | Invoke-Compose run --rm --no-deps -T --entrypoint /bin/sh clickhouse-init -ec 'tr -d "\r" | /bin/sh -e'
    if ($scheduler) {
        Start-Scheduler $scheduler
    }
}
finally {
    Pop-Location
}
