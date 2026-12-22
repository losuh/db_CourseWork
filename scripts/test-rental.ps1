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

$database = 'citibike_test_rental_' + [guid]::NewGuid().ToString('N').Substring(0, 12)
$created = $false
Push-Location (Join-Path $PSScriptRoot '..')
try {
    Invoke-Compose build rental-api
    Invoke-Compose exec -T -e "TEST_DB=$database" postgres sh -ec 'createdb -U "$POSTGRES_USER" -O "$SOURCE_USER" "$TEST_DB"'
    $created = $true
    Invoke-Compose run --rm --no-deps -T -e "PGDATABASE=$database" -e RENTAL_HISTORY_ROWS=999 postgres-init psql -X -v ON_ERROR_STOP=1 -1 -f /loader.sql -f /synthetic.sql -f /synthetic_seed.sql
    Get-Content -Raw -Encoding utf8 tests/synthetic_migration.sql |
        Invoke-Compose run --rm --no-deps -T -e "PGDATABASE=$database" postgres-init psql -X -v ON_ERROR_STOP=1
    Get-Content -Raw -Encoding utf8 tests/synthetic_smoke.sql |
        Invoke-Compose run --rm --no-deps -T -e "PGDATABASE=$database" postgres-init psql -X -v ON_ERROR_STOP=1
    Get-Content -Raw -Encoding utf8 tests/test_rental_api.py |
        Invoke-Compose run --rm --no-deps -T -e "PGDATABASE=$database" rental-api python -
    Get-Content -Raw -Encoding utf8 tests/test_rental_concurrency.py |
        Invoke-Compose run --rm --no-deps -T -e "PGDATABASE=$database" rental-api python -
}
finally {
    try {
        if ($created -and $database -match '^citibike_test_rental_[0-9a-f]{12}$') {
            Invoke-Compose exec -T -e "TEST_DB=$database" postgres sh -ec 'dropdb -U "$POSTGRES_USER" "$TEST_DB"'
        }
    }
    finally {
        Pop-Location
    }
}
