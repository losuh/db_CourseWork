[CmdletBinding(SupportsShouldProcess, ConfirmImpact = 'High')]
param()

$ErrorActionPreference = 'Stop'

if (-not $PSCmdlet.ShouldProcess('PostgreSQL synthetic (SOURCE_DB)', 'Delete rental data and restore demo data')) {
    return
}

$reset = @'
\getenv owner SOURCE_USER
SET LOCAL ROLE :"owner";

TRUNCATE TABLE
    ONLY synthetic.audit_log,
    ONLY synthetic.payments,
    ONLY synthetic.maintenance,
    ONLY synthetic.trips,
    ONLY synthetic.bicycles,
    ONLY synthetic.tariffs,
    ONLY synthetic.bicycle_types,
    ONLY synthetic.stations,
    ONLY synthetic.users
RESTART IDENTITY RESTRICT;
'@

Push-Location (Join-Path $PSScriptRoot '..')
try {
    $reset | docker compose run --rm --no-deps -T postgres-init psql -X -v ON_ERROR_STOP=1 -1 -f - -f /synthetic_seed.sql
    if ($LASTEXITCODE -ne 0) {
        throw "Synthetic reset failed (exit $LASTEXITCODE)."
    }

    Write-Output 'Synthetic demo data restored.'
}
finally {
    Pop-Location
}
