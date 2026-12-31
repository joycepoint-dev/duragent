param(
    [string]$DatabaseUrl = $(if ($env:DATABASE_URL) { $env:DATABASE_URL } else { "postgres://duragent:duragent@localhost:55432/duragent?sslmode=disable" })
)

$ErrorActionPreference = "Stop"
$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")

Push-Location (Join-Path $RepoRoot "kernel")
try {
    Write-Host "Applying Duragent PostgreSQL migrations to $DatabaseUrl ..."
    & go run ./cmd/duragentd --migrate-only --database-url $DatabaseUrl
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    Write-Host "Migrations completed successfully."
} finally {
    Pop-Location
}
