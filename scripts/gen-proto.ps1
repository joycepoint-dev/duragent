$ErrorActionPreference = "Stop"
$RepoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")

# Ensure common tool locations are on PATH (buf, go/bin)
$GoBin = Join-Path (& go env GOPATH) "bin"
$ExtraPaths = @($GoBin)
if (Test-Path "D:\buf\bin") { $ExtraPaths += "D:\buf\bin" }
$env:Path = ($ExtraPaths -join ";") + ";" + $env:Path

Push-Location (Join-Path $RepoRoot "proto")
try {
    Write-Host "Running buf lint..."
    & buf lint
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    Write-Host "Running buf generate..."
    & buf generate
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    Write-Host "Protobuf code generation succeeded."
} finally {
    Pop-Location
}
