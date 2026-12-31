#!/usr/bin/env bash
set -euo pipefail

DATABASE_URL="${DATABASE_URL:-postgres://duragent:duragent@localhost:55432/duragent?sslmode=disable}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

cd "${REPO_ROOT}/kernel"
echo "Applying Duragent PostgreSQL migrations to ${DATABASE_URL} ..."
go run ./cmd/duragentd --migrate-only --database-url "${DATABASE_URL}"
echo "Migrations completed successfully."
