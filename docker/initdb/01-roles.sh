#!/bin/sh
# Create the two non-superuser roles. The owner runs migrations; the app role
# gets only the grants listed in the migrations. Synthetic local passwords.
set -eu
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres \
  -v owner_pw="${LEDGER_OWNER_PASSWORD:-ledger_owner}" \
  -v app_pw="${LEDGER_APP_PASSWORD:-ledger_app}" <<'SQL'
CREATE ROLE ledger_owner LOGIN PASSWORD :'owner_pw' NOSUPERUSER;
CREATE ROLE ledger_app LOGIN PASSWORD :'app_pw' NOSUPERUSER;
CREATE DATABASE ledgerflow OWNER ledger_owner;
SQL
