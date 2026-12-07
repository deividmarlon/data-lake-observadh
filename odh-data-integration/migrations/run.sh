#!/usr/bin/env bash
set -euo pipefail

: "${PG_WAIT_SECONDS:=30}"
: "${PG_WAIT_INTERVAL:=2}"
: "${DB_CONTROL_HOST:?defina DB_CONTROL_HOST}"
: "${DB_CONTROL_PORT:?defina DB_CONTROL_PORT}"
: "${DB_CONTROL_USER:?defina DB_CONTROL_USER no .env}"
: "${DB_CONTROL_PASSWORD:?defina DB_CONTROL_PASSWORD no .env}"
: "${DB_CONTROL_NAME:?defina DB_CONTROL_NAME no .env}"

export PGHOST="${DB_CONTROL_HOST}"
export PGPORT="${DB_CONTROL_PORT}"
export PGUSER="${DB_CONTROL_USER}"
export PGPASSWORD="${DB_CONTROL_PASSWORD}"

echo ">> Aguardando Postgres em ${PGHOST}:${PGPORT} (timeout: ${PG_WAIT_SECONDS}s)..."

end=$((SECONDS + PG_WAIT_SECONDS))
until pg_isready >/dev/null 2>&1; do
  if (( SECONDS >= end )); then
    echo "!! Timeout aguardando Postgres em ${PGHOST}:${PGPORT}"
    exit 1
  fi
  sleep "${PG_WAIT_INTERVAL}"
done

if ! psql -d postgres -v ON_ERROR_STOP=1 -tAc "SELECT 1" >/dev/null; then
  echo "!! Não foi possível entrar no Postgres como '${DB_CONTROL_USER}'."
  echo "!! O usuário e a senha do Postgres são definidos só na PRIMEIRA subida do volume."
  echo "!! Se você trocou DB_CONTROL_USER ou DB_CONTROL_PASSWORD no .env depois disso,"
  echo "!! recrie os volumes com 'docker compose down -v' e suba de novo."
  exit 1
fi
echo ">> Postgres pronto e autenticado como '${DB_CONTROL_USER}'"

echo ">> Banco de controle: ${DB_CONTROL_NAME}"
psql -d postgres -v ON_ERROR_STOP=1 -q -v db="${DB_CONTROL_NAME}" <<'SQL'
SELECT format('CREATE DATABASE %I', :'db')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'db')
\gexec
SQL

shopt -s nullglob
FILES=(/migrations/*.sql)
if (( ${#FILES[@]} == 0 )); then
  echo ">> Nenhum .sql em /migrations"
else
  for f in "${FILES[@]}"; do
    echo ">> Executando ${f}"
    psql -v ON_ERROR_STOP=1 -q -d "${DB_CONTROL_NAME}" -f "${f}"
  done
fi

echo ">> Fim das migrations"
