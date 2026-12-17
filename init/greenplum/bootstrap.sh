#!/bin/bash
# Инициализация Greenplum: завести базу gpadmin (дефолтная у образа — postgres),
# затем пересоздать демо-таблицу sales. Запускается через `make gp-init`.
set -e
source /usr/local/gpdb/greenplum_path.sh

psql -v ON_ERROR_STOP=1 -U gpadmin -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='gpadmin'" | grep -q 1 \
  || psql -v ON_ERROR_STOP=1 -U gpadmin -d postgres -c "CREATE DATABASE gpadmin"

psql -v ON_ERROR_STOP=1 -U gpadmin -d gpadmin -f /init/init.sql
