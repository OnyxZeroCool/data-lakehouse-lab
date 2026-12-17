#!/bin/bash
set -eu
superset db upgrade
superset fab create-admin --username "$ADMIN_USER" --password "$ADMIN_PASSWORD" \
    --firstname Lab --lastname Admin --email admin@example.com
superset init
# Only URLs derived from the local lab environment are configured here.
encode() { python -c 'import os,sys,urllib.parse;print(urllib.parse.quote(os.environ[sys.argv[1]],safe=""))' "$1"; }
superset set-database-uri -d ClickHouse -u "clickhousedb://$(encode CLICKHOUSE_USER):$(encode CLICKHOUSE_PASSWORD)@clickhouse:8123/default"
superset set-database-uri -d Greenplum -u "postgresql://$(encode GP_USER):$(encode GP_PASSWORD)@greenplum:5432/$(encode GP_DB)"
