#!/bin/bash
set -euo pipefail
airflow db migrate
# Only create a missing demo account. Fail explicitly on CLI or database errors.
if ! airflow users list -o json | python -c 'import json,os,sys; sys.exit(not any(u["username"] == os.environ["ADMIN_USER"] for u in json.load(sys.stdin)))'; then
    airflow users create --username "$ADMIN_USER" --password "$ADMIN_PASSWORD" \
        --firstname Lab --lastname Admin --role Admin --email admin@example.com
fi
airflow pools set spark_pool 1 "one spark-submit at a time"
