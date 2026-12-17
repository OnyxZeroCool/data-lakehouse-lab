FROM apache/superset:6.1.0
USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache \
    clickhouse-connect==1.14.0 psycopg2-binary==2.9.13 \
 && /app/.venv/bin/python -c "import clickhouse_connect, psycopg2"
USER superset
