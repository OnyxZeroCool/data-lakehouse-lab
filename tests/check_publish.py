"""Inject failures only on an isolated, disposable lab after sales_medallion has run.

From a repo checkout: docker compose exec -T -w /opt/airflow/dags -e LAB_DISPOSABLE=yes airflow-scheduler python -B - < tests/check_publish.py
"""
import os
from pathlib import Path
from uuid import uuid4
from unittest.mock import patch

if os.environ.get("LAB_DISPOSABLE") != "yes":
    raise SystemExit("Requires an explicitly selected disposable stack")

import sales_medallion as mart

ch = mart._ch_client()


def snapshot():
    version = ch.query("SELECT batch FROM analytics_mart._active").result_rows[0][0]
    rows = [ch.query(f"SELECT * FROM analytics_mart.{table} ORDER BY ALL").result_rows
            for table in mart.MART_TABLES]
    return version, rows


class FailSecond:
    def command(self, sql):
        if sql.startswith("INSERT INTO analytics_mart.sales_monthly_versions"):
            raise RuntimeError("simulated source unavailable")
        return ch.command(sql)


before = snapshot()
assert all(before[1])
with patch.object(mart, "_ch_client", return_value=FailSecond()):
    try:
        mart.publish_clickhouse()
    except RuntimeError as exc:
        assert str(exc) == "simulated source unavailable"
    else:
        raise AssertionError("Load was not interrupted")
assert snapshot() == before
print("PASS interrupted load retains all three views")

try:
    mart.verify_publish(str(uuid4()))
except ValueError as exc:
    assert "empty or different" in str(exc)
else:
    raise AssertionError("Verification accepted an empty version")
assert snapshot() == before
print("PASS failed validation retains all three views")

batch = mart.publish_clickhouse()
mart.verify_publish(batch)
after = snapshot()
assert after[0] != before[0] and after[1] == before[1]
mart.verify_publish(batch)
assert snapshot() == after
print("PASS repeat activation")

for stmt in Path("/opt/airflow/ddl/clickhouse_rollback.sql").read_text().split(";"):
    if stmt.strip():
        ch.command(stmt)
assert snapshot() == before
print("PASS rollback restores all three views")
