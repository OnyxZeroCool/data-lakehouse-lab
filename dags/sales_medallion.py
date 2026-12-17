"""
Медальон-пайплайн: landing → core → mart → publish в ClickHouse + сверки.

  seed_greenplum → landing_from_gp ─┐
  landing_from_kafka ───────────────┴→ core_build → mart_build → mart_quality
                                        → publish_clickhouse → verify_publish

Слои (всё в Iceberg, схемы hive.landing / hive.core / hive.mart):
  landing — сырьё 1:1 + _loaded_at/_source (jobs/sales__landing__*.py);
  core    — единая схема, дедуп, флаг is_valid (jobs/sales__core__build.py);
  mart    — витрины + качество данных (jobs/sales__mart__*.py);
  publish — версионные таблицы MergeTree и публичные представления: BI крутит дашборды по CH,
            не дёргая Spark. CH сам читает parquet витрин из RustFS через
            icebergS3() — без тяжёлых insert'ов через драйвер.

Все задания Spark используют spark_pool с одним слотом. Из двух готовых
задач запускается одна, вторая ждёт освобождения слота.

Работает и без Kafka-профиля: если analytics.sales_events нет, landing_from_kafka
создаст пустую таблицу, и пайплайн пройдёт только по greenplum-ветке.
"""
from __future__ import annotations

import os
from pathlib import Path
from uuid import UUID, uuid4

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

from lib.gp_seed import GP_DSN, seed_greenplum
from lib.spark_task import spark_submit_task

# что копируем в ClickHouse: витрина → колонки (порядок = DDL ниже)
MART_TABLES = {
    "sales_by_region_product_monthly":
        "sale_month, _source, region, product, orders_cnt, total_amount, avg_amount",
    "sales_monthly":
        "sale_month, _source, orders_cnt, total_amount, regions_cnt, products_cnt",
    "sales_quality":
        "_source, month, rows_cnt, null_id_cnt, null_region_cnt, null_amount_cnt, "
        "dup_id_cnt, amount_out_of_range_cnt, checked_at",
}

def _ch_client():
    import clickhouse_connect
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"), port=8123,
        username=os.environ.get("CLICKHOUSE_USER", "default"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", "clickhouse"))


def publish_clickhouse():
    """Stage isolated partitions. A partial batch cannot change the public views."""
    ch = _ch_client()
    ddl = Path(__file__).resolve().parents[1] / "ddl" / "clickhouse_up.sql"
    for stmt in ddl.read_text(encoding="utf-8").split(";"):
        if stmt.strip():
            ch.command(stmt)
    batch = str(uuid4())
    for table, cols in MART_TABLES.items():
        ch.command(
            f"INSERT INTO analytics_mart.{table}_versions (_batch, {cols}) "
            f"SELECT toUUID('{batch}'), {cols} FROM icebergS3(lake, filename='mart.db/{table}')"
        )
    return batch


def _check_and_activate(ch, batch, gp_total):
    """Check all aggregates and DQ before one atomic pointer exchange."""
    batch = str(UUID(batch))
    current = ch.query("SELECT batch FROM analytics_mart._active").result_rows
    if len(current) > 1:
        raise RuntimeError("Ambiguous active release")
    if current and str(current[0][0]) == batch:
        return  # Retried after a successful exchange.
    for table, cols in MART_TABLES.items():
        # These are compact monthly aggregates. Match every row including counts,
        # dimensions and duplicate multiplicity, at the destination timestamp precision.
        projection = cols.replace("checked_at", "toDateTime(checked_at)")
        candidate = ch.query(
            f"SELECT {projection} FROM analytics_mart.{table}_versions "
            f"WHERE _batch = toUUID('{batch}') ORDER BY ALL"
        ).result_rows
        source = ch.query(
            f"SELECT {projection} FROM icebergS3(lake, filename='mart.db/{table}') ORDER BY ALL"
        ).result_rows
        if not candidate or candidate != source:
            raise ValueError(f"{table}: empty or different from Iceberg")
        print(f"{table}: {len(candidate)} verified rows")

    mart_total = ch.query(
        "SELECT sum(total_amount) FROM analytics_mart.sales_monthly_versions "
        f"WHERE _batch = toUUID('{batch}') AND _source = 'greenplum'"
    ).result_rows[0][0]
    core_total = ch.query(
        "SELECT sum(amount) FROM icebergS3(lake, filename='core.db/sales') "
        "WHERE is_valid AND _source = 'greenplum'"
    ).result_rows[0][0]
    if mart_total != core_total or core_total > gp_total:
        raise ValueError("Totals differ across mart, valid core and Greenplum")
    # Only _next is reset. All views keep reading _active until EXCHANGE succeeds.
    previous = f"toUUID('{UUID(str(current[0][0]))}')" if current else "NULL"
    ch.command("TRUNCATE TABLE analytics_mart._next")
    ch.command(f"INSERT INTO analytics_mart._next SELECT toUUID('{batch}'), {previous}")
    ch.command("EXCHANGE TABLES analytics_mart._active AND analytics_mart._next")
    print(f"Published all three views for {batch}")


def verify_publish(batch):
    import psycopg2
    from contextlib import closing
    with closing(psycopg2.connect(GP_DSN)) as conn, conn.cursor() as cur:
        cur.execute("SELECT coalesce(sum(amount), 0) FROM sales")
        gp_total = cur.fetchone()[0]
    _check_and_activate(_ch_client(), batch, gp_total)


with DAG(
    dag_id="sales_medallion",
    max_active_runs=1,
    schedule=None,                       # запуск вручную из UI
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["datastack", "demo", "medallion", "iceberg", "clickhouse"],
) as dag:

    seed = PythonOperator(task_id="seed_greenplum", python_callable=seed_greenplum)
    landing_gp = spark_submit_task("landing_from_gp", "sales__landing__from_gp.py", packages="jdbc")
    landing_kafka = spark_submit_task("landing_from_kafka", "sales__landing__from_kafka.py")
    core = spark_submit_task("core_build", "sales__core__build.py")
    mart = spark_submit_task("mart_build", "sales__mart__build.py")
    quality = spark_submit_task("mart_quality", "sales__mart__quality.py")
    publish = PythonOperator(task_id="publish_clickhouse", python_callable=publish_clickhouse)
    verify = PythonOperator(task_id="verify_publish", python_callable=verify_publish,
                            op_kwargs={"batch": publish.output})

    seed >> landing_gp
    [landing_gp, landing_kafka] >> core >> mart >> quality >> publish >> verify
