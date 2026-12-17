"""
Демо-DAG: стриминговый ингест Kafka → Iceberg по расписанию (микробатчи).

  produce_events → spark_kafka_to_iceberg → verify_counts

1) produce_events         — шлёт пачку JSON-событий продаж в топик sales_events
                            (confluent-kafka, вшит в airflow-образ).
2) spark_kafka_to_iceberg — spark-submit jobs/kafka_to_iceberg.py: Structured
                            Streaming с trigger(availableNow) дочитывает бэклог
                            топика в Iceberg и завершается. Checkpoint на S3 —
                            каждый запуск берёт только новые события.
3) verify_counts          — каждая подтверждённая пара (partition, offset)
                            текущей отправки встречается в Iceberg ровно один раз.

Требует профили kafka и impala. Запуск вручную из UI.
"""
from __future__ import annotations

import os
from contextlib import closing

import pendulum
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

from lib.spark_task import spark_submit_task

BATCH_SIZE = 500


def produce_events():
    from scripts.kafka_produce_sales import send_batch
    return send_batch(BATCH_SIZE)


def verify_counts(positions):
    from impala.dbapi import connect
    from scripts.kafka_produce_sales import verify_positions
    conn = connect(host=os.environ.get("IMPALA_HOST", "impalad"), port=21050, auth_mechanism="NOSASL")
    with closing(conn), closing(conn.cursor()) as cur:
        cur.execute("INVALIDATE METADATA analytics.sales_events")
        verify_positions(cur, positions, BATCH_SIZE)


with DAG(
    dag_id="kafka_pipeline",
    max_active_runs=1,
    schedule=None,                       # запуск вручную из UI
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["datastack", "demo", "kafka", "iceberg"],
) as dag:

    t1 = PythonOperator(
        task_id="produce_events",
        python_callable=produce_events,
        show_return_value_in_logs=False,
    )

    t2 = spark_submit_task("spark_kafka_to_iceberg", "kafka_to_iceberg.py", packages="kafka")

    t3 = PythonOperator(
        task_id="verify_counts",
        python_callable=verify_counts,
        op_kwargs={"positions": t1.output},
    )

    t1 >> t2 >> t3
