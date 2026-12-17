"""Run with docker compose exec -T spark-iceberg python < tests/spark_regression.py."""
import ast
from pathlib import Path
from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[2]").appName("sales-regression")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())


def query(file):
    # Use the production SQL on session-local inputs, without running the writers.
    tree = ast.parse(Path("/home/iceberg/jobs", file).read_text())
    sql, = [node.value for node in ast.walk(tree) if isinstance(node, ast.Constant)
            and isinstance(node.value, str) and "WITH " in node.value and "SELECT " in node.value]
    return sql.replace("hive.landing.sales_events", "test_events").replace("hive.landing.sales", "test_sales")


spark.sql("""CREATE TEMP VIEW test_sales AS SELECT 1L id, DATE '2026-01-01' sale_date,
             'West' region, 'book' product, 2.0 amount, 'greenplum' _source,
             TIMESTAMP '2026-12-01 00:00:00' _loaded_at""")
rows = ["(1,1,9,3,100)", "(1,2,0,0,200)", "(1,2,0,1,300)", "(1,2,1,0,400)",
        "(NULL,1,2,2,55)", "(NULL,2,2,3,66)", "(2,2,1,3,0)"]
try:
    for dataset in (rows, rows[::-1]):
        spark.sql(f"""CREATE OR REPLACE TEMP VIEW test_events AS SELECT id,
                    TIMESTAMP '2026-01-01 00:00:00' + h * INTERVAL 1 HOUR ts,
                    'North' region, 'pen' product, amount, 'kafka' _source,
                    TIMESTAMP '2026-12-01 00:00:00' _loaded_at, kafka_partition, kafka_offset
                    FROM VALUES {','.join(dataset)} AS v(id,h,kafka_partition,kafka_offset,amount)""")
        core = spark.sql(query("sales__core__build.py")).collect()
        assert len(core) == 5 and sum(r.id is None for r in core) == 2, core
        assert [r.amount for r in core if r._source == "kafka" and r.is_valid] == [400], core
        quality = spark.sql(query("sales__mart__quality.py")).where("_source = 'kafka'").first()
        assert (quality.rows_cnt, quality.null_id_cnt, quality.dup_id_cnt) == (7, 2, 3), quality
    print("PASS Spark dedup, nulls, two input orders")
finally:
    spark.stop()
