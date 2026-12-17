"""
Генератор событий продаж в Kafka (топик sales_events).

Запуск из python-контейнера:
    docker compose exec python python scripts/kafka_produce_sales.py [N]
N — сколько событий отправить (по умолчанию 1000).

Событие — JSON той же формы, что таблица sales в Greenplum:
    {"id": 1, "ts": "2026-06-11T12:00:00", "region": "north",
     "product": "widget", "amount": 123.45}
"""
import json
import os
import random
import sys
from datetime import datetime, timedelta


BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "sales_events")

REGIONS = ["north", "south", "east", "west"]
PRODUCTS = ["widget", "gadget", "gizmo", "doohickey"]


def make_event(i: int, base_ts: datetime) -> dict:
    return {
        "id": i,
        "ts": (base_ts + timedelta(seconds=i)).isoformat(timespec="seconds"),
        "region": random.choice(REGIONS),
        "product": random.choice(PRODUCTS),
        "amount": round(random.uniform(1, 1000), 2),
    }


def send_batch(n: int, producer=None) -> list[list[int]]:
    """Only acknowledge a batch after every message has an assigned position."""
    if n < 1:
        raise ValueError("Batch size must be positive")
    if producer is None:
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True})
    base_ts = datetime.now().replace(microsecond=0)
    delivered = []
    failed = []

    def on_delivery(err, msg):
        if err is not None:
            failed.append(str(err))
        else:
            delivered.append([msg.partition(), msg.offset()])

    for i in range(1, n + 1):
        event = make_event(i, base_ts)
        producer.produce(TOPIC, key=event["region"], value=json.dumps(event), on_delivery=on_delivery)
        producer.poll(0)
    remaining = producer.flush(30)
    if remaining or failed or len(delivered) != n:
        raise RuntimeError(f"Kafka delivered {len(delivered)}/{n}, pending={remaining}, errors={len(failed)}")
    validate_positions(delivered, n)
    print(f"Kafka confirmed {n} messages in {TOPIC}")
    return delivered


def validate_positions(positions, size):
    if not positions or len(positions) != size:
        raise ValueError("Missing Kafka acknowledgements")
    if any(len(pair) != 2 or any(type(v) is not int or v < 0 for v in pair) for pair in positions):
        raise ValueError("Invalid Kafka position")
    expected = {tuple(pair) for pair in positions}
    if len(expected) != size:
        raise ValueError("Duplicate Kafka acknowledgements")
    return expected


def verify_positions(cursor, positions, size):
    """Check actual records for this run only, even with interleaved producers."""
    expected = validate_positions(positions, size)
    observed = {}
    for partition in sorted({p for p, _ in expected}):
        offsets = sorted(offset for p, offset in expected if p == partition)
        # Integers were validated above. Only query offsets acknowledged for this batch.
        values = ",".join(str(v) for v in offsets)
        cursor.execute(
            "SELECT kafka_offset, count(*) FROM analytics.sales_events "
            f"WHERE kafka_partition = {partition} AND kafka_offset IN ({values}) GROUP BY kafka_offset"
        )
        for offset, count in cursor.fetchall():
            observed[partition, offset] = count
    missing = expected.difference(observed)
    duplicates = [pos for pos, count in observed.items() if count != 1]
    if missing or duplicates or set(observed) != expected:
        raise RuntimeError(f"Kafka mismatch: missing={len(missing)}, duplicates={len(duplicates)}")
    print(f"Verified {len(expected)} acknowledged positions exactly once in Iceberg")


if __name__ == "__main__":
    send_batch(int(sys.argv[1]) if len(sys.argv) > 1 else 1000)
