"""
Собирает в NiFi демо-flow «Kafka → RustFS» через REST API (NiFi 2.x).

    ConsumeKafka (топик sales_events) → MergeContent (пачки по 100)
        → PutS3Object (s3://<WAREHOUSE_BUCKET>/nifi-landing/)

В профилях nifi, kafka и python:
    docker compose exec python python scripts/nifi_provision_flow.py

Повторный запуск проверяет существующую группу, настройки S3 и маршруты.
Адрес/креды берёт из env (NIFI_URL, NIFI_USER, NIFI_PASSWORD) или дефолты .env.
Тот же flow лежит экспортом в flows/nifi/kafka_to_rustfs.json — его можно
импортировать в UI руками, без скрипта.
"""
import os
import time
import sys

import requests
import urllib3

NIFI_URL = os.environ.get("NIFI_URL", "https://localhost:8443")
NIFI_USER = os.environ.get("NIFI_USER", "nifi")
NIFI_PASSWORD = os.environ.get("NIFI_PASSWORD", "nifinifinifi")
API = f"{NIFI_URL}/nifi-api"
FLOW_NAME = "kafka_to_rustfs"

# адреса изнутри docker-сети: NiFi ходит в kafka и rustfs по именам сервисов
KAFKA_BOOTSTRAP = "kafka:9092"
TOPIC = "sales_events"
# NiFi resolves these expressions inside its own container, including after restart.
S3_ENDPOINT = "${S3_ENDPOINT}"
BUCKET = "${WAREHOUSE_BUCKET}"

session = requests.Session()
# Самоподписанный сертификат только у встроенного сервиса учебного стенда.
if not NIFI_URL.startswith("https://"):
    raise ValueError("NiFi requires HTTPS")
if NIFI_URL in {"https://localhost:8443", "https://nifi:8443"} and not os.getenv("NIFI_CA_BUNDLE"):
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    session.verify = False
else:
    session.verify = os.getenv("NIFI_CA_BUNDLE") or True


def login() -> None:
    resp = session.post(f"{API}/access/token",
                        data={"username": NIFI_USER, "password": NIFI_PASSWORD},
                        timeout=30)
    resp.raise_for_status()
    session.headers["Authorization"] = f"Bearer {resp.text}"


def post(path: str, payload: dict) -> dict:
    resp = session.post(f"{API}{path}", json=payload, timeout=30)
    if resp.status_code >= 400:
        sys.exit(f"POST {path} → {resp.status_code}: {resp.text}")
    return resp.json()


def put(path: str, payload: dict) -> dict:
    resp = session.put(f"{API}{path}", json=payload, timeout=30)
    if resp.status_code >= 400:
        sys.exit(f"PUT {path} → {resp.status_code}: {resp.text}")
    return resp.json()


def new_processor(pg: str, ptype: str, name: str, x: int, y: int,
                  properties: dict, auto_terminate: list[str] | None = None) -> dict:
    proc = post(f"/process-groups/{pg}/processors", {
        "revision": {"version": 0},
        "component": {"type": ptype, "name": name, "position": {"x": x, "y": y}},
    })
    config = {"properties": properties}
    if auto_terminate:
        config["autoTerminatedRelationships"] = auto_terminate
    return put(f"/processors/{proc['id']}", {
        "revision": proc["revision"],
        "component": {"id": proc["id"], "config": config},
    })


def connect(pg: str, src: dict, dst: dict, relationship: str) -> None:
    post(f"/process-groups/{pg}/connections", {
        "revision": {"version": 0},
        "component": {
            "source": {"id": src["id"], "groupId": pg, "type": "PROCESSOR"},
            "destination": {"id": dst["id"], "groupId": pg, "type": "PROCESSOR"},
            "selectedRelationships": [relationship],
            "bends": [{"x": 460, "y": 510}, {"x": 460, "y": 590}] if src == dst else [],
        },
    })


def get(path: str) -> dict:
    response = session.get(f"{API}{path}", timeout=30)
    response.raise_for_status()
    return response.json()


def routes_match(flow):
    names = {p["id"]: p["component"]["name"] for p in flow["processors"]}
    if len(names) != 3 or len(flow["connections"]) != 3:
        return False
    actual = set()
    for link in flow["connections"]:
        c = link["component"]
        actual.add((names.get(c["source"]["id"]), names.get(c["destination"]["id"]),
                    tuple(sorted(c["selectedRelationships"]))))
    return actual == {
        ("ConsumeKafka sales_events", "MergeContent 100", ("success",)),
        ("MergeContent 100", "PutS3Object nifi-landing", ("merged",)),
        ("PutS3Object nifi-landing", "PutS3Object nifi-landing", ("failure",)),
    }


def verify_flow(pg: str) -> None:
    deadline = time.monotonic() + 45
    while True:
        flow = get(f"/flow/process-groups/{pg}")["processGroupFlow"]["flow"]
        processors = {p["component"]["name"]: p["component"] for p in flow["processors"]}
        services = {s["component"]["name"]: s["component"]
                    for s in get(f"/flow/process-groups/{pg}/controller-services")["controllerServices"]}
        dest = processors.get("PutS3Object nifi-landing", {}).get("config", {}).get("properties", {})
        aws = services.get("rustfs-creds", {})
        if (set(processors) != {"ConsumeKafka sales_events", "MergeContent 100", "PutS3Object nifi-landing"}
                or not routes_match(flow) or "kafka-datastack" not in services
                or aws.get("properties", {}).get("Use Default Credentials") != "true"
                or dest.get("AWS Credentials Provider Service") != aws.get("id")
                or dest.get("Bucket") != BUCKET or dest.get("Endpoint Override URL") != S3_ENDPOINT):
            raise RuntimeError("Incomplete or outdated NiFi group. Inspect the group and queues in the UI before recovery.")
        if (all(p["state"] == "RUNNING" and p.get("validationStatus") == "VALID" for p in processors.values())
                and all(s["state"] == "ENABLED" for s in services.values())):
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("NiFi group is not ready. Check processors and controller services.")
        time.sleep(2)


def main() -> None:
    login()
    root = get("/flow/process-groups/root")["processGroupFlow"]["id"]

    existing = get(f"/process-groups/{root}/process-groups")["processGroups"]
    for p in existing:
        if p["component"]["name"] == FLOW_NAME:
            verify_flow(p["id"])
            print(f"Группа {FLOW_NAME} уже запущена и проверена")
            return

    pg = post(f"/process-groups/{root}/process-groups", {
        "revision": {"version": 0},
        "component": {"name": FLOW_NAME, "position": {"x": 100, "y": 100}},
    })["id"]
    print(f"process group: {pg}")

    # --- controller services -------------------------------------------------
    kafka_cs = post(f"/process-groups/{pg}/controller-services", {
        "revision": {"version": 0},
        "component": {"type": "org.apache.nifi.kafka.service.Kafka3ConnectionService",
                      "name": "kafka-datastack"},
    })
    put(f"/controller-services/{kafka_cs['id']}", {
        "revision": kafka_cs["revision"],
        "component": {"id": kafka_cs["id"],
                      "properties": {"bootstrap.servers": KAFKA_BOOTSTRAP}},
    })

    aws_cs = post(f"/process-groups/{pg}/controller-services", {
        "revision": {"version": 0},
        "component": {"type": "org.apache.nifi.processors.aws.credentials.provider.service."
                              "AWSCredentialsProviderControllerService",
                      "name": "rustfs-creds"},
    })
    put(f"/controller-services/{aws_cs['id']}", {
        "revision": aws_cs["revision"],
        "component": {"id": aws_cs["id"],
                      "properties": {"Use Default Credentials": "true"}},
    })

    for cs_id in (kafka_cs["id"], aws_cs["id"]):
        cs = session.get(f"{API}/controller-services/{cs_id}", timeout=30).json()
        put(f"/controller-services/{cs_id}/run-status",
            {"revision": cs["revision"], "state": "ENABLED"})
    print("controller services включены")

    # --- processors ----------------------------------------------------------
    consume = new_processor(
        pg, "org.apache.nifi.kafka.processors.ConsumeKafka", "ConsumeKafka sales_events",
        0, 0,
        {
            "Kafka Connection Service": kafka_cs["id"],
            "Group ID": "nifi",
            "Topics": TOPIC,
            "auto.offset.reset": "earliest",
        },
    )

    merge = new_processor(
        pg, "org.apache.nifi.processors.standard.MergeContent", "MergeContent 100",
        0, 250,
        {
            "Minimum Number of Entries": "100",
            "Maximum Number of Entries": "1000",
            "Max Bin Age": "30 sec",
            "Delimiter Strategy": "Text",
            "Demarcator": "\n",
        },
        auto_terminate=["original", "failure"],
    )

    puts3 = new_processor(
        pg, "org.apache.nifi.processors.aws.s3.PutS3Object", "PutS3Object nifi-landing",
        0, 500,
        {
            "Bucket": BUCKET,
            "Object Key": "nifi-landing/${filename}",
            "Region": "us-east-1",
            "AWS Credentials Provider Service": aws_cs["id"],
            "Endpoint Override URL": S3_ENDPOINT,
            "Use Path Style Access": "true",
        },
        auto_terminate=["success"],
    )

    connect(pg, consume, merge, "success")
    connect(pg, merge, puts3, "merged")
    connect(pg, puts3, puts3, "failure")
    print("процессоры и связи созданы")

    put(f"/flow/process-groups/{pg}", {"id": pg, "state": "RUNNING"})
    verify_flow(pg)
    print(f"Группа {FLOW_NAME} запущена. Проверьте объекты в nifi-landing/")


if __name__ == "__main__":
    main()
