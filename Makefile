# datastack — ярлыки. `make` или `make help` — список команд.
.DEFAULT_GOAL := help
COMPOSE := docker compose

include .env
export

.PHONY: help fetch-jars up up-full up-clickhouse up-impala up-airflow up-python up-kafka up-nifi up-superset down down-v ps logs \
        gp-init psql-gp spark-sql spark-demo clickhouse-cli impala-shell py py-sh py-run urls validate \
        ddl-ch-up ddl-ch-down

help: ## Показать список команд
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(firstword $(MAKEFILE_LIST)) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

fetch-jars: ## Собрать образ Spark с JDBC и S3A
	$(COMPOSE) build spark-iceberg

up: ## Поднять ЯДРО (RustFS, HMS, Spark, Greenplum)
	$(COMPOSE) up -d --build

up-full: ## Поднять ВЕСЬ стек (+ ClickHouse, Impala, Airflow)
	$(COMPOSE) --profile full up -d --build

up-clickhouse: ## Ядро + ClickHouse
	$(COMPOSE) --profile clickhouse up -d --build

up-impala: ## Ядро + Impala
	$(COMPOSE) --profile impala up -d --build

up-airflow: ## Ядро + Airflow
	$(COMPOSE) --profile airflow up -d --build

up-python: ## Ядро + python-контейнер (со всеми клиентами)
	$(COMPOSE) --profile python up -d --build

up-kafka: ## Ядро + Kafka + kafka-ui + Python
	$(COMPOSE) --profile kafka --profile python up -d --build

up-nifi: ## Ядро + Kafka + Python + NiFi (тяжёлый, стартует несколько минут)
	$(COMPOSE) --profile nifi --profile kafka --profile python up -d --build

up-superset: ## Ядро + Superset (BI)
	$(COMPOSE) --profile superset up -d --build

down: ## Остановить всё (контейнеры)
	$(COMPOSE) --profile full down

down-v: ## Остановить всё + удалить volumes (полный сброс данных)
	$(COMPOSE) --profile full down -v

ps: ## Статус сервисов
	$(COMPOSE) --profile full ps

logs: ## Логи (S=имя_сервиса для одного, иначе все). Пример: make logs S=hive-metastore
	$(COMPOSE) logs -f $(S)

gp-init: ## Завести базу gpadmin и демо-таблицу sales в Greenplum
	$(COMPOSE) exec -T -u gpadmin greenplum bash /init/bootstrap.sh

psql-gp: ## psql в Greenplum
	$(COMPOSE) exec -u gpadmin greenplum bash -lc 'source /usr/local/gpdb/greenplum_path.sh; psql -U $(GP_USER) -d $(GP_DB)'

spark-sql: ## Spark SQL shell (Iceberg-каталог hive)
	$(COMPOSE) exec spark-iceberg spark-sql

spark-demo: ## Запустить ETL Greenplum→Iceberg внутри контейнера spark-iceberg
	$(COMPOSE) exec spark-iceberg spark-submit /home/iceberg/jobs/gp_to_iceberg.py

clickhouse-cli: ## ClickHouse client
	$(COMPOSE) exec clickhouse clickhouse-client --user $(CLICKHOUSE_USER)

ddl-ch-up: ## Создать publish-слой analytics_mart в ClickHouse (идемпотентно)
	$(COMPOSE) exec -T clickhouse clickhouse-client --user $(CLICKHOUSE_USER) --multiquery --queries-file /ddl/clickhouse_up.sql
	@echo "OK: analytics_mart создан"

ddl-ch-down: ## Удалить publish-слой analytics_mart из ClickHouse
	$(COMPOSE) exec -T clickhouse clickhouse-client --user $(CLICKHOUSE_USER) --multiquery --queries-file /ddl/clickhouse_down.sql
	@echo "OK: analytics_mart удалён"

impala-shell: ## Impala shell (отдельный client-образ: в impalad самого шелла нет)
	docker run --rm -it --network $(COMPOSE_PROJECT_NAME) apache/impala:$${IMPALA_TAG:-4.4.1}-impala_quickstart_client impala-shell -i impalad

py: ## Python REPL в контейнере (все клиенты движков предустановлены)
	$(COMPOSE) exec python python

py-sh: ## Shell в python-контейнере
	$(COMPOSE) exec python bash

py-run: ## Пример: один Python ходит во все движки (scripts/query_all.py)
	$(COMPOSE) exec python python scripts/query_all.py

validate: ## Проверить синтаксис compose
	$(COMPOSE) --profile full config -q && echo "compose OK"

urls: ## Показать адреса UI
	@echo "RustFS console : http://localhost:$(S3_CONSOLE_PORT)"
	@echo "Spark Master  : http://localhost:$(SPARK_MASTER_UI_PORT)"
	@echo "Spark App UI  : http://localhost:$(SPARK_APP_UI_PORT)   (во время job)"
	@echo "Spark History : http://localhost:$(SPARK_HISTORY_PORT)"
	@echo "Jupyter       : http://localhost:$(JUPYTER_PORT)"
	@echo "ClickHouse    : http://localhost:$(CLICKHOUSE_HTTP_PORT)/play"
	@echo "Impala web    : http://localhost:$(IMPALA_WEBUI_PORT)"
	@echo "Airflow       : http://localhost:$(AIRFLOW_WEB_PORT)"
	@echo "Kafka UI      : http://localhost:$(KAFKA_UI_PORT)"
	@echo "Kafka (host)  : localhost:$(KAFKA_HOST_PORT)  (изнутри сети: kafka:9092)"
	@echo "NiFi          : https://localhost:$(NIFI_PORT)/nifi"
	@echo "Superset      : http://localhost:$(SUPERSET_PORT)"
