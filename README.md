# Datastack

Локальный стенд для работы с Apache Iceberg. В первом примере Spark читает 100 000 продаж из Greenplum и записывает выручку по регионам и товарам в Iceberg. Затем можно открыть эту же таблицу в Impala и ClickHouse и сравнить суммы с источником.

Для первой загрузки достаточно базового набора сервисов. В него входят Greenplum, Spark 3.5.5 с Iceberg 1.8.1, Hive Metastore, RustFS 1.0.7 и JupyterLab. Остальные сервисы подключаются через профили Docker Compose.

[Запуск](#запуск) · [Профили](#профили) · [Подключения](#подключения) · [Ноутбуки](#ноутбуки) · [Kafka и NiFi](#kafka-и-nifi) · [Airflow](#airflow) · [Обновление](#обновление) · [Диагностика](#диагностика)

## Запуск

Понадобятся компьютер x86-64, Docker Engine 28+ с Linux-контейнерами, BuildKit и Docker Compose v2.24+ или v5. Рекомендуем выделить Docker от 8 ГБ памяти для базового запуска и от 16 ГБ для полного стенда. При первой сборке Docker скачает несколько гигабайт образов и зависимостей. Python, Java и Make на хосте для запуска не нужны.

> Стенд рассчитан на локальные эксперименты. Порты привязаны к `127.0.0.1`, в шаблоне указаны учебные пароли, Jupyter работает без токена. Не открывайте доступ из сети и не загружайте реальные данные.

Клонируйте репозиторий или распакуйте ZIP. Откройте терминал в папке с [docker-compose.yml](docker-compose.yml). Если у вас уже есть стенд с данными, сначала прочитайте [раздел об обновлении](#обновление).

### Подготовьте `.env`

**Windows, PowerShell.** Запустите Docker Desktop с WSL2 в режиме Linux containers. Оставьте `NOTEBOOK_UID` и `NOTEBOOK_GID` из шаблона.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
```

**Windows, терминал WSL2.** Включите интеграцию Docker Desktop с вашим дистрибутивом. Сохраните проект в файловой системе Linux, например в `~/labs`, и выполните команду для Linux в терминале WSL2.

**Linux и WSL2.** Запустите команду от имени владельца папки `notebooks/`. Команда подставит его UID и GID, чтобы после сохранения в Jupyter файлы можно было редактировать на хосте.

```sh
if [ ! -f .env ]; then
  sed -e "s/^NOTEBOOK_UID=.*/NOTEBOOK_UID=$(id -u)/" \
      -e "s/^NOTEBOOK_GID=.*/NOTEBOOK_GID=$(id -g)/" .env.example > .env
fi
```

Обе команды сохраняют существующий `.env`. Если файл уже есть, сверьте его с [.env.example](.env.example).

### Запустите базовые сервисы

Дальше команды одинаковы для PowerShell, WSL2 и Linux.

```sh
docker compose config -q
docker compose up -d --build
docker compose ps -a
```

Дождитесь статуса `healthy` у `greenplum`, `rustfs` и `hive-metastore`. Контейнер `spark-iceberg` должен работать, а `s3-init` завершиться с кодом 0. Он создаёт бакет и готовит конфигурацию для клиентов S3.

### Загрузите продажи

На чистом стенде создайте базу `gpadmin` и таблицу `sales`. **Повторный запуск этой команды удалит таблицу и сгенерирует продажи заново.**

```sh
docker compose exec -T -u gpadmin greenplum bash /init/bootstrap.sh
```

В конце появится распределение строк по четырём сегментам Greenplum. Запустите [задание Spark](jobs/gp_to_iceberg.py), чтобы собрать агрегат. Чтобы пересчитать агрегат на тех же данных, повторяйте только эту команду.

```sh
docker compose exec -T spark-iceberg spark-submit /home/iceberg/jobs/gp_to_iceberg.py
```

В выводе Spark появится `прочитано строк из Greenplum.sales: 100000`, а затем четыре строки с колонками `region`, `product` и `total_amount`. В [генераторе продаж](init/greenplum/init.sql) каждому из четырёх регионов соответствует ровно один товар. Поэтому число строк в агрегате всегда одно и то же, а суммы при каждой генерации разные.

Теперь можно открыть [JupyterLab](http://localhost:8888) и начать с [00_quickstart](notebooks/00_quickstart.ipynb) или [сверить выручку в трёх движках](#сверка-выручки).

### Остановка

```sh
docker compose --profile full down
```

Команда остановит и базовые, и дополнительные сервисы. Именованные тома сохранятся. Флаг `-v` удаляет их вместе с данными.

## Профили

Профили можно включать и после запуска базовых сервисов. Например, для сверки выручки понадобятся Impala и ClickHouse.

```sh
docker compose --profile impala --profile clickhouse up -d --build
```

| Задача | Команда |
| --- | --- |
| Запустить скрипты из `scripts/` | `docker compose --profile python up -d --build` |
| Отправить события в Kafka из Python | `docker compose --profile kafka --profile python up -d --build` |
| Сохранить события Kafka в RustFS через NiFi | `docker compose --profile nifi --profile kafka --profile python up -d --build` |
| Открыть Greenplum и ClickHouse в Superset | `docker compose --profile superset --profile clickhouse up -d --build` |
| Запустить сверку в Airflow | `docker compose --profile airflow --profile impala --profile clickhouse up -d --build` |
| Поднять весь стенд | `docker compose --profile full up -d --build` |

В профиле `full` 20 сервисов. Когда стенд готов, 17 контейнеров работают, а `s3-init`, `airflow-init` и `superset-init` завершаются с кодом 0.

Если установлен GNU Make, список сокращённых команд доступен через `make help`, а адреса с учётом ваших портов покажет `make urls`.

## Подключения

Адреса ниже соответствуют [.env.example](.env.example). Для входа используйте значения из своего `.env`.

| Сервис | Адрес на хосте | Настройки |
| --- | --- | --- |
| JupyterLab | [localhost:8888](http://localhost:8888) | Без токена |
| RustFS | [Консоль](http://localhost:9001) · [S3 API](http://localhost:9000) | `S3_ACCESS_KEY` и `S3_SECRET_KEY` |
| Spark | [Master](http://localhost:8080) · [Приложение](http://localhost:4040) · [История](http://localhost:18080) | Порт 4040 доступен во время работы приложения |
| Greenplum | `localhost:5432` | Драйвер Greenplum или PostgreSQL, база `gpadmin`, `GP_USER` и `GP_PASSWORD` |
| Hive Metastore | `thrift://localhost:9083` | Каталог Iceberg |
| Impala | [Веб-интерфейс](http://localhost:25000) · `localhost:21050` для SQL | Драйвер Impala, режим `NOSASL` |
| ClickHouse | [SQL-консоль](http://localhost:8123/play) · `localhost:9100` для native-клиента | `CLICKHOUSE_USER` и `CLICKHOUSE_PASSWORD` |
| Kafka | [Kafka UI](http://localhost:8082) · `localhost:29092` для клиентов | Из контейнеров подключайтесь к `kafka:9092` |
| NiFi | [localhost:8443/nifi](https://localhost:8443/nifi) | `NIFI_USER` и `NIFI_PASSWORD`, самоподписанный сертификат |
| Airflow | [localhost:8081](http://localhost:8081) | `AIRFLOW_ADMIN_USER` и `AIRFLOW_ADMIN_PASSWORD` |
| Superset | [localhost:8089](http://localhost:8089) | `SUPERSET_ADMIN_USER` и `SUPERSET_ADMIN_PASSWORD` |

В Superset 6.1.0 подключения к Greenplum и ClickHouse создаются при первом запуске. Откройте SQL Lab и выберите нужную базу.

Для проверки клиентов Python включите профиль `python` и выполните `docker compose exec python python scripts/query_all.py`. [Скрипт](scripts/query_all.py) проверяет Greenplum, ClickHouse, Impala и каталог Iceberg. Если какой-то запрос не прошёл, в выводе будет строка `пропущено` с причиной.

### Сверка выручки

Spark хранит файлы таблицы в RustFS и регистрирует её в Hive Metastore. Impala находит таблицу через этот каталог. ClickHouse читает метаданные Iceberg напрямую из RustFS. Сравните результаты трёх запросов после [загрузки продаж](#загрузите-продажи).

**Greenplum** – сумма всех продаж в исходной таблице.

```sql
SELECT sum(amount) FROM sales;
```

**Impala** – сумма четырёх строк агрегата, который записал Spark.

```sql
SELECT sum(total_amount) FROM analytics.sales_by_region_product;
```

**ClickHouse** – тот же агрегат через коллекцию `lake`, которую настраивает `s3-init`.

```sql
SELECT sum(total_amount)
FROM icebergS3(lake, filename='analytics.db/sales_by_region_product');
```

Все три суммы должны совпасть. Для сверки важен текущий снимок Iceberg. Если просто прочитать все Parquet-файлы из `data/`, в выборку могут попасть и старые версии строк.

<details>
<summary>Как открыть SQL-клиенты из терминала</summary>

Запускайте команды по одной. В каждой откроется интерактивная сессия.

```sh
docker compose exec -u gpadmin greenplum bash -lc 'source /usr/local/gpdb/greenplum_path.sh && psql -U gpadmin -d gpadmin'
docker run --rm -it --network datastack-rustfs apache/impala:4.4.1-impala_quickstart_client impala-shell -i impalad
docker compose exec clickhouse clickhouse-client
```

В команде для Impala укажите имя сети своего проекта после `--network`. По умолчанию оно совпадает с `COMPOSE_PROJECT_NAME`. Если запускали Compose с `-p`, используйте имя из этого параметра.

</details>

## Ноутбуки

Файлы из [notebooks/](notebooks/) открываются в [JupyterLab](http://localhost:8888). Клиенты Python и коннектор Kafka уже есть в образе Spark. В последнем столбце указаны профили, которые нужно добавить к базовому стенду.

| Ноутбук | Что попробовать | Профили |
| --- | --- | --- |
| [00_quickstart](notebooks/00_quickstart.ipynb) | Изменить схему таблицы, выполнить `MERGE` и прочитать старый снимок | Базовый стенд |
| [01_greenplum](notebooks/01_greenplum.ipynb) | Сравнить распределение по ключу и репликацию, найти `Motion` в плане запроса | Базовый стенд |
| [02_clickhouse](notebooks/02_clickhouse.ipynb) | Прочитать Greenplum, затем сравнить `s3()` и `icebergS3()` | `clickhouse` |
| [03_impala](notebooks/03_impala.ipynb) | Вставить и удалить строки, посмотреть историю снимков | `impala` |
| [04_pyiceberg](notebooks/04_pyiceberg.ipynb) | Прочитать и изменить таблицу из Python без запуска Spark | Базовый стенд |
| [05_iceberg_maintenance](notebooks/05_iceberg_maintenance.ipynb) | Объединить мелкие файлы и очистить историю снимков | Базовый стенд |
| [06_rustfs_s3](notebooks/06_rustfs_s3.ipynb) | Изучить `metadata.json` и создать временную ссылку на объект | Базовый стенд |
| [07_kafka](notebooks/07_kafka.ipynb) | Прочитать события из одного топика через Spark и ClickHouse | `kafka` и `clickhouse` |
| [10_end_to_end](notebooks/10_end_to_end.ipynb) | Сверить выручку в Greenplum, Spark, Impala и ClickHouse | `impala` и `clickhouse` |

Для ноутбуков 01–04, 06 и 10 сначала [загрузите продажи](#загрузите-продажи). Ноутбуки 03 и 04 меняют таблицу с агрегатами. Перед очередной сверкой пересоберите её заданием `gp_to_iceberg.py`. Заново генерировать продажи в Greenplum для этого не нужно.

## Kafka и NiFi

В обоих примерах используется топик `sales_events`. Spark и NiFi читают его независимо.

### Запись в Iceberg

Запустите профили `kafka` и `python`. Дождитесь готовности брокера и отправьте 1000 событий.

```sh
docker compose exec python python scripts/kafka_produce_sales.py 1000
docker compose exec spark-iceberg spark-submit /home/iceberg/jobs/kafka_to_iceberg.py
```

[Задание Spark](jobs/kafka_to_iceberg.py) записывает доступные события в `hive.analytics.sales_events` и завершается. Позиция чтения хранится в RustFS в `_checkpoints/sales_events`. Повторный запуск продолжит с этой позиции. Это задание, ноутбук 07 и DAG `kafka_pipeline` используют один checkpoint. Запускайте их по очереди.

### Сохранение исходных JSON в RustFS

Добавьте профиль `nifi` к `kafka` и `python`. Когда откроется [интерфейс NiFi](https://localhost:8443/nifi), создайте группу процессоров и отправьте ещё 300 событий.

```sh
docker compose exec python python scripts/nifi_provision_flow.py
docker compose exec python python scripts/kafka_produce_sales.py 300
```

В [консоли RustFS](http://localhost:9001) откройте каталог `nifi-landing/` в своём бакете (по умолчанию `warehouse`). NiFi объединяет сообщения в файлы, поэтому число объектов может быть меньше числа событий.

Повторный запуск [скрипта настройки](scripts/nifi_provision_flow.py) проверяет группу `kafka_to_rustfs`, связи процессоров и настройки S3. При сбое записи `PutS3Object` возвращает данные в очередь. Если группа остановлена, проверьте очереди и службы в NiFi до перезапуска. Для ручного восстановления есть [экспорт группы](flows/nifi/kafka_to_rustfs.json).

## Airflow

Включите профиль `airflow` и подготовьте Greenplum по [инструкции выше](#загрузите-продажи). В [Airflow 3.4.1](http://localhost:8081) откройте нужный DAG, снимите его с паузы и нажмите **Trigger**. Если запущен профиль `full`, начните со `stack_healthcheck`.

| DAG | Что делает | Дополнительно к `airflow` |
| --- | --- | --- |
| [stack_healthcheck](dags/stack_healthcheck.py) | Проверяет RustFS, Greenplum, Hive Metastore, ClickHouse и Impala отдельными задачами | `clickhouse` и `impala` |
| [gp_to_iceberg_etl](dags/gp_to_iceberg_etl.py) | Заполняет пустую таблицу продаж и запускает агрегацию Spark | – |
| [e2e_pipeline_test](dags/e2e_pipeline_test.py) | Сравнивает суммы в Greenplum, Impala и ClickHouse. ClickHouse читает и источник, и Iceberg | `clickhouse` и `impala` |
| [kafka_pipeline](dags/kafka_pipeline.py) | Отправляет 500 событий и проверяет, что каждая подтверждённая пара `(partition, offset)` встретилась в Iceberg ровно один раз | `kafka` и `impala` |
| [sales_medallion](dags/sales_medallion.py) | Собирает помесячные витрины, проверяет их и публикует в ClickHouse | `clickhouse` |
| [airflow_patterns](dags/airflow_patterns.py) | Показывает работу сенсора, XCom, ветвления и повторных попыток на данных продаж | Готовый агрегат в RustFS |

В `airflow_patterns` одна задача специально падает при первой попытке. Через 10 секунд Airflow повторяет её. Учитывайте также, что этот DAG запускается ежедневно, пока он снят с паузы.

### Как обновляются витрины

DAG `sales_medallion` работает и без Kafka. Если `analytics.sales_events` ещё нет, в обработку попадут только продажи из Greenplum.

1. В `landing` попадают исходные строки из Greenplum и события, уже загруженные в Iceberg.
2. В `core.sales` остаётся последняя запись для каждой пары `(_source, id)`. При одинаковом времени события Kafka сначала сравниваются номера партиций, затем смещения. Приоритет у большего значения. Строки без `id` сохраняются как невалидные.
3. В `mart` рассчитываются месячные продажи по валидным строкам. Качество данных считается отдельно по исходным строкам, до удаления дублей. Пустой `id` учитывается в `null_id_cnt`. В `dup_id_cnt` попадают только повторы заполненных идентификаторов внутри источника и месяца.
4. ClickHouse загружает новую версию, сверяет строки с Iceberg и проверяет суммы. Один `EXCHANGE TABLES` переключает сразу три представления в `analytics_mart` – `sales_by_region_product_monthly`, `sales_monthly` и `sales_quality`. Если загрузка или проверка прервётся, читателям останется доступна прежняя версия.

Чтобы увидеть дубли, дважды запустите `kafka_pipeline`, затем `sales_medallion`. Генератор в каждой партии снова нумерует события с единицы. Проверьте `dup_id_cnt` в `analytics_mart.sales_quality` за тот же месяц.

**Откат публикации.** Поставьте `sales_medallion` на паузу и дождитесь завершения текущего запуска. Если уже было хотя бы две успешные публикации, эта команда вернёт предыдущую версию.

```sh
docker compose exec -T clickhouse clickhouse-client --multiquery --queries-file /ddl/clickhouse_rollback.sql
```

Повторный вызов вернёт последнюю версию. Старые версии и незавершённые загрузки занимают место до явной очистки. [clickhouse_down.sql](ddl/clickhouse_down.sql) удаляет весь слой публикации вместе с историей.

## Обновление

По умолчанию Compose создаёт проект `datastack-rustfs` с отдельными томами. Если у вас есть прежняя установка, остановите запись, сохраните копии настроек, томов и метаданных и освободите занятые порты. Для учебных данных проще запустить новый стенд и [загрузить продажи](#загрузите-продажи) заново.

Если данные нужно сохранить, перенесите объекты через S3 API, сохранив имя бакета и пути. Сверьте количество объектов, размеры и контрольные суммы. Не подключайте к RustFS каталог данных другого S3-сервера. Для Iceberg понадобится согласованная копия каталога Hive Metastore. Для Kafka проверьте соответствие checkpoint, топика и смещений. Миграции Airflow и Superset сначала проверьте на копиях баз.

Старые тома оставьте до конца проверки. Для возврата остановите новый проект и запустите прежний с исходными настройками и томами.

### Настройки RustFS

Имя бакета задаёт `WAREHOUSE_BUCKET`. Допускаются от 3 до 63 строчных латинских букв, цифр и дефисов. Первый и последний символы должны быть буквой или цифрой. Изменение переменной не переносит объекты и записи каталога.

Адрес внутри сети Docker – `http://rustfs:9000`. Для смены портов на хосте задайте `S3_API_PORT` и `S3_CONSOLE_PORT`. [Инициализатор](init/s3/setup.py) создаёт конфигурацию Hive Metastore, Impala и ClickHouse из параметров `.env`.

Чтобы сменить ключи, остановите запись и выполните `docker compose --profile full down` без `-v`. Обновите `S3_ACCESS_KEY` и `S3_SECRET_KEY` в `.env`, затем запустите прежний набор профилей под тем же именем проекта. Проверьте код завершения `s3-init` и прочитайте существующую таблицу. Если используете NiFi, повторите проверку группы и отправьте тестовую партию.

## Диагностика

```sh
docker compose --profile full ps -a
docker compose logs --tail 80 hive-metastore
```

Во второй команде подставьте имя нужного сервиса из первой.

- **Jupyter не сохраняет файл.** В Linux и WSL2 сравните `NOTEBOOK_UID` и `NOTEBOOK_GID` с выводом `id -u` и `id -g` для владельца папки `notebooks/`. После правки `.env` выполните `docker compose up -d --build spark-iceberg`.
- **Impala не видит новую таблицу.** Дайте `catalogd` несколько секунд на чтение событий Hive Metastore. Если таблица по-прежнему не видна, выполните `INVALIDATE METADATA` в Impala. Настройки событий находятся в [hive-site.xml](conf/hms-cdp/hive-site.xml).
- **Задача Spark ждёт в Airflow.** В пуле `spark_pool` один слот. Проверьте очередь командой `docker compose exec airflow-scheduler airflow pools list`. При первом запуске [spark-submit](dags/lib/spark_task.py) также скачивает JAR из Maven.
- **Контейнер завершился с кодом 137.** Проверьте лимит памяти Docker и события OOM. Такой код возможен и при принудительной остановке. Закройте лишние ядра Jupyter и запустите только нужные профили.
- **Скрипт не запускается после распаковки в Windows.** Проверьте, что файлы `*.sh` сохранены с окончаниями строк LF. Для запуска стенда из PowerShell устанавливать Bash не нужно.
