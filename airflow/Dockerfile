FROM eclipse-temurin:17-jre-jammy AS jre
FROM apache/airflow:3.4.1-python3.12
USER root
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
# spark-submit uses ps. Keep the base distribution's Java-independent packages.
RUN apt-get -o Dir::Etc::sourcelist=/etc/apt/sources.list.d/debian.sources -o Dir::Etc::sourceparts=- update \
 && apt-get -o Dir::Etc::sourcelist=/etc/apt/sources.list.d/debian.sources -o Dir::Etc::sourceparts=- install -y --no-install-recommends procps \
 && rm -rf /var/lib/apt/lists/*
USER airflow
# FAB, standard, boto3 and psycopg2 already ship with this Airflow image.
RUN pip install --no-cache-dir "apache-airflow==3.4.1" "pyspark==3.5.5" \
    "clickhouse-connect==1.14.0" "impyla==0.24.0" "confluent-kafka==2.16.2" \
 && pip check
