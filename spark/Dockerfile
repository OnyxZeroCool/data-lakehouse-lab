ARG SPARK_ICEBERG_TAG=3.5.5_1.8.1
FROM --platform=$BUILDPLATFORM alpine:3.22 AS jars
WORKDIR /jars
ADD --checksum=sha256:a2644cbfba1baa145ff7e8c8ef582a6eed7a7ec4ca792f7f054122bdec756268 https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar ./
ADD --checksum=sha256:53f9ae03c681a30a50aa17524bd9790ab596b28481858e54efd989a826ed3a4a https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar ./
ADD --checksum=sha256:873fe7cf495126619997bec21c44de5d992544aea7e632fdc77adb1a0915bae5 https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ./
ADD --checksum=sha256:26e2ada52ed32d9310960749da074f3bfa9c20354c282303d1bd87b78856814c https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.5/spark-sql-kafka-0-10_2.12-3.5.5.jar ./
ADD --checksum=sha256:475f1ba3d06afef4ab0ddb9e27f0490c07c1f5870212c7f178e7dfbbc433ec1d https://repo.maven.apache.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.5/spark-token-provider-kafka-0-10_2.12-3.5.5.jar ./
ADD --checksum=sha256:9d0a9058c8ede79db6e54ae378ed16fe8d1bead2894635a4aa6aa0b7981668c6 https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar ./
ADD --checksum=sha256:ea0505ee7515e58b1ac0e686e4d1a5d9f7d808e251a61bc371aa0595b9963f83 https://repo.maven.apache.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar ./

FROM tabulario/spark-iceberg:${SPARK_ICEBERG_TAG}
COPY --from=jars --chmod=0644 /jars/ /opt/spark/jars/

# Prepare interactive clients and Spark's kernel before any notebook runs.
RUN pip install --disable-pip-version-check --no-cache-dir psycopg2-binary==2.9.13 \
    clickhouse-connect==1.14.0 impyla==0.24.0 boto3==1.43.117 \
    "pyiceberg[hive,pandas]==0.12.0" confluent-kafka==2.16.2 py4j==0.10.9.7 \
 && pip check
COPY lab_kernel.py /opt/spark/lab_kernel.py
COPY kernel.json /usr/local/share/jupyter/kernels/python3/kernel.json
ARG NOTEBOOK_UID=1000
ARG NOTEBOOK_GID=1000
RUN test "$NOTEBOOK_UID" -gt 0 && test "$NOTEBOOK_GID" -gt 0 \
 && (getent group "$NOTEBOOK_GID" >/dev/null || groupadd -g "$NOTEBOOK_GID" lab) \
 && useradd -M -d /home/iceberg -u "$NOTEBOOK_UID" -g "$NOTEBOOK_GID" -s /bin/bash lab \
 && mkdir -p /opt/spark/logs /opt/spark/work /home/iceberg/notebooks/notebooks \
 && chown "$NOTEBOOK_UID:$NOTEBOOK_GID" /opt/spark/conf /opt/spark/logs /opt/spark/work \
      /home/iceberg /home/iceberg/notebooks /home/iceberg/spark-events
COPY --chmod=0755 start.sh /usr/local/bin/start-lab
USER lab
ENV HOME=/home/iceberg
WORKDIR /opt/spark
ENTRYPOINT ["/usr/local/bin/start-lab"]
