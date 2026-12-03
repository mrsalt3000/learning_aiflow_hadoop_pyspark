# Java 11 и Spark 3.3.4 берутся из уже собранного образа стенда.
# Причина: репозитории Debian bullseye EOL в этой сети недоступны, а в Spark-образе
# лежит тот же spark-3.3.4-bin-hadoop3.tgz (sha512 проверен при его сборке)
# и openjdk-11-jre-headless. Сначала: docker compose build spark-master spark-worker
ARG JAVA_SOURCE_IMAGE=hadoop-lab/spark:3.3.4-py3.9
FROM ${JAVA_SOURCE_IMAGE} AS sparkdist

FROM apache/airflow:2.6.3-python3.9

ARG AIRFLOW_VERSION=2.6.3
ARG SPARK_PROVIDER_VERSION=4.1.1
ARG SPARK_VERSION=3.3.4
# Зеркало PyPI можно переопределить (в нестабильной сети pypi.org недоступен).
ARG PIP_INDEX_URL=https://pypi.org/simple

COPY --from=sparkdist /usr/lib/jvm/java-11-openjdk-amd64 /opt/java-11
# Debian-овский JDK ссылается из conf/ на /etc/java-11-openjdk (logging.properties,
# security и т.п.) — копируем и его, иначе JVM падает на java.util.logging.
COPY --from=sparkdist /etc/java-11-openjdk /etc/java-11-openjdk
COPY --from=sparkdist /opt/spark /opt/spark

ENV JAVA_HOME=/opt/java-11 \
    SPARK_HOME=/opt/spark \
    PATH=/opt/java-11/bin:/opt/spark/bin:/opt/spark/sbin:${PATH} \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    HADOOP_CONF_DIR=/opt/hadoop-conf \
    PYTHONDONTWRITEBYTECODE=1

RUN set -eux; \
    java -version; \
    out="$(spark-submit --version 2>&1 || true)"; \
    echo "${out}" | grep -q "version 3.3.4"

USER airflow

# Локальная копия https://raw.githubusercontent.com/apache/airflow/constraints-2.6.3/constraints-3.9.txt
# (скачана 2026-12-03, 677 строк): фиксирует провайдер 4.1.1 и pyspark==3.4.1.
COPY docker/airflow/constraints-3.9.txt /tmp/constraints-3.9.txt

# --no-deps: провайдеру нужны только apache-airflow и pyspark, оба уже есть/ставятся
# отдельным шагом. Так не скачивается pyspark 3.4.1 (317 МБ), который сразу заменяется.
RUN set -eux; \
    ok=0; \
    for attempt in $(seq 1 10); do \
      echo "[pip] provider attempt ${attempt}"; \
      if pip install --no-cache-dir --no-deps --index-url "${PIP_INDEX_URL}" \
           --retries 5 --timeout 60 --constraint /tmp/constraints-3.9.txt \
           "apache-airflow==${AIRFLOW_VERSION}" \
           "apache-airflow-providers-apache-spark==${SPARK_PROVIDER_VERSION}"; then ok=1; break; fi; \
      sleep 15; \
    done; \
    [ "$ok" = "1" ]

# Стенду нужен pyspark 3.3.4 (Spark 3.3.4). Этот шаг заменяет версию из constraints
# и подтягивает py4j 0.10.9.5.
RUN set -eux; \
    ok=0; \
    for attempt in $(seq 1 10); do \
      echo "[pip] pyspark attempt ${attempt}"; \
      if pip install --no-cache-dir --index-url "${PIP_INDEX_URL}" --retries 5 --timeout 60 \
           "pyspark==${SPARK_VERSION}"; then ok=1; break; fi; \
      sleep 15; \
    done; \
    [ "$ok" = "1" ]; \
    python -c "import pyspark; print('pyspark', pyspark.__version__)"; \
    pip check
