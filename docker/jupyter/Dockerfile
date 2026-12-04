ARG SPARK_BASE_IMAGE=hadoop-lab/spark:3.3.4-py3.9
FROM ${SPARK_BASE_IMAGE}

ARG JUPYTERLAB_VERSION=3.6.8
ARG NBCONVERT_VERSION=7.6.0
# fastjsonschema >= 2.22 использует синтаксис Python 3.10 (dict | bool)
# и не импортируется на 3.9, поэтому версия закреплена.
ARG FASTJSONSCHEMA_VERSION=2.19.1
ARG PIP_INDEX_URL=https://pypi.org/simple

USER root

# JupyterLab ставится поверх готового Spark-клиента: Java 11, Spark 3.3.4
# и pyspark 3.3.4 уже есть в базовом образе.
RUN set -eux; \
    ok=0; \
    for attempt in $(seq 1 10); do \
      echo "[pip] jupyter attempt ${attempt}"; \
      if pip install --no-cache-dir --index-url "${PIP_INDEX_URL}" \
           --retries 5 --timeout 60 \
           "jupyterlab==${JUPYTERLAB_VERSION}" \
           "nbconvert==${NBCONVERT_VERSION}" \
           "fastjsonschema==${FASTJSONSCHEMA_VERSION}"; then ok=1; break; fi; \
      sleep 15; \
    done; \
    [ "$ok" = "1" ]; \
    jupyter lab --version

# В Spark-образе нет hadoop-скриптов, но FsShell есть в jar-ах Spark.
# Даём привычный `hdfs dfs ...` для ноутбуков (HADOOP_CONF_DIR уже в окружении).
RUN printf '%s\n' \
    '#!/usr/bin/env bash' \
    'set -euo pipefail' \
    'if [ "${1:-}" = "dfs" ]; then shift; fi' \
    'exec "${JAVA_HOME:-/opt/java-home}/bin/java" -cp "${HADOOP_CONF_DIR:-/opt/hadoop-conf}:${SPARK_HOME:-/opt/spark}/jars/*" org.apache.hadoop.fs.FsShell "$@"' \
    > /usr/local/bin/hdfs \
 && chmod +x /usr/local/bin/hdfs \
 && bash -n /usr/local/bin/hdfs

WORKDIR /opt/notebooks
EXPOSE 8888 4040

CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", \
     "--allow-root", "--notebook-dir=/opt/notebooks"]
