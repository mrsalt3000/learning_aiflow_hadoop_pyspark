
FROM python:3.9-slim-bullseye

ARG SPARK_VERSION=3.3.4
ARG SPARK_HADOOP_VERSION=3
ARG SPARK_MIRROR=https://archive.apache.org/dist/spark
# Официальная контрольная сумма spark-3.3.4-bin-hadoop3.tgz (archive.apache.org).
ARG SPARK_TGZ_SHA512=a3874e340a113e95898edfa145518648700f799ffe2d1ce5dde7743e88fdf5559d79d9bcb1698fdfa5296a63c1d0fc4c8e32a93529ed58cd5dcf0721502a1fc7

ENV DEBIAN_FRONTEND=noninteractive

# Debian bullseye EOL: deb.debian.org больше не отдаёт часть pool-файлов.
# Пробуем несколько зеркал с ретраями: в нестабильной сети apt должен дождаться окна.
RUN set -eux; \
    : > /etc/apt/apt.conf.d/99retries; \
    printf 'Acquire::Check-Valid-Until "false";\n' > /etc/apt/apt.conf.d/99archive; \
    for attempt in $(seq 1 15); do \
      for M in http://mirrors.aliyun.com http://archive.debian.org http://mirror.yandex.ru https://repo.huaweicloud.com; do \
        echo "[apt] попытка ${attempt} через ${M}"; \
        rm -f /etc/apt/sources.list.d/*.list /etc/apt/sources.list.d/*.sources; \
        printf 'deb %s/debian bullseye main\ndeb %s/debian bullseye-updates main\ndeb %s/debian-security bullseye-security main\n' "$M" "$M" "$M" > /etc/apt/sources.list; \
        if apt-get -o Acquire::http::Timeout=20 -o Acquire::https::Timeout=20 -o Acquire::Retries=2 update \
           && apt-get -o Acquire::http::Timeout=20 -o Acquire::https::Timeout=20 -o Acquire::Retries=2 install -y --no-install-recommends \
                openjdk-11-jre-headless procps curl ca-certificates tini bash; then \
          rm -rf /var/lib/apt/lists/*; exit 0; \
        fi; \
        rm -rf /var/lib/apt/lists/*; \
      done; \
      sleep 10; \
    done; \
    echo "apt: не удалось установить пакеты ни с одного зеркала" >&2; exit 1

# JAVA_HOME определяем от реального бинарника java, чтобы работало и на amd64, и на arm64.
RUN set -eux; \
    JAVA_REAL="$(readlink -f "$(command -v java)")"; \
    ln -s "$(dirname "$(dirname "${JAVA_REAL}")")" /opt/java-home; \
    /opt/java-home/bin/java -version

ENV JAVA_HOME=/opt/java-home

RUN set -eux; \
    PKG="spark-${SPARK_VERSION}-bin-hadoop${SPARK_HADOOP_VERSION}.tgz"; \
    BASE="${SPARK_MIRROR}/spark-${SPARK_VERSION}"; \
    curl -fL --retry 10 --retry-all-errors --retry-delay 5 \
         --continue-at - --speed-limit 1024 --speed-time 60 --connect-timeout 20 \
         -o /tmp/spark.tgz "${BASE}/${PKG}"; \
    echo "${SPARK_TGZ_SHA512}  /tmp/spark.tgz" | sha512sum -c -; \
    mkdir -p /opt/spark; \
    tar -xzf /tmp/spark.tgz -C /opt/spark --strip-components=1; \
    rm -f /tmp/spark.tgz; \
    /opt/spark/bin/spark-submit --version

ENV SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:/opt/spark/sbin:${PATH} \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    HADOOP_CONF_DIR=/opt/hadoop-conf

RUN pip install --no-cache-dir \
        "pyspark==3.3.4" \
        "numpy<2" \
        "pandas==1.5.3"

WORKDIR /opt/spark
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["bash"]
