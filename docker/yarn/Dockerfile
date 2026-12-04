# YARN-узел: Hadoop 3.3.6 (ResourceManager/NodeManager) + Python 3.9 и Java 11
# для PySpark-исполнителей. Базовый образ Hadoop содержит только python2.7,
# поэтому дистрибутив Hadoop копируется в Spark-образ (Debian, python3.9).
ARG HADOOP_IMAGE=apache/hadoop:3.3.6
FROM ${HADOOP_IMAGE} AS hadoop-dist

ARG SPARK_BASE_IMAGE=hadoop-lab/spark:3.3.4-py3.9
FROM ${SPARK_BASE_IMAGE}

ARG HADOOP_VERSION=3.3.6

COPY --from=hadoop-dist /opt/hadoop /opt/hadoop

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_YARN_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop-conf \
    YARN_CONF_DIR=/opt/hadoop-conf \
    HADOOP_LOG_DIR=/var/log/hadoop \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:${PATH}

RUN set -eux; \
    mkdir -p /var/log/hadoop /hadoop/yarn/local /hadoop/yarn/log; \
    yarn version

WORKDIR /opt/hadoop
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["bash"]
