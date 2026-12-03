"""Демо-DAG для YARN: put в HDFS -> Spark на YARN -> проверка результата."""

from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

HDFS_WEB = "http://namenode:9870/webhdfs/v1"
HDFS_USER = "root"

with DAG(
    dag_id="spark_hdfs_demo_yarn",
    description="WordCount в Spark на YARN по данным из HDFS",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["spark", "hdfs", "yarn", "demo"],
) as dag:
    put_input = BashOperator(
        task_id="put_input_to_hdfs",
        bash_command=f"""
set -euo pipefail
curl -fsS -X PUT "{HDFS_WEB}/data?op=MKDIRS&permission=777&user.name={HDFS_USER}" >/dev/null
curl -fsS -X PUT "{HDFS_WEB}/data?op=SETPERMISSION&permission=777&user.name={HDFS_USER}" >/dev/null
curl -fsS -X PUT "{HDFS_WEB}/tmp?op=MKDIRS&permission=777&user.name={HDFS_USER}" >/dev/null
curl -fsS -X PUT "{HDFS_WEB}/tmp/spark-staging?op=MKDIRS&permission=777&user.name={HDFS_USER}" >/dev/null
curl -fsS -X PUT "{HDFS_WEB}/tmp/spark-staging?op=SETPERMISSION&permission=777&user.name={HDFS_USER}" >/dev/null
# Чистим прошлый результат, чтобы DAG можно было перезапускать.
curl -sS -X PUT "{HDFS_WEB}/data/out?op=DELETE&recursive=true&user.name={HDFS_USER}" >/dev/null || true
curl -fsSL -X PUT "{HDFS_WEB}/data/input.txt?op=CREATE&overwrite=true&user.name={HDFS_USER}" \
  -H "Content-Type: application/octet-stream" \
  --data-binary @/opt/jobs/input.txt >/dev/null
curl -fsS "{HDFS_WEB}/data/input.txt?op=GETFILESTATUS&user.name={HDFS_USER}"
""",
    )

    wordcount = SparkSubmitOperator(
        task_id="spark_wordcount_yarn",
        conn_id="spark_yarn",
        application="/opt/jobs/wordcount.py",
        name="hdfs-wordcount-yarn",
        conf={
            # Воркеры YARN должны достучаться до драйвера в контейнере Airflow.
            "spark.driver.host": "airflow-scheduler",
            "spark.driver.bindAddress": "0.0.0.0",
            "spark.yarn.stagingDir": "hdfs://namenode:9000/tmp/spark-staging",
            "spark.yarn.maxAppAttempts": "1",
            "spark.executor.memory": "1g",
            "spark.executor.cores": "1",
        },
        verbose=False,
    )

    check_result = BashOperator(
        task_id="check_result",
        bash_command=f"""
set -euo pipefail
status=$(curl -fsS "{HDFS_WEB}/data/out?op=LISTSTATUS&user.name={HDFS_USER}")
echo "$status"
echo "$status" | grep -q '_SUCCESS'
echo "$status" | grep -q 'part-'
""",
    )

    put_input >> wordcount >> check_result
