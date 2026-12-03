"""Spark-джоба для инцидента airflow_skew_incident.

Намеренно без salting: groupBy по user_id, где user_id=1 даёт 60% events.
В историческом запуске это заняло почти два часа.
"""

from __future__ import annotations

from pyspark.sql import functions as F
from pyspark.sql import SparkSession

OUT = "hdfs://namenode:9000/data/incidents/airflow_skew_counts"


def main() -> None:
    spark = SparkSession.builder.appName("airflow-skew-incident").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    events = spark.read.parquet("hdfs://namenode:9000/data/tasks/events")
    counts = events.groupBy("user_id").count().orderBy(F.desc("count"))
    counts.write.mode("overwrite").parquet(OUT)
    print(f"counts written to {OUT}")


if __name__ == "__main__":
    main()
