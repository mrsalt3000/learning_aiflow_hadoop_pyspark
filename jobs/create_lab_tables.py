"""Создаёт учебные таблицы для задачника в HDFS (Parquet).

Генерация идёт через spark.range и выражения, а не Python-списки: миллионы
строк не должны собираться в памяти драйвера.

Запуск (driver в Airflow, executors на spark-worker):
  spark-submit --master spark://spark-master:7077 \
    --conf spark.driver.host=airflow-scheduler \
    --conf spark.driver.bindAddress=0.0.0.0 \
    /opt/jobs/create_lab_tables.py
"""

from __future__ import annotations

import random

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

BASE = "hdfs://namenode:9000/data/tasks"
SEED = 42
N_USERS = 1_000_000
N_PRODUCTS = 60_000
N_ORDERS = 30_000_000
N_EVENTS = 60_000_000
PARTS = 64
DATES = ["2024-01-01", "2024-01-02", "2024-01-03"]
REGIONS = ["RU", "KZ", "BY", "AM", "GE"]
SEGMENTS = ["new", "regular", "vip"]
COUNTRIES = ["RU", "KZ", "BY", "AM", "GE", "UZ"]
CATEGORIES = ["books", "electronics", "food", "sport", "home"]
EVENT_TYPES = ["view", "cart", "purchase"]

YARN_APPS_SCHEMA = StructType([
    StructField("app_id", StringType(), False),
    StructField("name", StringType(), False),
    StructField("user", StringType(), False),
    StructField("queue", StringType(), False),
    StructField("state", StringType(), False),
    StructField("final_state", StringType(), False),
    StructField("started", StringType(), True),
    StructField("finished", StringType(), True),
    StructField("memory_mb", IntegerType(), False),
    StructField("vcores", IntegerType(), False),
    StructField("diagnostics", StringType(), True),
])

YARN_CONTAINERS_SCHEMA = StructType([
    StructField("container_id", StringType(), False),
    StructField("app_id", StringType(), False),
    StructField("node", StringType(), False),
    StructField("memory_mb", IntegerType(), False),
    StructField("vcores", IntegerType(), False),
    StructField("state", StringType(), False),
    StructField("exit_code", IntegerType(), False),
    StructField("diagnostics", StringType(), True),
])


def _pick(values: list[str], column: str) -> F.Column:
    return F.element_at(F.array(*[F.lit(v) for v in values]), column)


def build_users(spark: SparkSession) -> DataFrame:
    df = spark.range(1, N_USERS + 1, numPartitions=PARTS).withColumnRenamed("id", "user_id")
    df = (
        df.withColumn("r", F.rand(1))
          .withColumn(
              "segment",
              F.when(F.col("r") < 0.25, "new")
               .when(F.col("r") < 0.8, "regular")
               .otherwise("vip"),
          )
          .drop("r")
    )
    df = (
        df.withColumn("r", F.rand(2))
          .withColumn("country", _pick(COUNTRIES, (F.floor(F.col("r") * len(COUNTRIES)) + 1).cast("int")))
          .drop("r")
    )
    return df.select(
        F.col("user_id").cast("int"),
        "segment",
        "country",
        F.concat(
            F.lit("2023-"),
            F.lpad((F.floor(F.rand(3) * 12) + 1).cast("int").cast("string"), 2, "0"),
            F.lit("-"),
            F.lpad((F.floor(F.rand(4) * 28) + 1).cast("int").cast("string"), 2, "0"),
        ).alias("created_at"),
    )


def build_products(spark: SparkSession) -> DataFrame:
    df = spark.range(1, N_PRODUCTS + 1, numPartitions=PARTS).withColumnRenamed("id", "product_id")
    df = (
        df.withColumn("r", F.rand(5))
          .withColumn("category", _pick(CATEGORIES, (F.floor(F.col("r") * len(CATEGORIES)) + 1).cast("int")))
          .drop("r")
    )
    return df.select(
        F.col("product_id").cast("int"),
        "category",
        F.round(100 + (F.col("product_id") % 500) * 10 + F.rand(6) * 5_000, 2).alias("price"),
    )


def build_orders(spark: SparkSession) -> DataFrame:
    df = spark.range(1, N_ORDERS + 1, numPartitions=PARTS).withColumnRenamed("id", "order_id")
    df = df.select(
        F.col("order_id").cast("long"),
        (F.floor(F.rand(7) * N_USERS) + 1).cast("int").alias("user_id"),
        (F.floor(F.rand(8) * N_PRODUCTS) + 1).cast("int").alias("product_id"),
        (F.floor(F.rand(9) * 5) + 1).cast("int").alias("qty"),
        F.when(F.rand(10) < 0.25, 0.0)
         .when(F.rand(10) < 0.6, 0.05)
         .otherwise(0.15).alias("discount"),
        _pick(REGIONS, (F.floor(F.rand(11) * len(REGIONS)) + 1).cast("int")).alias("region"),
        _pick(DATES, (F.floor(F.rand(12) * len(DATES)) + 1).cast("int")).alias("dt"),
    )
    df = df.withColumn(
        "price",
        F.round(100 + (F.col("product_id") % 500) * 10 + F.rand(13) * 5_000, 2),
    )
    return df.withColumn(
        "ts",
        F.concat(
            F.col("dt"), F.lit("T"),
            F.lpad((F.floor(F.rand(14) * 24)).cast("int").cast("string"), 2, "0"),
            F.lit(":"),
            F.lpad((F.floor(F.rand(15) * 60)).cast("int").cast("string"), 2, "0"),
            F.lit(":00"),
        ),
    ).select(
        "order_id", "user_id", "product_id", "qty", "price", "discount", "ts", "region", "dt"
    )


def build_events(spark: SparkSession) -> DataFrame:
    df = spark.range(1, N_EVENTS + 1, numPartitions=PARTS).withColumnRenamed("id", "event_id")
    df = df.select(
        F.col("event_id").cast("long"),
        F.when(F.rand(16) < 0.6, F.lit(1))
         .otherwise((F.floor(F.rand(17) * N_USERS) + 1).cast("int")).alias("user_id"),
        _pick(EVENT_TYPES, (F.floor(F.rand(18) * len(EVENT_TYPES)) + 1).cast("int")).alias("event_type"),
        _pick(DATES, (F.floor(F.rand(19) * len(DATES)) + 1).cast("int")).alias("dt"),
    )
    return df.withColumn(
        "ts",
        F.concat(
            F.col("dt"), F.lit("T"),
            F.lpad((F.floor(F.rand(20) * 24)).cast("int").cast("string"), 2, "0"),
            F.lit(":"),
            F.lpad((F.floor(F.rand(21) * 60)).cast("int").cast("string"), 2, "0"),
            F.lit(":00"),
        ),
    ).select("event_id", "user_id", "event_type", "ts", "dt")


def build_yarn_apps() -> list[tuple]:
    apps = []
    special = [
        (
            "application_1796282208554_0101", "stuck-accepted-app", "airflow", "default",
            "ACCEPTED", "", "2026-12-03T07:40:00", "", 8192, 4,
            "Application is waiting for AM container. Requested 8192 MB, queue max 2048 MB; "
            "yarn.scheduler.capacity.maximum-am-resource-percent reached.",
        ),
        (
            "application_1796282208554_0102", "executor-oom-app", "airflow", "default",
            "FINISHED", "FAILED", "2026-12-03T07:10:00", "2026-12-03T07:12:30", 2048, 2,
            "Container killed by YARN for exceeding memory limits. 1.6 GB of 1 GB physical memory used.",
        ),
        (
            "application_1796282208554_0103", "am-exit-1-app", "root", "default",
            "FINISHED", "FAILED", "2026-12-03T07:05:00", "2026-12-03T07:05:40", 1024, 1,
            "ApplicationMaster exited with exit code 1: HADOOP_CONF_DIR is not set, "
            "YarnClient cannot find yarn-site.xml.",
        ),
        (
            "application_1796282208554_0104", "staging-permission-app", "airflow", "default",
            "FINISHED", "FAILED", "2026-12-03T06:55:00", "2026-12-03T06:55:20", 1024, 1,
            "Permission denied: user=airflow, access=WRITE, inode=\"/tmp/spark-staging\":root:supergroup:drwxr-xr-x",
        ),
    ]
    apps.extend(special)
    for i in range(5, 41):
        apps.append((
            f"application_1796282208554_{i:04d}", f"batch-{i:03d}", "airflow", "default",
            "FINISHED", "SUCCEEDED", f"2026-12-03T06:{i:02d}:00", f"2026-12-03T06:{i:02d}:45",
            2048, 2, "",
        ))
    return apps


def build_yarn_containers(rng: random.Random) -> list[tuple]:
    rows = []
    for i in range(1, 201):
        app_num = 101 if i <= 20 else (102 if i <= 80 else rng.randint(105, 140))
        app_id = f"application_1796282208554_{app_num:04d}"
        if app_num == 102:
            exit_code, state = 137, "COMPLETE"
            diag = "Container killed for exceeding physical memory limit"
        elif app_num == 101:
            exit_code, state = 0, "NEW"
            diag = "Waiting for AM container"
        else:
            exit_code, state = 0, "COMPLETE"
            diag = ""
        rows.append((
            f"container_e01_1796282208554_{i:04d}", app_id, "nodemanager:8042",
            rng.choice([1024, 1408, 2048]), rng.choice([1, 2]), state, exit_code, diag,
        ))
    return rows


def main() -> None:
    spark = SparkSession.builder.appName("create-lab-tables").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "64")

    users = build_users(spark)
    products = build_products(spark)
    orders = build_orders(spark)
    events = build_events(spark)

    rng = random.Random(SEED)
    apps = spark.createDataFrame(build_yarn_apps(), YARN_APPS_SCHEMA)
    containers = spark.createDataFrame(build_yarn_containers(rng), YARN_CONTAINERS_SCHEMA)

    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(
        jvm.java.net.URI(BASE), spark._jsc.hadoopConfiguration()
    )
    for name in ["users", "products", "orders", "events", "events_small", "yarn_apps", "yarn_containers"]:
        path = jvm.org.apache.hadoop.fs.Path(f"{BASE}/{name}")
        if fs.exists(path):
            fs.delete(path, True)

    users.write.mode("overwrite").parquet(f"{BASE}/users")
    products.write.mode("overwrite").parquet(f"{BASE}/products")
    orders.write.mode("overwrite").partitionBy("dt").parquet(f"{BASE}/orders")
    events.write.mode("overwrite").partitionBy("dt").parquet(f"{BASE}/events")
    # 200 файлов — материал для задачи про small files.
    events.repartition(200).write.mode("overwrite").parquet(f"{BASE}/events_small")
    apps.write.mode("overwrite").parquet(f"{BASE}/yarn_apps")
    containers.write.mode("overwrite").parquet(f"{BASE}/yarn_containers")

    for name, df in [
        ("users", users),
        ("products", products),
        ("orders", orders),
        ("events", events),
        ("events_small", events),
        ("yarn_apps", apps),
        ("yarn_containers", containers),
    ]:
        print(f"{name}: {df.count()} rows -> {BASE}/{name}")

    spark.stop()


if __name__ == "__main__":
    main()
