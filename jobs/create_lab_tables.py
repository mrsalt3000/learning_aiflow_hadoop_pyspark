"""Создаёт учебные таблицы для задачника в HDFS (Parquet).

Запуск (driver в Airflow, executors на spark-worker):
  spark-submit --master spark://spark-master:7077 \
    --conf spark.driver.host=airflow-scheduler \
    --conf spark.driver.bindAddress=0.0.0.0 \
    /opt/jobs/create_lab_tables.py
"""

from __future__ import annotations

import random

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

BASE = "hdfs://namenode:9000/data/tasks"
SEED = 42
N_USERS = 5000
N_PRODUCTS = 500
N_ORDERS = 90000
N_EVENTS = 200000
DATES = ["2024-01-01", "2024-01-02", "2024-01-03"]
REGIONS = ["RU", "KZ", "BY", "AM", "GE"]
SEGMENTS = ["new", "regular", "vip"]
COUNTRIES = ["RU", "KZ", "BY", "AM", "GE", "UZ"]
CATEGORIES = ["books", "electronics", "food", "sport", "home"]
EVENT_TYPES = ["view", "cart", "purchase"]

USERS_SCHEMA = StructType([
    StructField("user_id", IntegerType(), False),
    StructField("segment", StringType(), False),
    StructField("country", StringType(), False),
    StructField("created_at", StringType(), False),
])

PRODUCTS_SCHEMA = StructType([
    StructField("product_id", IntegerType(), False),
    StructField("category", StringType(), False),
    StructField("price", DoubleType(), False),
])

ORDERS_SCHEMA = StructType([
    StructField("order_id", LongType(), False),
    StructField("user_id", IntegerType(), False),
    StructField("product_id", IntegerType(), False),
    StructField("qty", IntegerType(), False),
    StructField("price", DoubleType(), False),
    StructField("discount", DoubleType(), False),
    StructField("ts", StringType(), False),
    StructField("region", StringType(), False),
    StructField("dt", StringType(), False),
])

EVENTS_SCHEMA = StructType([
    StructField("event_id", LongType(), False),
    StructField("user_id", IntegerType(), False),
    StructField("event_type", StringType(), False),
    StructField("ts", StringType(), False),
    StructField("dt", StringType(), False),
])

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


def build_users(rng: random.Random) -> list[tuple]:
    return [
        (
            user_id,
            rng.choice(SEGMENTS),
            rng.choice(COUNTRIES),
            f"2023-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}",
        )
        for user_id in range(1, N_USERS + 1)
    ]


def build_products(rng: random.Random) -> list[tuple]:
    return [
        (
            product_id,
            rng.choice(CATEGORIES),
            round(rng.uniform(100, 50000), 2),
        )
        for product_id in range(1, N_PRODUCTS + 1)
    ]


def build_orders(rng: random.Random, products: dict[int, float]) -> list[tuple]:
    rows = []
    for order_id in range(1, N_ORDERS + 1):
        product_id = rng.randint(1, N_PRODUCTS)
        qty = rng.randint(1, 5)
        discount = rng.choice([0.0, 0.05, 0.1, 0.15])
        rows.append(
            (
                order_id,
                rng.randint(1, N_USERS),
                product_id,
                qty,
                products[product_id],
                discount,
                f"{rng.choice(DATES)}T{rng.randint(0, 23):02d}:{rng.randint(0, 59):02d}:00",
                rng.choice(REGIONS),
                rng.choice(DATES),
            )
        )
    return rows


def build_events(rng: random.Random) -> list[tuple]:
    rows = []
    for event_id in range(1, N_EVENTS + 1):
        # 60% трафика — один «горячий» пользователь: основа задачи про skew.
        user_id = 1 if rng.random() < 0.6 else rng.randint(2, N_USERS)
        rows.append(
            (
                event_id,
                user_id,
                rng.choice(EVENT_TYPES),
                f"{rng.choice(DATES)}T{rng.randint(0, 23):02d}:{rng.randint(0, 59):02d}:00",
                rng.choice(DATES),
            )
        )
    return rows


def build_yarn_apps() -> list[tuple]:
    apps = []
    special = [
        (
            "application_1796282208554_0101",
            "stuck-accepted-app",
            "airflow",
            "default",
            "ACCEPTED",
            "",
            "2026-12-03T07:40:00",
            "",
            8192,
            4,
            "Application is waiting for AM container. Requested 8192 MB, queue max 2048 MB; "
            "yarn.scheduler.capacity.maximum-am-resource-percent reached.",
        ),
        (
            "application_1796282208554_0102",
            "executor-oom-app",
            "airflow",
            "default",
            "FINISHED",
            "FAILED",
            "2026-12-03T07:10:00",
            "2026-12-03T07:12:30",
            2048,
            2,
            "Container killed by YARN for exceeding memory limits. 1.6 GB of 1 GB physical memory used.",
        ),
        (
            "application_1796282208554_0103",
            "am-exit-1-app",
            "root",
            "default",
            "FINISHED",
            "FAILED",
            "2026-12-03T07:05:00",
            "2026-12-03T07:05:40",
            1024,
            1,
            "ApplicationMaster exited with exit code 1: HADOOP_CONF_DIR is not set, "
            "YarnClient cannot find yarn-site.xml.",
        ),
        (
            "application_1796282208554_0104",
            "staging-permission-app",
            "airflow",
            "default",
            "FINISHED",
            "FAILED",
            "2026-12-03T06:55:00",
            "2026-12-03T06:55:20",
            1024,
            1,
            "Permission denied: user=airflow, access=WRITE, "
            "inode=\"/tmp/spark-staging\":root:supergroup:drwxr-xr-x",
        ),
    ]
    for app_id, name, user, queue, state, final_state, started, finished, mem, vcores, diag in special:
        apps.append((app_id, name, user, queue, state, final_state, started, finished, mem, vcores, diag))

    for i in range(5, 41):
        app_id = f"application_1796282208554_{i:04d}"
        apps.append(
            (
                app_id,
                f"batch-{i:03d}",
                "airflow",
                "default",
                "FINISHED",
                "SUCCEEDED",
                f"2026-12-03T06:{i:02d}:00",
                f"2026-12-03T06:{i:02d}:45",
                2048,
                2,
                "",
            )
        )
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
        rows.append(
            (
                f"container_e01_1796282208554_{i:04d}",
                app_id,
                "nodemanager:8042",
                rng.choice([1024, 1408, 2048]),
                rng.choice([1, 2]),
                state,
                exit_code,
                diag,
            )
        )
    return rows


def main() -> None:
    spark = SparkSession.builder.appName("create-lab-tables").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    rng = random.Random(SEED)

    users = build_users(rng)
    products = build_products(rng)
    product_prices = {row[0]: row[2] for row in products}
    orders = build_orders(rng, product_prices)
    events = build_events(rng)
    yarn_apps = build_yarn_apps()
    yarn_containers = build_yarn_containers(rng)

    users_df = spark.createDataFrame(users, USERS_SCHEMA)
    products_df = spark.createDataFrame(products, PRODUCTS_SCHEMA)
    orders_df = spark.createDataFrame(orders, ORDERS_SCHEMA)
    events_df = spark.createDataFrame(events, EVENTS_SCHEMA)
    apps_df = spark.createDataFrame(yarn_apps, YARN_APPS_SCHEMA)
    containers_df = spark.createDataFrame(yarn_containers, YARN_CONTAINERS_SCHEMA)

    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(
        jvm.java.net.URI(BASE), spark._jsc.hadoopConfiguration()
    )
    for name in ["users", "products", "orders", "events", "events_small", "yarn_apps", "yarn_containers"]:
        path = jvm.org.apache.hadoop.fs.Path(f"{BASE}/{name}")
        if fs.exists(path):
            fs.delete(path, True)

    users_df.write.mode("overwrite").parquet(f"{BASE}/users")
    products_df.write.mode("overwrite").parquet(f"{BASE}/products")
    orders_df.write.mode("overwrite").partitionBy("dt").parquet(f"{BASE}/orders")
    events_df.write.mode("overwrite").partitionBy("dt").parquet(f"{BASE}/events")
    # 200 файлов маленького размера — материал для задачи про small files.
    events_df.repartition(200).write.mode("overwrite").parquet(f"{BASE}/events_small")
    apps_df.write.mode("overwrite").parquet(f"{BASE}/yarn_apps")
    containers_df.write.mode("overwrite").parquet(f"{BASE}/yarn_containers")

    for name, df in [
        ("users", users_df),
        ("products", products_df),
        ("orders", orders_df),
        ("events", events_df),
        ("events_small", events_df),
        ("yarn_apps", apps_df),
        ("yarn_containers", containers_df),
    ]:
        print(f"{name}: {df.count()} rows -> {BASE}/{name}")

    spark.stop()


if __name__ == "__main__":
    main()
