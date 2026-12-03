"""WordCount: читает текст из HDFS, считает слова и пишет результат обратно в HDFS.

Запускается через spark-submit из Airflow (spark_hdfs_demo). Master задаётся
снаружи, поэтому SparkSession.builder.master() здесь не вызывается.
"""

from __future__ import annotations

import re
import sys

from pyspark.sql import SparkSession

INPUT_PATH = "hdfs://namenode:9000/data/input.txt"
OUTPUT_PATH = "hdfs://namenode:9000/data/out"

WORD_RE = re.compile(r"[0-9A-Za-zА-Яа-яЁё]+")


def main() -> None:
    spark = SparkSession.builder.appName("hdfs-wordcount").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    jvm = spark._jvm
    hadoop_conf = sc._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(INPUT_PATH), hadoop_conf)
    input_path = jvm.org.apache.hadoop.fs.Path(INPUT_PATH)
    output_path = jvm.org.apache.hadoop.fs.Path(OUTPUT_PATH)

    if not fs.exists(input_path):
        sys.exit(f"input file not found: {INPUT_PATH}")

    if fs.exists(output_path):
        fs.delete(output_path, True)

    counts = (
        sc.textFile(INPUT_PATH)
        .flatMap(lambda line: WORD_RE.findall(line.lower()))
        .map(lambda word: (word, 1))
        .reduceByKey(lambda left, right: left + right)
    )

    print("Top-10 words by frequency:")
    for word, count in counts.takeOrdered(10, key=lambda item: -item[1]):
        print(f"  {word}: {count}")

    counts.sortBy(lambda item: item[1], ascending=False).saveAsTextFile(OUTPUT_PATH)
    print(f"wordcount output written to {OUTPUT_PATH}")
    spark.stop()


if __name__ == "__main__":
    main()
