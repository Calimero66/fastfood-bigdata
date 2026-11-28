"""Partie 1 : verify a Spark session against the standalone cluster."""

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("spark://spark-master:7077")
    .appName("FastFood.ma - Cluster verification")
    .config("spark.driver.host", "jupyter")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.executor.memory", "1g")
    .config("spark.cores.max", "4")
    .getOrCreate()
)

try:
    sc = spark.sparkContext
    print(f"Spark version: {spark.version}")
    print(f"Master: {sc.master}")
    print(f"Application: {sc.appName}")
    print(f"Default parallelism: {sc.defaultParallelism}")
    print(f"Distributed test: {spark.range(100).count()} (expected 100)")
finally:
    spark.stop()
