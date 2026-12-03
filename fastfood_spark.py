"""Shared Spark configuration and schemas for the FastFood.ma exercises."""

import os
import signal
from pathlib import Path
from threading import Event

from pyspark.sql import SparkSession, functions as F, types as T

LAKE = "s3a://lake"
HISTORY = f"{LAKE}/bronze/history/orders_history.jsonl"
RESTAURANTS = f"{LAKE}/reference/restaurants.json"
HISTORY_SILVER = f"{LAKE}/silver/orders_history"
GOLD = f"{LAKE}/gold/kpi_city_10min"
KAFKA = "kafka:29092"
CONNECTORS = Path("/opt/spark/connectors")

ORDER_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType()),
    T.StructField("restaurant_id", T.StringType()),
    T.StructField("customer_id", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("amount_mad", T.DecimalType(12, 2)),
    T.StructField("items_count", T.IntegerType()),
    T.StructField("distance_km", T.DoubleType()),
    T.StructField("courier_id", T.StringType()),
    T.StructField("event_time", T.TimestampType()),
])

RESTAURANT_SCHEMA = T.StructType([
    T.StructField("restaurant_id", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
])


def session(name):
    jars = sorted(CONNECTORS.glob("*.jar"))
    if not jars:
        raise RuntimeError("Spark connectors are missing. Build the Jupyter image with Docker Compose.")
    return (
        SparkSession.builder.master("spark://spark-master:7077")
        .appName(name)
        .config("spark.driver.host", "jupyter")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.executor.memory", "1g")
        .config("spark.cores.max", "4")
        .config("spark.jars", ",".join(map(str, jars)))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.databricks.delta.snapshotPartitions", "8")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", "fastfoodadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD", "fastfood-local-storage"))
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def restaurants(spark):
    return spark.read.schema(RESTAURANT_SCHEMA).json(RESTAURANTS).select(
        "restaurant_id", F.col("name").alias("restaurant_name"), "category"
    )


def distance_band(distance):
    return (
        F.when(distance.isNull(), F.lit(None).cast("string"))
        .when(distance < 2, "court")
        .when(distance <= 5, "moyen")
        .otherwise("long")
    )


def kafka_orders(spark):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", "orders")
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(value AS STRING) AS value", "partition", "offset")
    )
    parsed = raw.select(F.from_json("value", ORDER_SCHEMA).alias("event")).select("event.*")
    return raw, parsed


def bronze_writer(raw):
    # Store the original Kafka JSON values, one per line.
    return (
        raw.select("value").writeStream.format("text")
        .option("path", f"{LAKE}/bronze/orders_raw")
        .option("checkpointLocation", f"{LAKE}/checkpoints/bronze_orders")
        .outputMode("append")
    )


def streaming_stop_event():
    """Request shutdown without calling Py4J from inside a signal handler."""
    stop = Event()

    def request_stop(_signal, _frame):
        stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    return stop
