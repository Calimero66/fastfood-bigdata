"""Part 6. Kafka to MinIO Bronze, Silver, and transactional Gold KPIs."""

import argparse

from pyspark.sql import functions as F

from fastfood_spark import (
    GOLD, LAKE, bronze_writer, distance_band, kafka_orders, restaurants, session,
    streaming_stop_event,
)

SILVER = f"{LAKE}/silver/orders_clean"


def start(writer, available_now):
    trigger = {"availableNow": True} if available_now else {"processingTime": "10 seconds"}
    return writer.trigger(**trigger).start()


def silver_events(spark, events):
    return (
        events.where("order_id IS NOT NULL AND event_time IS NOT NULL AND status IS NOT NULL")
        .withWatermark("event_time", "10 minutes")
        .dropDuplicatesWithinWatermark(["order_id", "status"])
        .join(restaurants(spark), "restaurant_id", "left")
        .withColumn("distance_band", distance_band(F.col("distance_km")))
        .withColumn("date", F.to_date("event_time"))
    )


def gold_writer(terminal):
    return (
        terminal.groupBy(F.window("event_time", "10 minutes"), "city")
        .agg(
            F.count("*").alias("orders"),
            F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad")).otherwise(0))
            .alias("revenue_mad"),
        )
        .select("city", F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"), "orders", "revenue_mad")
        .writeStream.format("delta").queryName("gold_city_10min").outputMode("append")
        .option("path", GOLD)
        .option("checkpointLocation", f"{LAKE}/checkpoints/gold_city_10min")
    )


def window_writers(cleaned, terminal):
    sliding = terminal.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city").agg(
        F.avg(F.when(F.col("status") == "CANCELLED", 1.0).otherwise(0.0)).alias("cancellation_rate")
    )
    sessions = cleaned.where("courier_id IS NOT NULL").groupBy(
        F.session_window("event_time", "5 minutes"), "courier_id"
    ).count().select(
        "courier_id", "session_window", "count",
        (F.unix_timestamp("session_window.end") - F.unix_timestamp("session_window.start") - 300)
        .alias("active_seconds"),
    )
    return [
        sliding.writeStream.format("console").queryName("sliding_cancellations")
        .outputMode("append").option("truncate", "false"),
        sessions.writeStream.format("console").queryName("courier_sessions")
        .outputMode("append").option("truncate", "false"),
    ]


def main(spark, args):
    if args.inspect:
        print(f"Silver events: {spark.read.parquet(SILVER).count():,}")
        spark.read.format("delta").load(GOLD).orderBy(F.desc("window_start"), "city").show(20)
        spark.sql(f"DESCRIBE HISTORY delta.`{GOLD}`").select(
            "version", "timestamp", "operation", "operationMetrics"
        ).show(20, truncate=False)
        return

    raw, events = kafka_orders(spark)
    cleaned = silver_events(spark, events)
    stop = streaming_stop_event() if not args.available_now else None
    queries = []
    try:
        queries.append(start(bronze_writer(raw).queryName("bronze_orders"), args.available_now))
        silver = start(
            cleaned.writeStream.format("parquet").queryName("silver_orders").outputMode("append")
            .partitionBy("city", "date").option("path", SILVER)
            .option("checkpointLocation", f"{LAKE}/checkpoints/silver_orders"),
            args.available_now,
        )
        queries.append(silver)
        if args.available_now:
            for query in queries:
                query.awaitTermination()
        else:
            # Let the file sink initialize its metadata before opening the Silver source.
            while silver.lastProgress is None and not stop.is_set():
                spark.streams.awaitAnyTermination(1)
            if stop.is_set():
                return

        from_silver = spark.readStream.schema(cleaned.schema).parquet(SILVER)
        timed = from_silver.withWatermark("event_time", "10 minutes")
        terminal = timed.where(F.col("status").isin("DELIVERED", "CANCELLED"))
        gold = start(gold_writer(terminal), args.available_now)
        queries.append(gold)
        if args.available_now:
            gold.awaitTermination()
        else:
            queries.extend(start(writer, False) for writer in window_writers(timed, terminal))
            reported_batches = {}
            while not stop.is_set() and not spark.streams.awaitAnyTermination(5):
                for query in (silver, gold):
                    progress = query.lastProgress or {}
                    if progress and progress["batchId"] != reported_batches.get(query.name):
                        reported_batches[query.name] = progress["batchId"]
                        print(f"{query.name}: batch {progress['batchId']}, "
                              f"input {progress['numInputRows']}, "
                              f"watermark {progress.get('eventTime', {}).get('watermark')}",
                              flush=True)
    finally:
        for query in reversed(queries):
            if query.isActive:
                query.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--available-now", action="store_true", help="Drain Kafka, update Gold, and stop")
    mode.add_argument("--inspect", action="store_true", help="Read Gold and show its Delta history")
    args = parser.parse_args()
    spark = session("FastFood.ma - Production pipeline")
    try:
        main(spark, args)
    except KeyboardInterrupt:
        pass
    finally:
        spark.stop()
