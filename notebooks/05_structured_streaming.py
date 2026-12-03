"""Part 5. Observe Kafka events in Spark and preserve raw JSON Lines."""

from pyspark.sql import functions as F

from fastfood_spark import bronze_writer, kafka_orders, session, streaming_stop_event


def main(spark):
    stop = streaming_stop_event()
    raw, events = kafka_orders(spark)
    watermarked = events.where("event_time IS NOT NULL").withWatermark("event_time", "10 minutes")
    queries = []
    try:
        queries.append(events.writeStream.format("console").queryName("raw_console").option(
            "truncate", "false"
        ).outputMode("append").trigger(processingTime="10 seconds").start())
        queries.append(bronze_writer(raw).queryName("bronze_orders").trigger(
            processingTime="10 seconds"
        ).start())
        queries.append(events.groupBy("city", "status").count().writeStream.format(
            "console"
        ).queryName("status_totals").outputMode("complete").trigger(processingTime="10 seconds").start())
        queries.append(watermarked.groupBy(F.window("event_time", "1 minute"), "city").count()
                       .writeStream.format("console").queryName("watermark_demo").outputMode("append")
                       .trigger(processingTime="10 seconds").start())
        reported_batch = None
        while not stop.is_set() and not spark.streams.awaitAnyTermination(5):
            progress = queries[-1].lastProgress or {}
            if progress and progress["batchId"] != reported_batch:
                reported_batch = progress["batchId"]
                drops = sum(op["numRowsDroppedByWatermark"] for op in progress.get("stateOperators", []))
                print(f"Watermark batch {reported_batch}: {progress.get('eventTime', {})}; "
                      f"dropped: {drops}", flush=True)
    finally:
        for query in reversed(queries):
            query.stop()


if __name__ == "__main__":
    spark = session("FastFood.ma - Streaming basics")
    try:
        main(spark)
    except KeyboardInterrupt:
        pass
    finally:
        spark.stop()
