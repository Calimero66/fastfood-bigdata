"""Part 3. Repeat the RDD analysis using typed DataFrames and write Silver."""

from time import perf_counter

from pyspark.sql import functions as F

from fastfood_spark import HISTORY, HISTORY_SILVER, ORDER_SCHEMA, distance_band, restaurants, session


def python_distance_band(value):
    if value is None:
        return None
    if value < 2:
        return "court"
    return "moyen" if value <= 5 else "long"


def main(spark):
    events = spark.read.schema(ORDER_SCHEMA).json(HISTORY)
    delivered = events.where(F.col("status") == "DELIVERED")
    started = perf_counter()
    totals = delivered.groupBy("city").agg(F.sum("amount_mad").alias("revenue")).orderBy("city")
    totals.show()
    print(f"DataFrame city totals took {perf_counter() - started:.2f} s")

    delivered.createOrReplaceTempView("delivered")
    spark.sql("""
        SELECT city, SUM(amount_mad) AS revenue
        FROM delivered GROUP BY city ORDER BY city
    """).show()

    enriched = events.join(restaurants(spark), "restaurant_id", "left")
    enriched.explain(True)
    enriched.where("status = 'DELIVERED'").groupBy("city", "category").agg(
        F.sum("amount_mad").alias("revenue")
    ).orderBy("city", "category").show(25)

    udf_band = F.udf(python_distance_band, "string")
    for label, expression in [
        ("Python UDF", udf_band(F.col("distance_km"))),
        ("Spark expression", distance_band(F.col("distance_km"))),
    ]:
        started = perf_counter()
        bands = events.groupBy(expression.alias("distance_band")).count().orderBy("distance_band")
        bands.show()
        print(f"{label} took {perf_counter() - started:.2f} s")

    cleaned = enriched.withColumn("distance_band", distance_band(F.col("distance_km")))
    cleaned.write.mode("overwrite").partitionBy("city").parquet(HISTORY_SILVER)
    print(f"Silver history: {spark.read.parquet(HISTORY_SILVER).count():,} rows")


if __name__ == "__main__":
    spark = session("FastFood.ma - Spark SQL")
    try:
        main(spark)
    finally:
        spark.stop()
