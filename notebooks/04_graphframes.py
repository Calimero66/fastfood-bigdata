"""Part 4. Explore relationships between customers and restaurants."""

import sys

from pyspark.sql import functions as F

from fastfood_spark import CONNECTORS, HISTORY_SILVER, LAKE, session


def main(spark, customer_id):
    sys.path.insert(0, str(next(CONNECTORS.glob("graphframes-*.jar"))))
    from graphframes import GraphFrame
    from graphframes.lib import AggregateMessages as AM

    delivered = spark.read.parquet(HISTORY_SILVER).where("status = 'DELIVERED'")
    customers = delivered.select(F.col("customer_id").alias("id")).distinct().select(
        "id", F.lit("customer").alias("kind")
    )
    restaurants = delivered.select(
        F.col("restaurant_id").alias("id"), "city", "category"
    ).distinct().withColumn("kind", F.lit("restaurant"))
    vertices = customers.unionByName(restaurants, allowMissingColumns=True).cache()
    edges = delivered.groupBy(
        F.col("customer_id").alias("src"), F.col("restaurant_id").alias("dst")
    ).agg(F.count("*").alias("orders"), F.sum("amount_mad").alias("revenue")).cache()
    graph = GraphFrame(vertices, edges)
    print(f"Vertices: {vertices.count():,}; edges: {edges.count():,}")

    print("Restaurants with the most distinct customers")
    graph.inDegrees.orderBy(F.desc("inDegree"), "id").show(10)
    print("Customers who ordered from the most distinct restaurants")
    graph.outDegrees.orderBy(F.desc("outDegree"), "id").show(10)
    print("Restaurant PageRank")
    graph.pageRank(resetProbability=0.15, maxIter=10).vertices.where(
        "kind = 'restaurant'"
    ).select("id", "city", "category", "pagerank").orderBy(F.desc("pagerank"), "id").show(10)
    print("Restaurant ranking by delivered orders")
    edges.groupBy("dst").agg(F.sum("orders").alias("orders")).orderBy(
        F.desc("orders"), "dst"
    ).show(5)

    spark.sparkContext.setCheckpointDir(f"{LAKE}/checkpoints/graphframes")
    # The GraphX backend avoids growing a large iterative SQL plan on the local driver.
    components = graph.connectedComponents(algorithm="graphx").groupBy("component").count()
    components.agg(F.count("*").alias("components"), F.max("count").alias("largest")).show()

    motifs = graph.find("(c)-[e1]->(r1); (c)-[e2]->(r2)").where(
        "r1.id < r2.id AND r1.category = r2.category"
    )
    print("Customers who tried two restaurants in the same category")
    motifs.select("c.id", "r1.category", F.col("r1.id").alias("first"),
                  F.col("r2.id").alias("second")).show(10)
    visited = edges.where(F.col("src") == customer_id).select(F.col("dst").alias("id"))
    preferred = restaurants.join(visited, "id").select("city", "category").distinct()
    print(f"Unvisited restaurants in familiar cities and categories for {customer_id}")
    restaurants.join(preferred, ["city", "category"]).join(
        visited, "id", "left_anti"
    ).orderBy("id").show(5)

    totals = graph.aggregateMessages(F.sum(AM.msg).alias("revenue"), sendToDst=AM.edge["revenue"])
    expected = edges.groupBy(F.col("dst").alias("id")).agg(F.sum("revenue").alias("revenue"))
    assert totals.select("id", "revenue").exceptAll(expected).count() == 0
    assert expected.exceptAll(totals.select("id", "revenue")).count() == 0
    totals.orderBy(F.desc("revenue"), "id").show(10)


if __name__ == "__main__":
    spark = session("FastFood.ma - GraphFrames")
    try:
        main(spark, sys.argv[1] if len(sys.argv) > 1 else "C-01825")
    finally:
        spark.stop()
