# Databricks notebook: nb_merge_orders_silver
# Called by ADF (Notebook activity) with base parameter `file_path`.
# Reads one incremental Parquet file and upserts it into the silver Delta table.

from pyspark.sql import Window, functions as F
from delta.tables import DeltaTable

dbutils.widgets.text("file_path", "")
file_path = dbutils.widgets.get("file_path")

spark.sql("USE CATALOG bchandrary_dbw")
spark.sql("CREATE SCHEMA IF NOT EXISTS sales")

df = spark.read.parquet(file_path)

# Keep only the latest version of each order within this batch
# (MERGE fails if two source rows match the same target row).
w = Window.partitionBy("order_id").orderBy(F.col("last_modified").desc())
latest = df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

if not spark.catalog.tableExists("sales.orders_silver"):
    latest.write.format("delta").saveAsTable("sales.orders_silver")
else:
    (DeltaTable.forName(spark, "sales.orders_silver").alias("t")
        .merge(latest.alias("s"), "t.order_id = s.order_id")
        # newer-wins: a replayed or older file never overwrites newer data
        .whenMatchedUpdateAll(condition="s.last_modified > t.last_modified")
        .whenNotMatchedInsertAll()
        .execute())

dbutils.notebook.exit(str(latest.count()))
