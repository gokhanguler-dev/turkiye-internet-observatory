# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · First full Bronze load
# MAGIC
# MAGIC Reads the files in the landing folder in one go. `07_auto_loader` replaces this with an
# MAGIC incremental load.

# COMMAND ----------

path = "/Volumes/workspace/internet_observatory/landing/*.jsonl.gz"

raw = spark.read.text(path)
raw.printSchema()

# COMMAND ----------

raw.count()

# COMMAND ----------

from pyspark.sql import functions as F

bronze = raw.select(
    F.col("value").alias("raw_json"),
    F.col("_metadata.file_name").alias("source_file"),
    F.current_timestamp().alias("ingested_at"),
)

bronze.write.mode("overwrite").saveAsTable(
    "workspace.internet_observatory.bronze_ris_message"
)

# COMMAND ----------

display(
    spark.table("workspace.internet_observatory.bronze_ris_message")
    .groupBy("source_file")
    .count()
    .orderBy("source_file")
)
