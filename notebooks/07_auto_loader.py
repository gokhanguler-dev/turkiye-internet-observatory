# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Load only new files with Auto Loader
# MAGIC
# MAGIC The upload command puts finished files in `landing/ris_live`. Auto Loader reads the files it
# MAGIC has not seen before and adds their messages to `bronze_ris_live`.
# MAGIC
# MAGIC The first Bronze table, `bronze_ris_message`, is not changed.

# COMMAND ----------

from pyspark.sql import functions as F

SCHEMA = "workspace.internet_observatory"
SOURCE = "/Volumes/workspace/internet_observatory/landing/ris_live"
CHECKPOINT = "/Volumes/workspace/internet_observatory/checkpoints/bronze_ris_live"
TARGET = f"{SCHEMA}.bronze_ris_live"

spark.sql(f"CREATE VOLUME IF NOT EXISTS {SCHEMA}.checkpoints")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Describe the load
# MAGIC Three parts matter:
# MAGIC
# MAGIC - `cloudFiles` is the name of Auto Loader in code
# MAGIC - `checkpointLocation` is its memory: which files are already loaded
# MAGIC - `availableNow` means: load everything that is waiting, then stop
# MAGIC
# MAGIC Nothing runs until the function is called.

# COMMAND ----------

def load_new_files():
    messages = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("cloudFiles.schemaLocation", CHECKPOINT)
        .option("cloudFiles.partitionColumns", "")  # date= and hour= stay in source_file
        .option("pathGlobFilter", "*.jsonl.gz")
        .load(SOURCE)
        .select(
            F.col("value").alias("raw_json"),
            F.col("_metadata.file_path").alias("source_file"),
            F.current_timestamp().alias("ingested_at"),
        )
    )
    query = (
        messages.writeStream
        .option("checkpointLocation", CHECKPOINT)
        .trigger(availableNow=True)
        .toTable(TARGET)
    )
    query.awaitTermination()


def row_count():
    return spark.table(TARGET).count() if spark.catalog.tableExists(TARGET) else 0


def load_and_report():
    before = row_count()
    load_new_files()
    after = row_count()
    print(f"before {before:,}   new {after - before:,}   after {after:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. First run

# COMMAND ----------

load_and_report()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Run it again
# MAGIC No new files, so no new rows.

# COMMAND ----------

load_and_report()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. What came from which file?

# COMMAND ----------

display(spark.sql(f"""
    SELECT regexp_extract(source_file, '[^/]+$', 0) AS file,
           count(*)                                 AS messages,
           min(ingested_at)                         AS ingested_at
    FROM {TARGET}
    GROUP BY file
    ORDER BY file
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Is every message of the first Bronze table here too?

# COMMAND ----------

missing = spark.sql(f"""
    SELECT count(*) AS missing
    FROM {SCHEMA}.bronze_ris_message old
    LEFT ANTI JOIN {TARGET} new ON new.raw_json = old.raw_json
""").first()["missing"]
print("missing messages:", missing)
