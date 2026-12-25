# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · First full Silver build
# MAGIC
# MAGIC One row per block, standard spelling, only Türkiye's blocks, and an owner for each withdrawal.
# MAGIC `08_silver_incremental` applies the same rules to new messages only.

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table("workspace.internet_observatory.bronze_ris_message")

schema = """
received_at STRING,
connection_id STRING,
payload STRUCT<
  type: STRING,
  data: STRUCT<
    id: STRING,
    `timestamp`: DOUBLE,
    host: STRING,
    peer: STRING,
    peer_asn: STRING,
    path: ARRAY<STRING>,
    announcements: ARRAY<STRUCT<next_hop: STRING, prefixes: ARRAY<STRING>>>,
    withdrawals: ARRAY<STRING>
  >
>
"""

messages = (
    bronze
    .select(F.from_json("raw_json", schema).alias("m"))
    .select("m.payload.data.*")
)

display(messages.limit(5))

# COMMAND ----------

cols = ["id", "timestamp", "host", "peer", "peer_asn", "path"]

announce = (
    messages
    .select(*cols, F.explode("announcements").alias("a"))
    .select(*cols, F.lit("announce").alias("event_type"),
            F.explode("a.prefixes").alias("prefix"))
)

withdraw = messages.select(
    *cols, F.lit("withdraw").alias("event_type"),
    F.explode("withdrawals").alias("prefix")
)

route_rows = announce.unionByName(withdraw)

# COMMAND ----------

display(route_rows.groupBy("event_type").count())

# COMMAND ----------

tr_path = "/Volumes/workspace/internet_observatory/landing/tr_blocks.csv"

tr_blocks = {
    row["block"]
    for row in spark.read.option("header", True).csv(tr_path).collect()
}

len(tr_blocks)

# COMMAND ----------

import ipaddress

@F.udf("string")
def normalize(prefix):
    return str(ipaddress.ip_network(prefix))

@F.udf("boolean")
def is_turkish(prefix):
    network = ipaddress.ip_network(prefix)
    return any(
        str(network.supernet(new_prefix=length)) in tr_blocks
        for length in range(network.prefixlen + 1)
    )

# COMMAND ----------

prefix_country = (
    route_rows.select("prefix").distinct()
    .select(
        "prefix",
        normalize("prefix").alias("block"),
        is_turkish("prefix").alias("is_tr"),
    )
)

marked = route_rows.join(prefix_country, on="prefix", how="inner")

display(marked.groupBy("is_tr", "event_type").count().orderBy("is_tr", "event_type"))

# COMMAND ----------

clean = (
    marked
    .where("is_tr")
    .select(
        F.col("id").alias("message_id"),
        F.timestamp_seconds("timestamp").alias("event_time"),
        F.col("host").alias("collector"),
        F.col("peer").alias("peer_ip"),
        F.col("peer_asn").cast("bigint").alias("peer_asn"),
        "event_type",
        F.col("block").alias("prefix"),
        F.expr("""
            CASE WHEN event_type = 'announce'
                 THEN try_cast(try_element_at(path, -1) AS BIGINT) END
        """).alias("path_origin"),
    )
    .dropDuplicates(["collector", "message_id", "event_type", "prefix"])
)

clean.count()

# COMMAND ----------

from pyspark.sql import Window

previous_rows = (
    Window
    .partitionBy("collector", "peer_ip", "peer_asn", "prefix")
    .orderBy("event_time", "message_id")
    .rowsBetween(Window.unboundedPreceding, -1)
)

silver = (
    clean
    .withColumn(
        "owner_asn",
        F.when(F.col("event_type") == "announce", F.col("path_origin"))
         .otherwise(F.last("path_origin", ignorenulls=True).over(previous_rows)),
    )
    .withColumn(
        "owner_status",
        F.when(F.col("owner_asn").isNull(), "unknown").otherwise("known"),
    )
)

# COMMAND ----------

silver.write.mode("overwrite").saveAsTable(
    "workspace.internet_observatory.silver_route_event"
)

display(
    spark.table("workspace.internet_observatory.silver_route_event")
    .groupBy("event_type", "owner_status")
    .count()
    .orderBy("event_type", "owner_status")
)
