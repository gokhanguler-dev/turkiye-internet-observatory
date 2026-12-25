# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold star schema
# MAGIC
# MAGIC Builds five dimensions and `fact_route_event` from `silver_route_event_live`.
# MAGIC
# MAGIC **This is the first load.** Every table is overwritten, so running it again after
# MAGIC `dim_network` has collected history would delete that history. Later loads will use `MERGE`.

# COMMAND ----------

from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

SCHEMA = "workspace.internet_observatory"
LANDING = "/Volumes/workspace/internet_observatory/landing"

silver = spark.table(f"{SCHEMA}.silver_route_event_live")


def save(df, name):
    df.write.mode("overwrite").saveAsTable(f"{SCHEMA}.{name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_network (SCD Type 2)
# MAGIC One row per version of a network. The first version starts in 1900, so events older than
# MAGIC this load still find a row. Key `-1` is the unknown network.

# COMMAND ----------

PATTERN = r"^(\d+) (.*), ([A-Z]{2})$"

networks = (
    spark.read.text(f"{LANDING}/asn_names.txt")
    .where(F.col("value").rlike(PATTERN))
    .select(
        F.regexp_extract("value", PATTERN, 1).cast("bigint").alias("asn"),
        F.regexp_extract("value", PATTERN, 2).alias("network_name"),
        F.regexp_extract("value", PATTERN, 3).alias("country"),
    )
    .withColumn("valid_from", F.to_timestamp(F.lit("1900-01-01")))
    .withColumn("valid_to", F.lit(None).cast("timestamp"))
    .withColumn("is_current", F.lit(True))
    .withColumn("network_key", F.xxhash64("asn", "valid_from"))
)

unknown_network = spark.sql("""
    SELECT CAST(-1 AS BIGINT)      AS network_key,
           CAST(NULL AS BIGINT)    AS asn,
           'Unknown'               AS network_name,
           CAST(NULL AS STRING)    AS country,
           TIMESTAMP '1900-01-01'  AS valid_from,
           CAST(NULL AS TIMESTAMP) AS valid_to,
           true                    AS is_current
""")

save(unknown_network.unionByName(networks), "dim_network")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_date and dim_time
# MAGIC Both are in UTC. One row per day of 2026 and 2027, and one row per hour.

# COMMAND ----------

dim_date = spark.sql("""
    SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
           d                                       AS full_date,
           year(d)                                 AS year,
           quarter(d)                              AS quarter,
           month(d)                                AS month,
           weekofyear(d)                           AS week,
           weekday(d) + 1                          AS day_of_week
    FROM (SELECT explode(sequence(DATE '2026-01-01', DATE '2027-12-31')) AS d)
""")
save(dim_date, "dim_date")

dim_time = spark.range(24).select(
    F.col("id").cast("int").alias("time_key"),
    F.col("id").cast("int").alias("hour"),
)
save(dim_time, "dim_time")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_prefix and dim_collector

# COMMAND ----------

dim_prefix = (
    silver.select("prefix").distinct()
    .withColumn("prefix_key", F.xxhash64("prefix"))
    .withColumn("ip_version", F.when(F.col("prefix").contains(":"), 6).otherwise(4))
    .withColumn("prefix_length", F.substring_index("prefix", "/", -1).cast("int"))
    .select("prefix_key", "prefix", "ip_version", "prefix_length")
)
save(dim_prefix, "dim_prefix")

locations = spark.createDataFrame(
    [("rrc00", "Amsterdam"), ("rrc01", "London"), ("rrc03", "Amsterdam")],
    "code string, location string",
)

dim_collector = (
    silver.select(F.col("collector").alias("collector_name")).distinct()
    .withColumn("code", F.substring_index("collector_name", ".", 1))
    .join(locations, "code", "left")
    .withColumn("collector_key", F.xxhash64("collector_name"))
    .select("collector_key", "collector_name", "location")
)
save(dim_collector, "dim_collector")

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact_route_event
# MAGIC One announcement or withdrawal of one prefix, in one message, seen by one collector.
# MAGIC
# MAGIC The network is looked up twice, as owner and as peer. Each lookup picks the version that
# MAGIC was valid when the event happened, not the current one.

# COMMAND ----------

def add_network_key(events, asn_column, key_column):
    versions = spark.table(f"{SCHEMA}.dim_network").select(
        F.col("network_key").alias(key_column),
        F.col("asn").alias("version_asn"),
        F.col("valid_from").alias("version_from"),
        F.col("valid_to").alias("version_to"),
    )
    valid_at_event = (
        (F.col(asn_column) == F.col("version_asn"))
        & (F.col("event_time") >= F.col("version_from"))
        & (F.col("version_to").isNull() | (F.col("event_time") < F.col("version_to")))
    )
    return (
        events.join(versions, valid_at_event, "left")
        .withColumn(key_column, F.coalesce(F.col(key_column), F.lit(-1).cast("bigint")))
        .drop("version_asn", "version_from", "version_to")
    )


events = add_network_key(silver, "owner_asn", "network_key")
events = add_network_key(events, "peer_asn", "peer_network_key")

fact = events.select(
    "network_key",
    "peer_network_key",
    F.date_format("event_time", "yyyyMMdd").cast("int").alias("date_key"),
    F.hour("event_time").alias("time_key"),
    F.xxhash64("prefix").alias("prefix_key"),
    F.xxhash64("collector").alias("collector_key"),
    "message_id",
    "event_type",
    "event_time",
    "peer_ip",
)
save(fact, "fact_route_event")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks
# MAGIC The notebook stops here if a key is duplicated, a fact row has no dimension row,
# MAGIC or the fact table and Silver have different row counts.

# COMMAND ----------

fact = spark.table(f"{SCHEMA}.fact_route_event")

DIMENSIONS = {
    "dim_network": "network_key",
    "dim_date": "date_key",
    "dim_time": "time_key",
    "dim_prefix": "prefix_key",
    "dim_collector": "collector_key",
}

for table, key in DIMENSIONS.items():
    dim = spark.table(f"{SCHEMA}.{table}")
    rows = dim.count()
    assert rows == dim.select(key).distinct().count(), f"{table}: duplicate keys"
    assert fact.join(dim, key, "left_anti").count() == 0, f"{table}: fact rows without a match"
    print(f"{table:<18}{rows:>9,}")

peers = spark.table(f"{SCHEMA}.dim_network").select(
    F.col("network_key").alias("peer_network_key")
)
assert fact.join(peers, "peer_network_key", "left_anti").count() == 0, "peer without a match"

assert fact.count() == silver.count(), "fact and Silver row counts differ"
print(f"{'fact_route_event':<18}{fact.count():>9,}")

# COMMAND ----------

display(
    fact.agg(
        F.count_if(F.col("network_key") == -1).alias("unknown_owner"),
        F.count_if(F.col("peer_network_key") == -1).alias("unknown_peer"),
        F.countDistinct("collector_key", "peer_ip").alias("observers"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## First report: which networks have the most events?

# COMMAND ----------

display(spark.sql(f"""
    SELECT n.asn, n.network_name, n.country,
           count(*)                            AS events,
           count_if(f.event_type = 'withdraw') AS withdrawals
    FROM {SCHEMA}.fact_route_event f
    JOIN {SCHEMA}.dim_network n USING (network_key)
    GROUP BY n.asn, n.network_name, n.country
    ORDER BY events DESC
    LIMIT 10
"""))
