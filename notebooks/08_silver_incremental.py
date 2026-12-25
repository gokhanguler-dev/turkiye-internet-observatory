# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Process only new messages in Silver
# MAGIC
# MAGIC `03_silver` rebuilds the whole table on every run. This notebook reads only the messages that
# MAGIC are new in `bronze_ris_live`.
# MAGIC
# MAGIC A withdrawal does not say who owns the block, and the announcement that does may have arrived
# MAGIC in an earlier run. A small table, `route_owner_state`, remembers the last owner. It has one row
# MAGIC per **observer and block**, because observers can see different owners.
# MAGIC
# MAGIC The first Silver table, `silver_route_event`, is not changed.

# COMMAND ----------

import ipaddress

from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

SCHEMA = "workspace.internet_observatory"
BRONZE = f"{SCHEMA}.bronze_ris_live"
SILVER = f"{SCHEMA}.silver_route_event_live"
STATE = f"{SCHEMA}.route_owner_state"
CHECKPOINT = "/Volumes/workspace/internet_observatory/checkpoints/silver_route_event_live"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER} (
        message_id STRING, event_time TIMESTAMP, collector STRING, peer_ip STRING,
        peer_asn BIGINT, event_type STRING, prefix STRING, path_origin BIGINT,
        owner_asn BIGINT, owner_status STRING
    )
""")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {STATE} (
        collector STRING, peer_ip STRING, peer_asn BIGINT, prefix STRING,
        owner_asn BIGINT, event_time TIMESTAMP, message_id STRING
    )
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. From message to clean rows
# MAGIC The same rules as `03_silver`: one row per block, standard spelling, only Türkiye's blocks.

# COMMAND ----------

MESSAGE = """
    payload STRUCT<data: STRUCT<
        id: STRING, `timestamp`: DOUBLE, host: STRING, peer: STRING, peer_asn: STRING,
        path: ARRAY<STRING>,
        announcements: ARRAY<STRUCT<prefixes: ARRAY<STRING>>>,
        withdrawals: ARRAY<STRING>
    >>
"""

tr_blocks = {
    row["block"]
    for row in spark.read.option("header", True)
    .csv("/Volumes/workspace/internet_observatory/landing/tr_blocks.csv")
    .collect()
}


@F.udf("string")
def turkish_block(prefix):
    """Return the block in standard spelling, or nothing when it is not in Türkiye's list."""
    network = ipaddress.ip_network(prefix)
    for length in range(network.prefixlen + 1):
        if str(network.supernet(new_prefix=length)) in tr_blocks:
            return str(network)
    return None


def clean_rows(bronze):
    data = bronze.select(F.from_json("raw_json", MESSAGE).alias("m")).select("m.payload.data.*")
    events = data.select(
        "*",
        F.explode(F.expr("""
            concat(
                transform(
                    flatten(transform(coalesce(announcements, array()), a -> a.prefixes)),
                    p -> named_struct('event_type', 'announce', 'prefix', p)
                ),
                transform(
                    coalesce(withdrawals, array()),
                    p -> named_struct('event_type', 'withdraw', 'prefix', p)
                )
            )
        """)).alias("event"),
    )
    return events.select(
        F.col("id").alias("message_id"),
        F.timestamp_seconds("timestamp").alias("event_time"),
        F.col("host").alias("collector"),
        F.col("peer").alias("peer_ip"),
        F.col("peer_asn").cast("bigint").alias("peer_asn"),
        F.col("event.event_type").alias("event_type"),
        turkish_block("event.prefix").alias("prefix"),
        F.expr("""
            CASE WHEN event.event_type = 'announce'
                 THEN try_cast(try_element_at(path, -1) AS BIGINT) END
        """).alias("path_origin"),
    ).where("prefix IS NOT NULL")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Find the owner, then remember it
# MAGIC For each batch of new rows:
# MAGIC
# MAGIC 1. Look for the owner in the same batch, then in `route_owner_state`
# MAGIC 2. Insert the rows that Silver does not have yet
# MAGIC 3. Update the state with the newest announcement
# MAGIC
# MAGIC Silver is written first. If the run stops in between, the batch runs again and
# MAGIC no row is written twice.

# COMMAND ----------

ADD_OWNER = f"""
    WITH in_batch AS (
        SELECT *,
               last_value(path_origin) IGNORE NULLS OVER (
                   PARTITION BY collector, peer_ip, peer_asn, prefix
                   ORDER BY event_time, message_id
                   ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
               ) AS origin_in_batch
        FROM new_rows
    ),
    with_owner AS (
        SELECT b.message_id, b.event_time, b.collector, b.peer_ip, b.peer_asn,
               b.event_type, b.prefix, b.path_origin,
               CASE WHEN b.event_type = 'announce' THEN b.path_origin
                    ELSE coalesce(b.origin_in_batch, s.owner_asn) END AS owner_asn
        FROM in_batch b
        LEFT JOIN {STATE} s
          ON s.collector = b.collector AND s.peer_ip = b.peer_ip
         AND s.peer_asn = b.peer_asn AND s.prefix = b.prefix
         AND (s.event_time < b.event_time
              OR (s.event_time = b.event_time AND s.message_id < b.message_id))
    )
    SELECT *, CASE WHEN owner_asn IS NULL THEN 'unknown' ELSE 'known' END AS owner_status
    FROM with_owner
"""

SAVE_SILVER = f"""
    MERGE INTO {SILVER} AS t
    USING ({ADD_OWNER}) AS s
       ON t.collector = s.collector AND t.message_id = s.message_id
      AND t.event_type = s.event_type AND t.prefix = s.prefix
    WHEN NOT MATCHED THEN
        INSERT (message_id, event_time, collector, peer_ip, peer_asn, event_type, prefix,
                path_origin, owner_asn, owner_status)
        VALUES (s.message_id, s.event_time, s.collector, s.peer_ip, s.peer_asn, s.event_type,
                s.prefix, s.path_origin, s.owner_asn, s.owner_status)
"""

SAVE_STATE = f"""
    MERGE INTO {STATE} AS t
    USING (
        SELECT collector, peer_ip, peer_asn, prefix, path_origin AS owner_asn,
               event_time, message_id
        FROM new_rows
        WHERE path_origin IS NOT NULL
        QUALIFY row_number() OVER (
            PARTITION BY collector, peer_ip, peer_asn, prefix
            ORDER BY event_time DESC, message_id DESC
        ) = 1
    ) AS s
       ON t.collector = s.collector AND t.peer_ip = s.peer_ip
      AND t.peer_asn = s.peer_asn AND t.prefix = s.prefix
    WHEN MATCHED AND (s.event_time > t.event_time
                      OR (s.event_time = t.event_time AND s.message_id > t.message_id)) THEN
        UPDATE SET owner_asn = s.owner_asn, event_time = s.event_time, message_id = s.message_id
    WHEN NOT MATCHED THEN
        INSERT (collector, peer_ip, peer_asn, prefix, owner_asn, event_time, message_id)
        VALUES (s.collector, s.peer_ip, s.peer_asn, s.prefix, s.owner_asn, s.event_time,
                s.message_id)
"""


def save_batch(new_rows, batch_id):
    session = new_rows.sparkSession
    (
        new_rows.dropDuplicates(["collector", "message_id", "event_type", "prefix"])
        .createOrReplaceTempView("new_rows")
    )
    session.sql(SAVE_SILVER)
    session.sql(SAVE_STATE)


def process_new_messages():
    query = (
        clean_rows(spark.readStream.table(BRONZE))
        .writeStream.foreachBatch(save_batch)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()


def run_and_report():
    before = spark.table(SILVER).count()
    process_new_messages()
    after = spark.table(SILVER).count()
    print(f"before {before:,}   new {after - before:,}   after {after:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. First run

# COMMAND ----------

run_and_report()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Run it again
# MAGIC No new messages, so no new rows.

# COMMAND ----------

run_and_report()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Does it match the full rebuild?

# COMMAND ----------

display(spark.sql(f"""
    SELECT event_type, owner_status, count(*) AS events
    FROM {SILVER} GROUP BY event_type, owner_status ORDER BY event_type, owner_status
"""))

# COMMAND ----------

COLUMNS = "collector, message_id, event_type, prefix, event_time, peer_ip, peer_asn, owner_asn"

different = spark.sql(f"""
    SELECT {COLUMNS} FROM {SCHEMA}.silver_route_event
    EXCEPT
    SELECT {COLUMNS} FROM {SILVER}
""").count()
print("rows of the first Silver table that differ:", different)
print("remembered owners:", f"{spark.table(STATE).count():,}")
