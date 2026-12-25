# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · SCD Type 2 with MERGE
# MAGIC
# MAGIC When a network changes its name or country, close the old row and open a new one.
# MAGIC
# MAGIC **Practice only.** The changes below are invented, so this notebook works on a copy,
# MAGIC `dim_network_practice`. It never writes to `dim_network`.

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")

SCHEMA = "workspace.internet_observatory"
PRACTICE = f"{SCHEMA}.dim_network_practice"

spark.sql(f"CREATE OR REPLACE TABLE {PRACTICE} AS SELECT * FROM {SCHEMA}.dim_network")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The incoming list
# MAGIC One network has a new name, one is new, and one has not changed.

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW incoming AS
    SELECT CAST(203543 AS BIGINT) AS asn, 'PRACTICE NEW NAME' AS network_name, 'TR' AS country
    UNION ALL
    SELECT CAST(4200000001 AS BIGINT), 'PRACTICE NEW NETWORK', 'TR'
    UNION ALL
    SELECT asn, network_name, country FROM {PRACTICE} WHERE asn = 9121 AND is_current
""")

CHANGE_TIME = "2026-12-24 15:05:00"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Find the changes
# MAGIC MERGE can do only one thing with each source row, but a changed network needs two: close
# MAGIC the old version and insert the new one. So a changed network is listed **twice**:
# MAGIC
# MAGIC - with `merge_asn` filled: it matches the current row, which gets closed
# MAGIC - with `merge_asn` empty: it matches nothing, so it is inserted
# MAGIC
# MAGIC The first version of a new network starts in 1900, as in `04_gold`.

# COMMAND ----------

def stage_changes(target, change_time):
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW staged_changes AS
        WITH changes AS (
            SELECT i.asn, i.network_name, i.country,
                   t.asn IS NULL AS is_new,
                   CASE WHEN t.asn IS NULL THEN TIMESTAMP '1900-01-01 00:00:00'
                        ELSE TIMESTAMP '{change_time}' END AS valid_from
            FROM incoming i
            LEFT JOIN {target} t ON t.asn = i.asn AND t.is_current
            WHERE t.asn IS NULL
               OR t.network_name IS DISTINCT FROM i.network_name
               OR t.country IS DISTINCT FROM i.country
        )
        SELECT asn AS merge_asn, asn, network_name, country, valid_from FROM changes
        UNION ALL
        SELECT NULL AS merge_asn, asn, network_name, country, valid_from FROM changes
        WHERE NOT is_new
    """)


stage_changes(PRACTICE, CHANGE_TIME)
display(spark.table("staged_changes"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. MERGE

# COMMAND ----------

def merge_changes(target):
    return spark.sql(f"""
        MERGE INTO {target} AS t
        USING staged_changes AS s
           ON t.asn = s.merge_asn AND t.is_current
        WHEN MATCHED THEN
            UPDATE SET valid_to = s.valid_from, is_current = false
        WHEN NOT MATCHED THEN
            INSERT (network_key, asn, network_name, country, valid_from, valid_to, is_current)
            VALUES (xxhash64(s.asn, s.valid_from), s.asn, s.network_name, s.country,
                    s.valid_from, NULL, true)
    """)


display(merge_changes(PRACTICE))

# COMMAND ----------

display(spark.sql(f"""
    SELECT asn, network_name, valid_from, valid_to, is_current
    FROM {PRACTICE}
    WHERE asn IN (203543, 4200000001, 9121)
    ORDER BY asn, valid_from
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Run it again
# MAGIC The same list must change nothing the second time.

# COMMAND ----------

stage_changes(PRACTICE, CHANGE_TIME)
assert spark.table("staged_changes").count() == 0, "a second run would change the table"

more_than_one = spark.sql(f"""
    SELECT asn FROM {PRACTICE} WHERE is_current AND asn IS NOT NULL
    GROUP BY asn HAVING count(*) > 1
""")
assert more_than_one.count() == 0, "a network has more than one current row"
print("rows:", spark.table(PRACTICE).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Each event finds the name of its own time

# COMMAND ----------

display(spark.sql(f"""
    SELECT n.network_name, count(*) AS events,
           min(s.event_time) AS first_event, max(s.event_time) AS last_event
    FROM {SCHEMA}.silver_route_event s
    JOIN {PRACTICE} n
      ON n.asn = s.owner_asn
     AND s.event_time >= n.valid_from
     AND (n.valid_to IS NULL OR s.event_time < n.valid_to)
    WHERE s.owner_asn = 203543
    GROUP BY n.network_name
    ORDER BY first_event
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Delta keeps its own history
# MAGIC Every write is a table version. Older versions can still be read for a while:
# MAGIC `SELECT * FROM table VERSION AS OF 0`.

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {PRACTICE}").select("version", "timestamp", "operation", "operationMetrics"))
