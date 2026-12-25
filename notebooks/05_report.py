# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Why do two networks produce most of the events?
# MAGIC
# MAGIC Reads only the Gold tables. An event is one announcement or withdrawal of one address
# MAGIC block. It measures **how often routes change**, not the size or traffic of a network.

# COMMAND ----------

import matplotlib.pyplot as plt
import pandas as pd

spark.conf.set("spark.sql.session.timeZone", "UTC")

SCHEMA = "workspace.internet_observatory"

# The ten-minute recording. A later one-minute test recording is left out.
END = "2026-12-24 15:11:00"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Many blocks, or a few blocks changing again and again?
# MAGIC `events_per_block` separates the two. Around 1 is calm.

# COMMAND ----------

profile = spark.sql(f"""
    SELECT n.asn,
           n.network_name,
           count(*)                                              AS events,
           round(100 * count(*) / sum(count(*)) OVER (), 1)      AS share_pct,
           count(DISTINCT f.prefix_key)                          AS blocks,
           round(count(*) / count(DISTINCT f.prefix_key), 1)     AS events_per_block,
           count(DISTINCT f.collector_key, f.peer_ip)            AS observers,
           count_if(f.event_type = 'withdraw')                   AS withdrawals
    FROM {SCHEMA}.fact_route_event f
    JOIN {SCHEMA}.dim_network n USING (network_key)
    WHERE f.network_key <> -1 AND f.event_time < '{END}'
    GROUP BY n.asn, n.network_name
    ORDER BY events DESC
    LIMIT 10
""")
display(profile)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. All at once, or all the time?

# COMMAND ----------

NETWORKS = {51559: "Netinternet", 203543: "TBTNET"}

per_minute = spark.sql(f"""
    SELECT date_format(f.event_time, 'yyyy-MM-dd HH:mm') AS minute,
           n.asn,
           count(*) AS events
    FROM {SCHEMA}.fact_route_event f
    JOIN {SCHEMA}.dim_network n USING (network_key)
    WHERE n.asn IN (51559, 203543) AND f.event_time < '{END}'
    GROUP BY ALL
""").toPandas()

# COMMAND ----------

def plot_per_minute(per_minute):
    table = per_minute.pivot(index="minute", columns="asn", values="events")
    table.index = pd.to_datetime(table.index)
    table = table.asfreq("min").fillna(0)  # a minute without events is a real zero

    fig, axes = plt.subplots(
        2, 1, figsize=(9, 5.4), sharex=True, sharey=True, facecolor="#ffffff"
    )
    labels = table.index.strftime("%H:%M")
    for ax, (asn, name) in zip(axes, NETWORKS.items()):
        values = table[asn]
        ax.bar(labels, values, width=0.6, color="#257de0", zorder=2)
        ax.set_title(f"{name} (AS{asn})", loc="left", fontsize=11, color="#191919")
        ax.set_facecolor("#ffffff")
        ax.grid(axis="y", color="#e6e6e6", linewidth=0.8, zorder=0)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.spines["bottom"].set_color("#bfbfbf")
        ax.tick_params(length=0, labelsize=9, colors="#666666")
        ax.yaxis.set_major_formatter(lambda value, _: f"{value:,.0f}")
        peak = int(values.to_numpy().argmax())
        ax.annotate(
            f"{values.iloc[peak]:,.0f}", (peak, values.iloc[peak]), xytext=(0, 3),
            textcoords="offset points", ha="center", fontsize=9, color="#191919",
        )
    axes[0].margins(y=0.12)
    axes[1].set_xlabel("Minute (UTC)", fontsize=9, color="#666666")
    fig.suptitle("Routing events per minute", x=0.01, ha="left", fontsize=13, color="#191919")
    fig.tight_layout()
    return fig


fig = plot_per_minute(per_minute)
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reading the result
# MAGIC
# MAGIC | Network | Pattern | What the data shows |
# MAGIC |---|---|---|
# MAGIC | Netinternet | **Burst** | Hundreds of blocks change together within a minute or two, then silence |
# MAGIC | TBTNET | **Flapping** | Two blocks are announced and withdrawn throughout the recording |
# MAGIC
# MAGIC **Limits:** this is one recording of about ten minutes. It shows what happened, not why.
# MAGIC The cause could be maintenance, a faulty link or a configuration change.
