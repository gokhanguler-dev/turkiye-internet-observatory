# Türkiye Internet Observatory

A small lakehouse that collects live internet routing messages about Türkiye's networks and turns them into a star schema, with PySpark and Delta Lake on Databricks.

> **Status: working, small scope.** The path from live messages to a report runs end to end on short recordings. Steps are started by hand; there is no schedule yet. See [what is not built](#what-is-not-built).

![Routing events per minute for two networks](docs/images/events-per-minute.png)

## The problem

Networks tell each other which address blocks they can reach, using a protocol called BGP. When a route changes or disappears, a message is sent. This project collects those messages for Türkiye's address blocks and asks: **which networks' routes change most, and how?**

It does not measure internet speed, it does not contain any user traffic, and a route change does not mean that users lost their connection.

## What the data showed

In a 10-minute recording on 24 December 2026, two networks produced 62% of all events. The totals look alike, but the behaviour does not:

| | Netinternet (AS51559) | TBTNET (AS203543) |
|---|---:|---:|
| Events | 17,420 | 17,145 |
| Address blocks | 664 | 2 |
| **Events per block** | **26** | **8,573** |
| Pattern | Short bursts across many blocks | Two blocks changing all the time |

All other networks together had 1.3 events per block. The data shows what happened, not why.

## Architecture

```mermaid
flowchart LR
  A[RIPE RIS Live<br/>WebSocket] --> C[Python collector] --> F[Compressed files]
  F -->|Databricks CLI| V[Volume]
  V -->|Auto Loader| B[Bronze<br/>unchanged messages]
  B -->|streaming MERGE| S[Silver<br/>one row per block]
  S --> G[Gold<br/>star schema]
  G --> R[Report]
```

Built on Databricks Free Edition. Decisions and reasons: [docs/architecture.md](docs/architecture.md). Star schema: [docs/gold-model.md](docs/gold-model.md).

## What it does

| Part | What it does | Where |
|---|---|---|
| Collector | Subscribes to 3 RIS collectors for about 2,300 Turkish address blocks, reconnects, records gaps | `src/observatory/collector.py` |
| Upload | Sends finished files to Databricks; a file is never sent twice or overwritten | `src/observatory/upload.py` |
| Bronze | Loads only new files with Auto Loader | `notebooks/07_auto_loader.py` |
| Silver | Processes only new messages; remembers the last owner of each block | `notebooks/08_silver_incremental.py` |
| Gold | One fact table and five dimensions, with key checks | `notebooks/04_gold.py` |
| Report | The two networks above | `notebooks/05_report.py` |
| SCD Type 2 | Closes the old version of a network and opens a new one with a single `MERGE`, tried on a copy with invented changes | `notebooks/06_scd2_merge.py` |

### From message to row

One BGP message can announce and withdraw many address blocks at once. Silver needs one row per block:

1. **Explode** each message into one row per block, marked `announce` or `withdraw`.
2. **Filter** out blocks not registered in Türkiye; messages carry foreign blocks too.
3. **Clean**: convert types and remove duplicates on `message id + event type + prefix`.
4. **Find the owner** of each withdrawn block. A withdrawal does not name it, so it comes from the last earlier announcement by the same observer. If there is none, the row is kept and marked `unknown`.

Result for a 10-minute recording on 24 December 2026:

| Step | Count |
|---|---:|
| Messages in Bronze | 16,059 |
| Rows after exploding | 69,490 |
| Dropped, not Turkish | 13,932 |
| **Rows in Silver** | **55,558** |
| Of these, withdrawals with unknown owner | 49 |

There were no duplicates, so exploded rows equal dropped plus written rows: nothing was lost on the way.

### How the incremental load was checked

A second, one-minute recording was added later. Both together give 17,999 messages and 65,976 Silver rows.

- Running Bronze or Silver again without new data adds **0 rows**.
- All 55,558 rows of the first full build are in the incremental table with the same owner: **0 differences**.
- `fact_route_event` has the same 65,976 rows as Silver, and every key has a dimension row.

## What the source looks like

Measured in the same 10-minute recording. Rates change during the day.

| Observation | Value |
|---|---:|
| Messages | about 27 per second |
| Observers (routers reporting to RIS) | 174 |
| Median delay from event to receipt | 3.6 seconds |
| Messages more than 20 seconds late | 13% (up to 176 seconds) |
| Consecutive messages out of event-time order | 16% |
| Share of Silver rows from the two busiest networks | 62% |

## Run the checks

Requires Python 3.11 or later.

```bash
git clone https://github.com/gokhanguler-dev/turkiye-internet-observatory.git
cd turkiye-internet-observatory
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
ruff check . && pytest
```

## Collect live data

```bash
python -m observatory.collector --minutes 10
```

Messages go to `data/bronze/ris_live/`, connection history and gaps to `data/bronze/session_log/`. Nothing in `data/` is committed.

## Run it on Databricks

Needs a Databricks workspace with a catalog named `workspace`, as in Free Edition, and the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/).

1. Sign in, and import the files in `notebooks/` into your workspace:

```bash
databricks auth login --profile internet-observatory
```

2. Run `01_setup`, then send the two reference files:

```bash
python -m observatory.prefixes
curl -o data/reference/asn_names.txt https://ftp.ripe.net/ripe/asnames/asn.txt
databricks fs cp data/reference/tr_blocks.csv dbfs:/Volumes/workspace/internet_observatory/landing/ --profile internet-observatory
databricks fs cp data/reference/asn_names.txt dbfs:/Volumes/workspace/internet_observatory/landing/ --profile internet-observatory
```

3. Send the collected messages. Repeat this after each recording:

```bash
python -m observatory.upload
```

4. Run `07_auto_loader`, `08_silver_incremental`, `04_gold`, `05_report`.

The numbers follow the order in which the notebooks were written. `02_bronze` and `03_silver` are the first full builds; the last cells of `07` and `08` compare against them, and can be skipped. `05_report` is set to the recording above: change `END` and the two network numbers for your own data.

The Silver rules were first tried locally in DuckDB: `sql/silver_rehearsal.sql`.

## What is not built

- A schedule that runs the steps by itself
- Incremental Gold: `04_gold` rebuilds its tables, so `dim_network` does not collect history yet
- Outage detection, data quality rules and quarantine
- Handling of a withdrawal that arrives after a newer announcement; its owner may stay `unknown`

## Data source

Routing data comes from the [RIPE Routing Information Service (RIS)](https://www.ripe.net/ris), a RIPE NCC service. Raw data is not redistributed here; test fixtures are synthetic. This project is not affiliated with the RIPE NCC.

## License

Code is released under the [MIT License](LICENSE). Source data keeps its own terms.
