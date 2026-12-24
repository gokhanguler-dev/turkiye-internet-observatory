# Türkiye Internet Observatory

A streaming lakehouse that watches how Türkiye's networks are reached from the rest of the internet, and will show when they disappear.

> **Status: early development.** The collector writes live messages to Bronze files, and the Silver logic has been rehearsed locally in DuckDB. The PySpark pipeline is next. See the [roadmap](#roadmap).

## The problem

When a network goes offline, the first public trace is often in BGP: other networks withdraw the routes that led to it. This project aims to turn that raw signal into answers:

- Which Turkish networks are unreachable right now, and since when?
- Which networks depend on a single upstream provider?
- Is an address block being announced by an unexpected network?

It does not measure internet speed, and it does not contain any user traffic.

## Planned architecture

```mermaid
flowchart LR
  A[RIPE RIS Live<br/>stream] --> C[Collector] --> B[Bronze<br/>raw]
  D[Network names, allocations, RPKI<br/>daily files] --> B
  B --> S[Silver<br/>clean, joined] --> G[Gold<br/>facts and dimensions]
  G --> P[Dashboard and AI agent]
```

Target platform: Azure (ADLS Gen2, Databricks, Delta Lake). Development starts locally at no cloud cost. Details: [docs/architecture.md](docs/architecture.md).

## What works today

| Part | What it does | Where |
|---|---|---|
| Message contract | Checks the shape of a RIS Live message | `src/observatory/contract.py` |
| Collector | Subscribes to 3 RIS collectors for about 2,300 Turkish address blocks, reconnects, records gaps | `src/observatory/collector.py` |
| Bronze files | Unchanged messages as compressed JSON lines, one file per five minutes | `src/observatory/bronze.py` |
| Silver rehearsal | Turns messages into clean rows, in DuckDB SQL | `sql/silver_rehearsal.sql` |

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

## What the source looks like

Measured in the same 10-minute recording. Rates change during the day; daily volume still has to be confirmed with a longer run.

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

## Rehearse the Silver step

After collecting some data, run from the repository root:

```bash
pip install -e ".[local]"
python -m observatory.prefixes
duckdb data/silver.duckdb < sql/silver_rehearsal.sql
```

The last query prints the row counts for your own recording. This is a small local rehearsal, not the production pipeline: it rebuilds everything on each run, has no quarantine, and does not treat recording gaps specially.

## Roadmap

- [x] Message contract with synthetic fixtures and CI
- [x] Collector: reconnects, filters by address block, reports gaps
- [x] Silver logic rehearsed in DuckDB on a 10-minute recording
- [ ] Bronze and Silver with PySpark
- [ ] Gold star schema with SCD Type 2 and late-arriving data
- [ ] Data quality rules and quarantine
- [ ] Azure deployment with Bicep, cost tracked
- [ ] Dashboard and AI agent

## Data source

Routing data comes from the [RIPE Routing Information Service (RIS)](https://www.ripe.net/ris), a RIPE NCC service. Raw data is not redistributed here; test fixtures are synthetic. This project is not affiliated with the RIPE NCC.

## License

Code is released under the [MIT License](LICENSE). Source data keeps its own terms.
