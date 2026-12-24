# Türkiye Internet Observatory

A streaming lakehouse that watches how Türkiye's networks are reached from the rest of the internet, and will show when they disappear.

> **Status: early development.** The message contract and tests exist. The collector is next. See the [roadmap](#roadmap).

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

## What the source looks like

Measured on 24 December 2026 in samples of about one minute; daily volume still has to be confirmed.

| Observation | Value |
|---|---:|
| Messages for Turkish address blocks | about 100 per second |
| Delay from event to receipt | about 3 seconds |
| Consecutive messages out of event-time order | about 20% |
| Share of messages from the two busiest networks | about 80% |

## Run the checks

Requires Python 3.11 or later.

```bash
git clone https://github.com/gokhanguler-dev/turkiye-internet-observatory.git
cd turkiye-internet-observatory
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
ruff check . && pytest
```

## Roadmap

- [x] Message contract with synthetic fixtures and CI
- [ ] Collector: reconnects, filters by address block, reports gaps
- [ ] Bronze and Silver with PySpark
- [ ] Gold star schema with SCD Type 2 and late-arriving data
- [ ] Data quality rules and quarantine
- [ ] Azure deployment with Bicep, cost tracked
- [ ] Dashboard and AI agent

## Data source

Routing data comes from the [RIPE Routing Information Service (RIS)](https://www.ripe.net/ris), a RIPE NCC service. Raw data is not redistributed here; test fixtures are synthetic. This project is not affiliated with the RIPE NCC.

## License

Code is released under the [MIT License](LICENSE). Source data keeps its own terms.
