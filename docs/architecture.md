# Architecture

**Draft.** Decisions are recorded here as they are made.

## Layers

| Layer | Content | Rule |
|---|---|---|
| Bronze | Messages and reference files as received | Never changed; adds source and arrival time |
| Silver | One row per message, prefix and event type | Typed, deduplicated; bad rows go to quarantine |
| Gold | Facts and dimensions | The only layer dashboards and the agent read |

## Planned model

| Table | Grain or history |
|---|---|
| `fact_route_event` | One announcement or withdrawal of one prefix in one message |
| `fact_prefix_visibility` | One prefix per five-minute window |
| `fact_outage` | One outage, updated from start to end |
| `dim_network` | SCD Type 2: name and country of a network |
| `dim_prefix_origin` | SCD Type 2: which network originates a prefix |

## Findings that shape the design

1. **Key:** `id + prefix + event type` had no duplicates in the sample. Keys built from peer and time did.
2. **Withdrawals carry no path.** The owner must come from the last known announcement, so filtering is done by address block, not by network number.
3. **Events arrive out of order.** Silver needs watermarks and late-data handling.
4. **Traffic is heavily skewed.** The network number is a poor partition key.
5. **The stream only carries changes.** Visibility needs an initial state from a RIS table dump.
