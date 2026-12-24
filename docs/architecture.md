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

## Silver decisions

| Decision | Reason |
|---|---|
| Rows for blocks outside Türkiye are counted but not written | About 20% of rows; Bronze still has them |
| Announcements and withdrawals share one table with an `event_type` column | Same grain and nearly the same columns |
| A withdrawal without a known owner is written as `unknown`, not quarantined | The row is valid; only the earlier announcement is missing |

## Collector and Bronze

| Decision | Reason |
|---|---|
| Start with three RIS collectors: `rrc00`, `rrc01`, `rrc03` | Less data while the pipeline is new; more can be added with `--hosts` |
| Do not store the optional `raw` BGP copy | It roughly doubles the size and the parsed fields are enough for now |
| Write files, not Kafka or Event Hubs | One consumer and a low message rate; files can be reprocessed |
| Store the message text unchanged, with arrival time and connection id | Bronze must allow Silver to be rebuilt |
| New file every five minutes, `.open` suffix until complete | Readers never see a half-written file; a crash loses at most the last seconds |
| Record every gap in `session_log` | "We were not listening" must never look like "the network was down" |
| Subscribe to `RIS_PEER_STATE` | An observer losing its session is not an outage |
| Stop with an error when the disk refuses a write | Retrying the connection cannot help, and a partial file must not look complete |
| Keep unreadable messages and damaged files | Bronze never throws evidence away; Silver decides |

Gaps are recorded but not filled yet. The RIS archive can be used for that later.
