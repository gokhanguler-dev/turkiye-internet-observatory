# Architecture

Decisions, and the reasons for them.

## Layers

| Layer | Content | Rule |
|---|---|---|
| Bronze | Messages and reference files as received | Never changed; adds source and arrival time |
| Silver | One row per message, prefix and event type | Typed, deduplicated, only Türkiye's blocks |
| Gold | Facts and dimensions | The only layer reports read |

## Model

One fact table and five dimensions: [gold-model.md](gold-model.md).

## Findings that shape the design

1. **Key:** `id + prefix + event type` had no duplicates in the sample. Keys built from peer and time did.
2. **Withdrawals carry no path.** The owner must come from the last known announcement, so filtering is done by address block, not by network number.
3. **Events arrive out of order.** Within one load, Silver sorts them; late data across loads is not handled yet.
4. **Traffic is heavily skewed.** The network number is a poor partition key.
5. **The stream only carries changes.** Measuring visibility would need an initial state from a RIS table dump.

## Silver decisions

| Decision | Reason |
|---|---|
| Rows for blocks outside Türkiye are counted but not written | About 20% of rows; Bronze still has them |
| Announcements and withdrawals share one table with an `event_type` column | Same grain and nearly the same columns |
| A withdrawal without a known owner is written as `unknown`, not quarantined | The row is valid; only the earlier announcement is missing |

## Incremental loading

| Decision | Reason |
|---|---|
| Files are pushed to Databricks | Free Edition limits outbound internet access, and serverless compute is not meant for a connection that stays open |
| Auto Loader with `availableNow` | Loads what is waiting and stops; the checkpoint remembers which files were read |
| `route_owner_state` keeps the last owner per observer and block | A withdrawal may arrive in a later load than its announcement; rereading all of Silver would get slower every day |
| Silver is written before the state, and inserts only missing rows | A batch that runs twice changes nothing |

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
