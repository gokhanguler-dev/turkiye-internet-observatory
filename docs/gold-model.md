# Gold model

One fact table and five dimensions, built by `notebooks/04_gold.py`.

```mermaid
erDiagram
  dim_network ||--o{ fact_route_event : "owner"
  dim_network ||--o{ fact_route_event : "peer"
  dim_date ||--o{ fact_route_event : ""
  dim_time ||--o{ fact_route_event : ""
  dim_prefix ||--o{ fact_route_event : ""
  dim_collector ||--o{ fact_route_event : ""
  fact_route_event {
    bigint network_key FK
    bigint peer_network_key FK
    int date_key FK
    int time_key FK
    bigint prefix_key FK
    bigint collector_key FK
    string message_id
    string event_type
    timestamp event_time
    string peer_ip
  }
  dim_network {
    bigint network_key PK
    bigint asn
    string network_name
    string country
    timestamp valid_from
    timestamp valid_to
    boolean is_current
  }
  dim_date {
    int date_key PK
    date full_date
  }
  dim_time {
    int time_key PK
    int hour
  }
  dim_prefix {
    bigint prefix_key PK
    string prefix
    int ip_version
    int prefix_length
  }
  dim_collector {
    bigint collector_key PK
    string collector_name
    string location
  }
```

## Grain

One announcement or withdrawal of one address block, in one message, seen by one collector.
Unique on `collector + message_id + event_type + prefix`: no duplicates in 65,976 Silver rows.

The fact table has no measure. Reports count rows (a factless fact table).

## Decisions

| Decision | Reason |
|---|---|
| `dim_network` is SCD Type 2 | A report about a past event must show the name the network had then |
| `network_key = xxhash64(asn, valid_from)` | Repeatable without a counter; `valid_from` keeps it unique when a network returns to an old name |
| Facts join on `asn` and `valid_from <= event_time < valid_to` during loading | Joining on `is_current` would rewrite history; an open end avoids double matches |
| The first version of each network starts at 1900-01-01 | Events older than the first load must still find a row |
| `dim_network` is used twice, as owner and as peer | Role-playing dimension: both are networks |
| Withdrawals without a known owner get key `-1` | They stay visible in reports |
| `event_type` and `message_id` stay in the fact table | Two values only, and an identifier with no attributes |
| Date and hour are separate dimensions, in UTC | Both stay small; local time is a reporting concern |
| `peer_ip` stays in the fact table | It identifies an observer: 174 observers, but only 108 combinations of collector and network number. The outage rule counts observers |
