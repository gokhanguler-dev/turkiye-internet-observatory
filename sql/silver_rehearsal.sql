-- Local rehearsal of the Bronze to Silver transformation in DuckDB.
-- Run from the repository root; see "Rehearse the Silver step" in the README.
INSTALL inet; LOAD inet;

-- Bronze: read the compressed files in place. Open files end in .open and are not matched.
CREATE OR REPLACE VIEW bronze AS
SELECT received_at, connection_id, unnest(payload.data)
FROM read_json('data/bronze/ris_live/**/*.jsonl.gz',
               format = 'newline_delimited', hive_partitioning = false,
               columns = {received_at: 'TIMESTAMPTZ', connection_id: 'VARCHAR',
                          payload: 'STRUCT(data STRUCT(
                              id VARCHAR, "timestamp" DOUBLE, host VARCHAR, peer VARCHAR,
                              peer_asn VARCHAR, "type" VARCHAR, path JSON[],
                              announcements STRUCT(next_hop VARCHAR, prefixes VARCHAR[])[],
                              withdrawals VARCHAR[]))'});

-- 1. One row per message, event type and address block.
CREATE OR REPLACE VIEW route_rows AS
SELECT * EXCLUDE (a), 'announce' AS event_type, unnest(a.prefixes) AS prefix
FROM (SELECT id, "timestamp", host, peer, peer_asn, path, unnest(announcements) AS a FROM bronze)
UNION ALL
SELECT id, "timestamp", host, peer, peer_asn, path,
       'withdraw' AS event_type, unnest(withdrawals) AS prefix
FROM bronze;

-- 2. Is the block inside one registered in Türkiye? INET also normalises IPv6 notation.
CREATE OR REPLACE TABLE tr_blocks AS
SELECT block::INET AS block
FROM read_csv('data/reference/tr_blocks.csv', header = true, all_varchar = true);

CREATE OR REPLACE TABLE prefix_country AS
WITH prefixes AS (SELECT DISTINCT prefix::INET AS prefix FROM route_rows)
SELECT p.prefix,
       EXISTS (SELECT 1 FROM tr_blocks t WHERE p.prefix <<= t.block) AS is_tr
FROM prefixes p;

-- 3. Keep Turkish blocks, convert types, remove duplicates.
--    A path can end in a set of networks instead of one. That is not a single owner: NULL.
CREATE OR REPLACE TABLE clean_rows AS
SELECT DISTINCT
       r.id AS message_id,
       to_timestamp(r."timestamp") AS event_time,
       r.host AS collector,
       r.peer AS peer_ip,
       r.peer_asn::BIGINT AS peer_asn,
       r.event_type,
       c.prefix,
       CASE WHEN r.event_type = 'announce' THEN TRY_CAST(r.path[-1] AS BIGINT) END AS path_origin
FROM route_rows r
JOIN prefix_country c ON c.prefix = r.prefix::INET
WHERE c.is_tr;

-- 4. A withdrawal has no path. Take the owner from the last earlier announcement
--    of the same block by the same observer. Within one timestamp, message ids follow
--    arrival order (true for every pair in our recordings).
CREATE OR REPLACE TABLE silver_route_event AS
SELECT *,
       CASE WHEN event_type = 'announce' THEN path_origin
            ELSE LAST_VALUE(path_origin IGNORE NULLS) OVER (
                   PARTITION BY collector, peer_ip, peer_asn, prefix
                   ORDER BY event_time, message_id
                   ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
       END AS owner_asn,
       CASE WHEN owner_asn IS NULL THEN 'unknown' ELSE 'known' END AS owner_status
FROM clean_rows;

-- Reconciliation: exploded = dropped + duplicates + written, and written = distinct_keys.
SELECT (SELECT count(*) FROM bronze) AS messages,
       (SELECT count(*) FROM route_rows) AS exploded,
       (SELECT count(*) FROM route_rows r JOIN prefix_country c ON c.prefix = r.prefix::INET
        WHERE NOT c.is_tr) AS dropped,
       (SELECT count(*) FROM route_rows r JOIN prefix_country c ON c.prefix = r.prefix::INET
        WHERE c.is_tr) - count(*) AS duplicates,
       count(*) AS written,
       count(DISTINCT (message_id, event_type, prefix)) AS distinct_keys,
       count(*) FILTER (WHERE owner_status = 'unknown') AS unknown_owner
FROM silver_route_event;
