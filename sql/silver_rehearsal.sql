-- Local rehearsal of the Bronze to Silver transformation in DuckDB.
-- Run from the repository root; see "Rehearse the Silver step" in the README.
INSTALL inet; LOAD inet;

-- Bronze: read the compressed files in place. Open files end in .open and are not matched.
CREATE OR REPLACE VIEW bronze AS
SELECT received_at, connection_id, unnest(payload.data)
FROM read_json('data/bronze/ris_live/**/*.jsonl.gz',
               format = 'newline_delimited', hive_partitioning = false);

-- 1. One row per message, event type and address block.
CREATE OR REPLACE VIEW route_rows AS
SELECT id, 'announce' AS event_type, unnest(a.prefixes) AS prefix
FROM (SELECT id, unnest(announcements) AS a FROM bronze)
UNION ALL
SELECT id, 'withdraw' AS event_type, unnest(withdrawals) AS prefix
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
CREATE OR REPLACE TABLE clean_rows AS
SELECT DISTINCT
       r.id AS message_id,
       to_timestamp(b.timestamp) AS event_time,
       b.host AS collector,
       b.peer AS peer_ip,
       b.peer_asn::BIGINT AS peer_asn,
       r.event_type,
       c.prefix,
       CASE WHEN r.event_type = 'announce' THEN b.path[-1] END AS path_origin
FROM route_rows r
JOIN bronze b ON b.id = r.id
JOIN prefix_country c ON c.prefix = r.prefix::INET
WHERE c.is_tr;

-- 4. A withdrawal has no path. Take the owner from the last earlier announcement
--    of the same block by the same observer.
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

-- Reconciliation: exploded = dropped + written, and written = distinct_keys.
SELECT (SELECT count(*) FROM bronze) AS messages,
       (SELECT count(*) FROM route_rows) AS exploded,
       (SELECT count(*) FROM route_rows r JOIN prefix_country c ON c.prefix = r.prefix::INET
        WHERE NOT c.is_tr) AS dropped,
       count(*) AS written,
       count(DISTINCT (message_id, event_type, prefix)) AS distinct_keys,
       count(*) FILTER (WHERE owner_status = 'unknown') AS unknown_owner
FROM silver_route_event;
