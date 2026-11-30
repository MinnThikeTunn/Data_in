# DuckLake Medallion Architecture

**Scope:** end-to-end extraction architecture for the DuckLake package: source adapters, Bronze, Silver, the Quality Gate/Quarantine split, Gold marts, metadata/commit semantics, and the read path.

**Code location:** `src/gemini_ocr/ducklake/` (historically `src/ducklake/`; imports are currently being migrated — see the repository analysis).

**Status:** describes the implementation as committed, not the original design draft. Where implementation and `docs/designs/ducklake_medallion_prototype.md` differ, this document follows the code.

---

## 1. System Context

DuckLake is a local analytical layer over six independent ingestion services. It never imports or modifies their parser code. It pulls completed extraction outputs read-only.

```
Upstream services                       Persisted artifacts
─────────────────                       ───────────────────
gemini_ocr        ───────────────────►  logs/gemini_ocr_log.jsonl
telegram_parser   ───────────────────►  logs/telegram_parser_log.jsonl
database_parser   ───────────────────►  logs/database_parser_log.jsonl
youtube_parser    ───────────────────►  logs/youtube_parser_log.jsonl
survey_extractor  ───────────────────►  logs/survey_extractor_log.jsonl
telemetry         ───────────────────►  logs/telemetry.db (SQLite)
                                          logs/telemetry_parser_log.jsonl (truncated summary)
Optional manual landing zone      ────►  lakehouse/landing/<source>/*.json
```

The lakehouse is pull-based. An **Ingestion Batch** is the unit of work. It reads upstream artifacts, writes new Bronze records, rebuilds Silver from all committed Bronze, validates Silver, writes Gold, and commits a manifest. Readers follow the manifest; they never see a half-written batch.

### Design constraints

| Constraint | Consequence |
|---|---|
| Upstream packages must stay untouched | Adapters read logs/SQLite only; no parser hooks |
| One writer, many readers | OS file lock for writes; `:memory:` DuckDB for reads |
| Windows and POSIX | `msvcrt.locking` / `fcntl.flock`; Parquet instead of a shared `.duckdb` |
| Local prototype scale | Full-Bronze recomputation in DuckDB, not incremental CDC |
| Only one new dependency | `duckdb`; no dbt, Airflow, Docker, or Great Expectations |
| Auditability | Bronze is append-only; Quarantine preserves rejected rows and reasons |

---

## 2. Storage Layout

```
lakehouse/
├── landing/<source>/*.json              optional manual JSON drops
├── bronze/<source>/batch_<batch_id>.parquet
├── silver/v_<batch_id>/silver_<entity>.parquet
├── quarantine/<entity>/v_<batch_id>/quarantine.parquet
├── gold/v_<batch_id>/<mart>.parquet
├── ducklake.duckdb                      optional export
└── metadata/
    ├── latest_manifest.json             commit pointer
    ├── watermarks.json                  per-source record hashes
    ├── runs_history.jsonl               BatchRunReport history
    └── write.lock                       1-byte OS lock file
```

`batch_id` format: `YYYYmmdd_HHMMSS_<8 hex>`, matching `^[a-f0-9_-]+$`. Version directories use `v_<batch_id>`.

Each layer is a directory of immutable Parquet files. There is no mutable table. A "table" is the set of files referenced by the manifest for the current batch.

---

## 3. Batch Lifecycle

### 3.1 Sequence

```
POST /api/lakehouse/run   or   python scripts/run_lakehouse.py
        │
        ▼
[1] Validate sources, select adapters, decide export flag
        │
        ▼
[2] Acquire exclusive OS lock (non-blocking; fail with 409)
        │
        ▼
[3] Load latest_manifest.json + watermarks.json
    optional full_refresh: clear selected sources' watermarks/bronze
        │
        ▼
[4] BRONZE: each adapter reads upstream, dedupes within scan,
    drops unchanged hashes, writes batch_<batch_id>.parquet
        │
        ▼
[5] SILVER: one :memory: DuckDB session reads committed + staged Bronze,
    builds typed temp tables, dedupes by natural key
        │
        ▼
[6] QUALITY GATE: classify rule-bearing entities,
    write valid Silver Parquet + Quarantine Parquet
        │
        ▼
[7] GOLD: build 4 marts from validated Silver temp tables
        │
        ▼
[8] COMMIT: for each source
      BLOCKED → delete staged Bronze, do not advance watermarks
      healthy → advance watermarks, register Bronze file
    update Silver/Quarantine/mart pointers, status, counts
    write watermarks.json, then latest_manifest.json (atomic replace)
        │
        ▼
[9] Prune old versions (keep_last=2; quarantine keep 10)
[10] Optional .duckdb export
[11] Append BatchRunReport to runs_history.jsonl
        │
        ▼
Return BatchRunReport
```

### 3.2 Commit point

`latest_manifest.json` is the single commit point. Until `os.replace` publishes the new manifest:

- new Parquet files exist on disk but are unreferenced;
- readers still see the previous batch;
- watermarks are unchanged.

Watermarks are written **before** the manifest. If the process dies between the two writes, the manifest still points at the old batch while watermarks have advanced, so the next run may skip records that were never committed. This is the one non-atomic pair in the commit sequence; it is a known durability edge case, not a reader-visible inconsistency.

### 3.3 Blocked sources

If the Quality Gate blocks an entity, its source is marked blocked:

- the staged Bronze file for that source is deleted;
- the source's watermarks are not advanced;
- Silver pointers for that source's entities are not advanced;
- Gold marts depending on that source keep their previous pointer;
- Quarantine evidence is still committed;
- `gold_ingestion_overview` is still updated, because it has no single-source dependency.

Other healthy sources in the same batch commit normally.

### 3.4 Full refresh

`full_refresh=True`:

- clears selected sources from watermarks and `committed_bronze_batches`;
- deletes `bronze/<source>/`;
- if **all** sources are selected, also clears mart pointers, Silver versions, Quarantine pointers, and layer counts.

With a **subset** of sources, old Silver/Gold directories and pointers for other sources remain, so the result is a mixed-generation state. This is intentional for per-source refreshes but is not a full warehouse reset.

### 3.5 Crash behavior

- A crash before commit leaves unreferenced Bronze/Silver/Gold files. Readers ignore them, but they consume disk until manually removed or a later full refresh.
- Only blocked-source staged Bronze is explicitly deleted.
- Post-commit steps (pruning, `.duckdb` export, run-history append) can fail after data is committed. A run-history failure can surface as an API error even though the batch committed.

---

## 4. Bronze Layer

### 4.1 Purpose

Bronze preserves the upstream payload **unmodified** and wraps it in provenance metadata. It is append-only. It does not type, clean, or split domain entities; that is Silver's job.

### 4.2 Adapter contract

`adapters/base.py` defines:

```python
class SourceAdapter(Protocol):
    source_name: str
    def read_records(
        self, config: LakehouseConfig, batch_id: str, ingested_at: str
    ) -> list[BronzeEnvelope]: ...
```

The registry in `adapters/__init__.py` maps all six canonical source names to singleton adapters.

| Source | Artifact | Origin type | Record key |
|---|---|---|---|
| `gemini_ocr` | `logs/gemini_ocr_log.jsonl` | `jsonl` | `sha256(date, files, content)` |
| `telegram_parser` | `logs/telegram_parser_log.jsonl` | `jsonl` | `session_id`, else `sha256(chat_title, export_source, message_count)` |
| `database_parser` | `logs/database_parser_log.jsonl` | `jsonl` | `session_id`, else `sha256(database_name, export_source, total_rows)` |
| `youtube_parser` | `logs/youtube_parser_log.jsonl` | `jsonl` | `session_id`, else `channel_key\|scraped_at` |
| `survey_extractor` | `logs/survey_extractor_log.jsonl` | `jsonl` | `survey_id\|timestamp` |
| `telemetry` | `logs/telemetry.db` | `sqlite` | event `id`, else `sha256(event)` |

All adapters also read `lakehouse/landing/<source>/*.json` as `landing_json`.

### 4.3 Envelope schema

Every Bronze row has the same columns, regardless of source:

| Column | Type | Meaning |
|---|---|---|
| `_ingest_id` | VARCHAR | random UUID per row |
| `_batch_id` | VARCHAR | Ingestion Batch ID |
| `_ingested_at` | VARCHAR | UTC ISO timestamp of batch start |
| `_source_name` | VARCHAR | canonical source name |
| `_source_origin_type` | VARCHAR | `jsonl`, `sqlite`, or `landing_json` |
| `_source_file` | VARCHAR | filename or landing-relative path |
| `_record_key` | VARCHAR | business/natural key, or deterministic hash |
| `_payload_hash` | VARCHAR | SHA-256 of the canonical payload |
| `_is_test_artifact` | BOOLEAN | heuristic test/fixture marker |
| `payload_json` | VARCHAR | compact JSON of the original payload |

`payload_json` is the unmodified upstream object (after unwrapping a `data` wrapper where the CLI wrote one). `_payload_hash` is computed over the payload only, not over the envelope.

Canonical hashing:

```python
json.dumps(obj, sort_keys=True, ensure_ascii=False,
           separators=(",", ":"), default=str)
→ sha256(...).hexdigest()
```

### 4.4 Watermarks

`metadata/watermarks.json`:

```json
{
  "sources": {
    "gemini_ocr": { "<record_key>": "<payload_hash>", ... },
    "telemetry": { "<event_id>": "<payload_hash>", ... }
  }
}
```

Algorithm per source:

1. Load committed map (empty on full refresh).
2. Read all candidate envelopes.
3. Collapse duplicates within the scan: last occurrence per `_record_key` wins.
4. For each unique key:
   - same key + same hash as committed → `skipped_unchanged_count++`;
   - otherwise → stage it.
5. If any rows are staged, write one Parquet file.
6. Build a pending watermark map for the source.
7. Do **not** persist it until the Quality Gate and manifest commit succeed.

This detects in-place rewrites of JSONL logs (for example Telegram `attach-photos` rewriting media URLs) because the payload hash changes.

### 4.5 Write path

```
bronze/<source>/batch_<batch_id>.parquet.tmp
        │  DuckDB COPY ... (FORMAT PARQUET)
        ▼
os.replace(tmp, batch_<batch_id>.parquet)
```

An empty source writes no file. `SourceIngestSummary` records `scanned_count`, `ingested_count`, `skipped_unchanged_count`, and the relative Bronze file path.

### 4.6 Reading edge cases

- `iter_jsonl_records` copies the file bytes into memory before splitting lines, so a concurrent in-place rewrite cannot produce a torn read. Malformed lines are skipped with a warning.
- This avoids DuckDB's JSON object-size limit and tolerates a trailing partial line.
- Landing JSON accepts a single object or a top-level array. Adapters unwrap `data` where the CLI export shape requires it. Telemetry additionally unwraps `recent_events`.
- The telemetry adapter opens SQLite with `mode=ro`, calls `sqlite3.Connection.backup()` into `:memory:`, then reads `telemetry_events`. It never writes or locks the live database.
- `logs/telemetry_parser_log.jsonl` is deliberately **not** used for telemetry ingestion, to avoid the 150-row truncation and double counting.

### 4.7 Test-artifact tagging

Tagging is heuristic and hardcoded per adapter:

| Source | Test condition |
|---|---|
| OCR | `content == "Test OCR Prompt"` |
| Telegram | `export_source == "messages.html"` and `chat_title == "Min Thike Tun"` |
| Database | `export_source == "sales_database.sql"` |
| YouTube | `channel_name == "TechPulse Explains"` or `source == "sample_channel.html"` |
| Survey | `title == "API Test Survey"` or `file_name == "survey_test.csv"` |
| Telemetry | `site_id in {"upload_test", "test_site", "vercel_sample"}` |

Rows are tagged, never dropped. Gold domain marts include them; only `gold_ingestion_overview` surfaces the count. This is a known fragility: renaming a fixture silently changes the flag.

---

## 5. Silver Layer

### 5.1 Purpose

Silver turns raw payloads into typed, conformed, deduplicated **Entity Records**. It is a full rebuild from all committed Bronze files plus the current staged batch, inside a short-lived `:memory:` DuckDB session.

### 5.2 Build algorithm

```
for each source:
    read committed Bronze paths from manifest
  + staged batch path (if any)
        │
        ▼
_load_bronze_rows(): SELECT _batch_id, _ingested_at, _record_key,
                     _is_test_artifact, payload_json
                     FROM read_parquet([...])
                     → json.loads(payload_json) in Python
        │
        ▼
per-source Python projection into fixed tuple shapes
        │
        ▼
INSERT into typed TEMP tables (_raw_*)
        │
        ▼
CREATE OR REPLACE TEMP TABLE silver_<entity> AS
  SELECT <columns>
  FROM (SELECT *, ROW_NUMBER() OVER (
          PARTITION BY <natural key>
          ORDER BY _ingested_at DESC) AS _rn
        FROM _raw_<entity>)
  WHERE _rn = 1
```

Key properties:

- **Latest observation wins** per natural key, ordered by `_ingested_at DESC`.
- `_batch_id`, `_ingested_at`, and (where present) `_is_test_artifact` are carried into Silver.
- `TRY_CAST` is used for timestamps and dates; invalid values become `NULL` rather than failing the batch.
- Schemas are fixed in Python-created `TEMP` tables. Adding upstream fields requires a code change; there is no automatic schema evolution.
- Parsing is Python-side (`json.loads` + tuple building), then inserted into DuckDB. DuckDB performs dedupe and all later SQL.

### 5.3 Entity catalog

There are 16 Silver entities: 6 rule-bearing and 10 pass-through.

| Entity | Source | Natural key | Materialized | Gate |
|---|---|---|---|---|
| `ocr_extractions` | gemini_ocr | `(run_key, filename, image_index)` | yes | rules |
| `telegram_messages` | telegram_parser | `(chat_title, message_id)` | yes | rules |
| `telegram_service_notices` | telegram_parser | `(chat_title, message_id)` | yes | pass-through |
| `telegram_reactions` | telegram_parser | `(chat_title, message_id, emoji)` | yes | pass-through |
| `database_tables` | database_parser | `(database_name, table_name)` | yes | pass-through |
| `database_rows` | database_parser | `(database_name, table_name, _row_hash)` | yes | pass-through |
| `sales_customers` | database_parser | `customer_id` | yes | pass-through |
| `sales_orders` | database_parser | `COALESCE(order_id, '__null__' || rowid)` | yes | rules |
| `youtube_channels` | youtube_parser | `channel_key` | yes | pass-through |
| `youtube_videos` | youtube_parser | `video_id` | yes | rules |
| `surveys` | survey_extractor | `survey_id` | yes | pass-through |
| `survey_questions` | survey_extractor | `(survey_id, question_id)` | yes | pass-through |
| `survey_responses` | survey_extractor | `(survey_id, response_id)` | yes | pass-through |
| `survey_answers` | survey_extractor | `(survey_id, response_id, question_id)` | yes | pass-through |
| `survey_runs` | survey_extractor | `(survey_id)` | **no** | rules, quarantine-only |
| `telemetry_events` | telemetry | `(site_id, timestamp_ms, path, method, visitor_hash, session_id, status_code, latency_ms)` | yes | rules |

`survey_runs` is an audit entity: it is evaluated and can be quarantined, but no `silver_survey_runs.parquet` is written. It is nevertheless listed in `ALLOWED_SILVER_ENTITIES`, so the Silver preview endpoint returns an empty page for it.

### 5.4 Schemas

#### OCR

```
silver_ocr_extractions
  run_key VARCHAR
  filename VARCHAR              -- basename only
  image_index INTEGER
  text VARCHAR
  language VARCHAR
  confidence DOUBLE             -- missing → 1.0; unparseable → -1.0
  error_message VARCHAR
  processed_at TIMESTAMPTZ
  _batch_id VARCHAR
  _ingested_at TIMESTAMPTZ
  _is_test_artifact BOOLEAN
```

One upstream OCR run expands into one row per `respond[]` item. `filename` is normalized with `Path(name).name` so Windows paths and repeated batches collapse correctly.

#### Telegram

```
silver_telegram_service_notices
  chat_title, message_id, notice_date_text, notice_text,
  _batch_id, _ingested_at, _is_test_artifact

silver_telegram_messages
  chat_title, message_id, from_name, message_ts, reply_to_message_id,
  forwarded_from, text, has_media, media_type, media_path, reaction_count,
  _batch_id, _ingested_at, _is_test_artifact

silver_telegram_reactions
  chat_title, message_id, emoji, reaction_count, users_json,
  _batch_id, _ingested_at
```

`type == "service"` rows are split into notices before message rules run. Empty `text` is allowed for media messages. `users_json` preserves the reaction user list as JSON text. Reactions do not carry `_is_test_artifact`.

#### Database (hybrid model)

```
silver_database_tables
  database_name, table_name, format, row_count, columns_json,
  _batch_id, _ingested_at, _is_test_artifact

silver_database_rows
  database_name, table_name, _row_hash, row_payload_json,
  _batch_id, _ingested_at, _is_test_artifact

silver_sales_customers          -- conditional projection
  customer_id, customer_name, segment, email, city,
  _batch_id, _ingested_at, _is_test_artifact

silver_sales_orders             -- conditional projection
  order_id, customer_id, order_date, total_amount,
  _batch_id, _ingested_at, _is_test_artifact
```

Generic table metadata and row JSON are always preserved. Conformed sales entities are projected only when rows match:

- `customers` with `customer_id`;
- `sales_table`, `sales`, or `orders` with `order_id` and `total_amount`/`order_amount`.

`customer_name` falls back from `name` to `customer_name`; `segment` defaults to `unknown`; `total_amount` falls back to `order_amount`.

The null-order-ID dedupe key deliberately preserves multiple null-ID orders so each can be quarantined independently instead of collapsing into one row.

#### YouTube

```
silver_youtube_channels
  channel_key, channel_id, channel_name, handle, subscriber_count,
  total_videos_count, is_verified, custom_url, scraped_at,
  _batch_id, _ingested_at, _is_test_artifact

silver_youtube_videos
  video_id, channel_key, title, url, duration_seconds, view_count,
  published_time_text, is_short, thumbnail_url,
  _batch_id, _ingested_at, _is_test_artifact
```

`channel_key = channel_id or handle or channel_name`. Null duration and null view count are permitted (Shorts, premieres).

#### Survey (EAV model)

```
silver_surveys
  survey_id, title, file_name, created_at, total_questions,
  total_responses, valid_responses, invalid_responses,
  _batch_id, _ingested_at, _is_test_artifact

silver_survey_questions
  survey_id, question_id, column_index, question_text, field_type,
  detected_options_json, _batch_id, _ingested_at

silver_survey_responses
  survey_id, response_id, row_number, submitted_at, email,
  _batch_id, _ingested_at

silver_survey_answers
  survey_id, response_id, question_id, answer_text, answer_list_json,
  _batch_id, _ingested_at
```

Answers are normalized to long-form EAV rows. List answers are stored both as a joined `answer_text` and as `answer_list_json`. Only `silver_surveys` carries the test flag; child tables do not.

#### Telemetry

```
silver_telemetry_events
  event_id, site_id, source_mode, event_ts, timestamp_ms,
  visitor_hash, session_id, path, method, status_code, latency_ms,
  duration_seconds, referrer_domain, country_code, browser, os,
  device_type, _batch_id, _ingested_at, _is_test_artifact
```

The composite dedupe key intentionally collapses duplicate UUID re-uploads while preserving events that differ in status or latency.

### 5.5 What Silver does not do

- It does not quarantine; it only produces candidate tables.
- It does not write Parquet; `quality.py` owns all Silver materialization.
- It does not enforce schema contracts; fixed tuple insertion fails the batch if a payload shape is unexpected.
- It does not filter test artifacts.

---

## 6. Quality Gate and Quarantine

### 6.1 Contract

`QualityGate` is a protocol. The only implementation is `DuckDBSQLQualityGate`, which runs in the same `:memory:` DuckDB session immediately after Silver.

```python
evaluate_and_materialize(
    conn, batch_id, evaluated_at, silver_out_dir, quarantine_root
) -> (
    QualityGateResult,
    silver_paths,        # entity -> parquet path
    quarantine_paths,    # entity -> parquet path
    silver_counts,       # entity -> valid row count
    quarantine_counts,   # entity -> rejected row count
)
```

### 6.2 Rules

Each rule is a declarative SQL predicate. A row is quarantined if **any** predicate matches. The first matching rule supplies `_rule_id` and `_failure_reason`.

| Entity | Rule ID | Predicate | Reason |
|---|---|---|---|
| `ocr_extractions` | `OCR_ITEM_ERROR` | `error_message IS NOT NULL AND trim(error_message) <> ''` | OCR returned an error item |
| `ocr_extractions` | `OCR_CONFIDENCE_RANGE` | `confidence IS NULL OR confidence < 0 OR confidence > 1` | confidence outside `[0,1]` |
| `telegram_messages` | `TG_INVALID_DATE` | `message_ts IS NULL` | timestamp unparseable |
| `telegram_messages` | `TG_NEGATIVE_REACTIONS` | `reaction_count IS NULL OR reaction_count < 0` | negative reaction count |
| `sales_orders` | `DB_NULL_ORDER_ID` | `order_id IS NULL OR trim(order_id) = ''` | missing order ID |
| `sales_orders` | `DB_NON_POSITIVE_AMOUNT` | `total_amount IS NULL OR total_amount <= 0` | non-positive amount |
| `youtube_videos` | `YT_NEGATIVE_DURATION` | `duration_seconds < 0` | negative duration |
| `youtube_videos` | `YT_NEGATIVE_VIEWS` | `view_count < 0` | negative views |
| `survey_runs` | `SURVEY_TRUNCATED_RUN` | `captured_responses < valid_responses` | captured fewer responses than metadata claims |
| `telemetry_events` | `TELEMETRY_INVALID_STATUS` | `status_code IS NULL OR status_code < 100 OR status_code > 599` | invalid HTTP status |
| `telemetry_events` | `TELEMETRY_NEGATIVE_LATENCY` | `latency_ms IS NULL OR latency_ms < 0` | invalid latency |

`NULL` handling is deliberate: missing confidence, reaction count, status, or latency is treated as invalid for those entities.

### 6.3 Classification

For each rule-bearing entity:

```sql
CREATE OR REPLACE TEMP TABLE _classified_<entity> AS
SELECT *,
  CASE WHEN <pred1> THEN '<rule1>'
       WHEN <pred2> THEN '<rule2>' ... END AS _q_rule_id,
  CASE WHEN <pred1> THEN '<reason1>'
       WHEN <pred2> THEN '<reason2>' ... END AS _q_reason
FROM <silver_table>;
```

Then:

- `pre_count` = all rows;
- `q_count` = rows with non-null `_q_rule_id`;
- `valid_count = pre_count - q_count`;
- if `q_count > 0`, write Quarantine;
- if not quarantine-only, write validated Silver with `_q_rule_id`/`_q_reason` excluded;
- replace the temp table with the clean rows so Gold reads only validated data.

### 6.4 Quarantine schema

```
_batch_id VARCHAR
_rule_id VARCHAR
_failure_reason VARCHAR
_quarantined_at VARCHAR
raw_payload_json JSON        -- full Silver row via to_json(struct_pack(...))
```

Path: `quarantine/<entity>/v_<batch_id>/quarantine.parquet`. A file is written only when at least one row fails.

### 6.5 Entity status

| Condition | Status | Message |
|---|---|---|
| conditional entity, `pre_count == 0` | `PASSED` | "Conditional schema absent; 0 rows passed" |
| `pre_count > 0` and `valid_count == 0` | `BLOCKED` | "All N rows failed Quality Gate rules" |
| `q_count > 0` | `PASSED_WITH_QUARANTINE` | "N row(s) routed to Quarantine; M valid" |
| otherwise | `PASSED` | "All N row(s) passed" |

Overall status precedence:

```
any BLOCKED → BLOCKED
else any PASSED_WITH_QUARANTINE → PASSED_WITH_QUARANTINE
else PASSED
```

`QualityGateResult` carries `entity_statuses`, a `checks` list (one per rule-bearing entity, `_rule_id` = comma-joined rule IDs), and `total_quarantined`.

### 6.6 Pass-through entities

The 10 pass-through entities are copied directly to Silver Parquet with `COPY`, including zero-row typed files. They have no row-level rules and never block a batch. Their counts are recorded in `silver_counts`.

### 6.7 Blocked semantics

A blocked entity blocks its **source**, not the whole batch:

- staged Bronze for that source is deleted;
- watermarks do not advance;
- Silver pointers for that source do not advance;
- dependent Gold marts keep their prior pointer;
- Quarantine is committed;
- other sources continue.

This preserves the last healthy Gold snapshot for the affected domain while allowing unrelated data to advance.

---

## 7. Gold Layer

Gold is built from validated Silver temp tables in the same DuckDB session. All four marts are written every batch, even if empty.

### 7.1 Mart catalog

| Mart | Grain | Source |
|---|---|---|
| `gold_ingestion_overview` | one row per source | Bronze counts + representative Silver entity |
| `gold_sales_kpi_mart` | order date × customer segment | `silver_sales_orders` + `silver_sales_customers` |
| `gold_telegram_engagement_mart` | chat × sender | `silver_telegram_messages` |
| `gold_web_traffic_mart` | date × site | `silver_telemetry_events` |

### 7.2 `gold_ingestion_overview`

```
source_name VARCHAR
bronze_records BIGINT
silver_entities BIGINT
quarantined_records BIGINT
test_artifact_records BIGINT
quality_status VARCHAR
latest_ingested_at TIMESTAMPTZ
```

For each of the six sources:

- `bronze_records`: committed Bronze rows plus the current staged file, excluding a blocked source's staged file;
- `silver_entities`: count of **one representative entity** per source;
- `quarantined_records`: count for that source's quarantine entity;
- `test_artifact_records`: `COUNT(*) WHERE _is_test_artifact = TRUE` in the representative table;
- `quality_status`: status of that source's rule-bearing entity;
- `latest_ingested_at`: `MAX(_ingested_at)` in the representative table.

Representative map:

| Source | Silver entity | Quarantine entity |
|---|---|---|
| `gemini_ocr` | `ocr_extractions` | `ocr_extractions` |
| `telegram_parser` | `telegram_messages` | `telegram_messages` |
| `database_parser` | `database_rows` | `sales_orders` |
| `youtube_parser` | `youtube_videos` | `youtube_videos` |
| `survey_extractor` | `surveys` | `survey_runs` |
| `telemetry` | `telemetry_events` | `telemetry_events` |

Consequences:

- `silver_entities` is not a total across all entities. For `database_parser`, it counts only `database_rows`, not tables/customers/orders.
- `test_artifact_records` misses child entities such as Telegram reactions or survey answers.
- `latest_ingested_at` is the ingestion time of the representative table, not the upstream event time.

### 7.3 `gold_sales_kpi_mart`

```sql
SELECT
  o.order_date,
  COALESCE(c.segment, 'unknown') AS segment,
  COUNT(*)::BIGINT AS order_count,
  ROUND(SUM(o.total_amount), 2)::DOUBLE AS gross_revenue,
  ROUND(AVG(o.total_amount), 2)::DOUBLE AS avg_order_value
FROM silver_sales_orders o
LEFT JOIN silver_sales_customers c ON o.customer_id = c.customer_id
GROUP BY o.order_date, COALESCE(c.segment, 'unknown')
ORDER BY o.order_date DESC, gross_revenue DESC
```

No date filter and no test-artifact filter. Missing customers or segments become `unknown`. Null `order_date` is allowed and forms its own group.

### 7.4 `gold_telegram_engagement_mart`

```sql
SELECT
  chat_title,
  COALESCE(NULLIF(from_name, ''), 'Unknown') AS sender_name,
  COUNT(*)::BIGINT AS message_count,
  COUNT(*) FILTER (WHERE reply_to_message_id IS NOT NULL)::BIGINT AS reply_count,
  COUNT(*) FILTER (WHERE has_media)::BIGINT AS media_count,
  COALESCE(SUM(reaction_count), 0)::BIGINT AS total_reactions
FROM silver_telegram_messages
GROUP BY chat_title, COALESCE(NULLIF(from_name, ''), 'Unknown')
ORDER BY message_count DESC
```

Service notices are excluded because they live in a separate Silver table. Empty sender names become `Unknown`.

### 7.5 `gold_web_traffic_mart`

```sql
SELECT
  CAST(event_ts AS DATE) AS traffic_date,
  site_id,
  COUNT(*)::BIGINT AS pageviews,
  COUNT(DISTINCT visitor_hash)::BIGINT AS unique_visitors,
  COUNT(DISTINCT session_id)::BIGINT AS sessions,
  ROUND(quantile_cont(latency_ms, 0.50)
        FILTER (WHERE source_mode != 'beacon'), 2)::DOUBLE AS p50_latency_ms,
  ROUND(quantile_cont(latency_ms, 0.95)
        FILTER (WHERE source_mode != 'beacon'), 2)::DOUBLE AS p95_latency_ms,
  ROUND(100.0 * COUNT(*) FILTER (WHERE status_code >= 400)
        / NULLIF(COUNT(*), 0), 2)::DOUBLE AS error_rate_pct
FROM silver_telemetry_events
GROUP BY CAST(event_ts AS DATE), site_id
ORDER BY traffic_date DESC, pageviews DESC
```

Client beacons are excluded from latency percentiles because their latency is zero by construction. Beacons still count toward pageviews, visitors, sessions, and error rate.

### 7.6 Blocked-mart behavior

`service.py` maps marts to dependencies:

| Mart | Dependency |
|---|---|
| `gold_ingestion_overview` | none |
| `gold_sales_kpi_mart` | `database_parser` |
| `gold_telegram_engagement_mart` | `telegram_parser` |
| `gold_web_traffic_mart` | `telemetry` |

If a dependency is blocked, that mart's manifest pointer is not updated. The previous verified Parquet remains readable. The overview is always updated.

### 7.7 Test-artifact policy

All validated Silver rows flow into domain marts, including tagged test artifacts. The design deliberately avoids filtering them so a fresh repository with only sample/test logs still shows populated marts. `gold_ingestion_overview.test_artifact_records` is the only place the flag is surfaced.

---

## 8. Metadata and State

### 8.1 `latest_manifest.json`

```json
{
  "schema_version": 1,
  "latest_batch_id": "20261128_051510_aaf601e9",
  "latest_status": "PASSED_WITH_QUARANTINE",
  "updated_at": "2026-11-28T05:15:15.801360+00:00",
  "committed_bronze_batches": {
    "gemini_ocr": ["bronze/gemini_ocr/batch_...parquet"]
  },
  "silver_versions": {
    "ocr_extractions": "v_20261128_051510_aaf601e9"
  },
  "quarantine_batches": {
    "survey_runs": ["quarantine/survey_runs/v_.../quarantine.parquet"]
  },
  "marts": {
    "gold_ingestion_overview": {
      "mart_name": "gold_ingestion_overview",
      "batch_id": "20261128_051510_aaf601e9",
      "parquet_path": "gold/v_.../gold_ingestion_overview.parquet",
      "row_count": 6,
      "updated_at": "2026-11-28T05:15:15.801360+00:00"
    }
  },
  "layer_counts": {
    "bronze_by_source": {},
    "silver_by_entity": {},
    "quarantine_by_entity": {},
    "gold_by_mart": {}
  }
}
```

The manifest is written to a temp file and published with `os.replace`. It is the authoritative pointer for every reader.

### 8.2 `watermarks.json`

Per-source map of `record_key → payload_hash`. Advanced only for healthy sources after the gate. This is the incremental-ingestion state.

### 8.3 `runs_history.jsonl`

One `BatchRunReport` per committed batch, appended after the commit:

```
batch_id, started_at, completed_at, full_refresh, overall_status,
sources[], quality{entity_statuses, checks[], total_quarantined},
layer_counts, exported_duckdb_path, warnings[]
```

Malformed lines are skipped on read. The API returns newest first.

### 8.4 Write lock

`metadata/write.lock` is a 1-byte file:

- Windows: `msvcrt.locking(fd, LK_NBLCK, 1)`;
- POSIX: `fcntl.flock(fd, LOCK_EX | LOCK_NB)`;
- failure raises `LakehouseLockError`, mapped to HTTP 409.

The lock is advisory and only protects writers. Readers never lock.

### 8.5 Retention

`_prune_old_versions` after commit:

- Silver and Gold: keep the newest `keep_last` (default 2) `v_*` directories, skipping any pinned by the manifest;
- Quarantine: keep `max(keep_last, 10)` directories per entity;
- `PermissionError` on Windows is swallowed.

Bronze is not pruned. Every batch's Bronze file remains, which is why Silver rebuild cost grows over time.

### 8.6 Optional `.duckdb` export

When enabled, `export_duckdb_snapshot`:

1. writes to `ducklake.duckdb.tmp`;
2. creates schemas `silver`, `quarantine`, `gold`;
3. materializes every committed Silver file, every committed Quarantine batch, and every mart;
4. atomically replaces `ducklake.duckdb`;
5. on `PermissionError` (file locked), returns a warning instead of failing the batch.

The snapshot is a convenience for BI tools, not the source of truth.

---

## 9. Read Path

`frontend/lakehouse_routes.py` exposes:

| Route | Behavior |
|---|---|
| `POST /api/lakehouse/run` | Runs `run_batch` in `asyncio.to_thread`; 409 on lock |
| `GET /api/lakehouse/status` | Returns `ManifestState` |
| `GET /api/lakehouse/runs` | Paginated `BatchRunReport` history |
| `GET /api/lakehouse/quarantine` | Paginated Quarantine rows, filtered by allowlisted entity and regex-validated batch ID |
| `GET /api/lakehouse/marts/{mart_name}` | Paginated mart preview, allowlisted name |
| `GET /api/lakehouse/silver/{entity}` | Paginated Silver preview, allowlisted entity |

All read handlers:

- use a short-lived `:memory:` DuckDB connection;
- escape file paths;
- cap `limit` at 200;
- expose no arbitrary SQL.

Known read-path quirks:

- `_query_parquet_page` uses `SELECT * ... LIMIT ? OFFSET ?` without `ORDER BY`, so page boundaries are not stable.
- `get_silver_preview` assumes `silver/<version>/silver_<entity>.parquet`; `survey_runs` has no such file.
- `get_status` silently returns an empty `ManifestState` if the manifest is corrupt.
- `list_runs` loads the whole history file before slicing.

---

## 10. Worked Example

A real run over the repository's `logs/` produced:

```
Batch 20261128_051510_aaf601e9
Status PASSED_WITH_QUARANTINE

Bronze
  gemini_ocr         14
  telegram_parser    26
  database_parser    13
  youtube_parser     13
  survey_extractor   14
  telemetry         603
  total             683

Silver (after expansion/dedupe)
  ocr_extractions              16
  telegram_messages            34
  telegram_service_notices      3
  telegram_reactions            2
  database_tables               2
  database_rows                 9
  sales_customers               4
  sales_orders                  5
  youtube_channels              1
  youtube_videos                3
  surveys                      14
  survey_questions            102
  survey_responses             83
  survey_answers              592
  telemetry_events            303

Quarantine
  survey_runs                   2   (SURVEY_TRUNCATED_RUN)

Gold
  gold_ingestion_overview       6
  gold_sales_kpi_mart           5
  gold_telegram_engagement_mart 2
  gold_web_traffic_mart         6
```

Notes:

- Bronze counts are payloads, not rows. One Telegram export contains 34 messages and 3 notices; one survey contains 102 questions and 592 answers.
- Telemetry drops from 603 Bronze events to 303 Silver events because the composite dedupe key collapses duplicate uploads.
- The only quarantine is the survey audit rule; all other entities pass.
- `gold_ingestion_overview.silver_entities` reports 9 for `database_parser`, not the sum of tables, rows, customers, and orders.

---

## 11. Invariants and Guarantees

1. **Bronze is append-only and lossless.** The payload is stored verbatim; the envelope adds provenance.
2. **Re-scanning is idempotent.** Unchanged `(record_key, payload_hash)` pairs are skipped.
3. **Silver is deterministic.** Given the same committed Bronze set, the same Silver tables are produced.
4. **One row per natural key.** Latest `_ingested_at` wins; no duplicate entities in Silver.
5. **Gold reads only validated Silver.** Rule-bearing temp tables are replaced by clean rows before Gold runs.
6. **The manifest is the commit point.** Readers never observe a partial batch.
7. **Watermarks advance only on commit.** A blocked or failed source is re-read next time.
8. **A blocked source cannot corrupt healthy marts.** Its staged Bronze is removed and dependent pointers are frozen.
9. **Exactly one writer.** The OS lock serializes batches across processes.
10. **Upstream is read-only.** No parser, log, or SQLite database is modified.
11. **No arbitrary SQL.** Mart and entity names are allowlisted; pagination is parameterized.
12. **Quarantine preserves evidence.** Rejected rows keep their rule, reason, timestamp, and full payload.

---

## 12. Known Limitations

### Scale

- **Full replay.** Every batch rebuilds Silver from all committed Bronze. Cost grows with total history, not with new data.
- **Python materialization.** `_load_bronze_rows` and per-source tuple lists hold all rows in Python memory before DuckDB sees them. The DuckDB `memory_limit` does not bound Python heap.
- **Bronze never pruned.** The replay input grows without bound.
- **Single synchronous run.** No queue, no async job state, no partial retry.

### Semantics

- **Overview uses representative entities.** `silver_entities` and `test_artifact_records` undercount multi-entity sources.
- **Overview is always committed.** A blocked batch still updates `gold_ingestion_overview` with the blocked status and adjusted Bronze counts.
- **Subset full refresh is not a warehouse reset.** Other sources' Silver/Gold pointers remain.
- **`survey_runs` is allowlisted but not materialized.** Silver preview returns empty for it.
- **Fixed schemas.** New upstream fields require code changes.
- **Hardcoded test heuristics.** Fixture renaming changes artifact tagging.
- **Test artifacts flow into domain marts.** Intentional, but means KPI marts include pytest data unless logs are cleaned.

### Reliability

- **Post-commit failures.** Pruning, export, or run-history append can fail after the manifest is committed.
- **Watermark/manifest split.** Watermarks are written before the manifest; a crash between them can skip uncommitted records on the next run.
- **Uncommitted files accumulate.** Aborted batches leave unreferenced Parquet directories.
- **Unstable pagination.** No `ORDER BY` in the page query.
- **Corrupt manifest is silent.** `get_status` falls back to an empty state.
- **No fsync.** `os.replace` is atomic at the filesystem namespace level but not durable across power loss.

### Security

- **Local trust boundary.** No authentication on the API; the lakehouse assumes `127.0.0.1`.
- **Quarantine payloads are raw.** They can contain PII from upstream records.
- **Paths are escaped, not parameterized.** File paths are embedded in SQL after quote escaping; names are allowlisted, so this is acceptable for the current threat model.

---

## 13. Extension Guide

### Add a source

1. Implement `SourceAdapter` in `adapters/<name>.py`.
2. Register it in `adapters/__init__.py`.
3. Add the canonical name to `ALLOWED_SOURCES` in `models.py`.
4. Add a Bronze record-key/hash rule and test-artifact rule.
5. Add Silver transforms and entity mappings.
6. Add rule specs or pass-through entries.
7. Add Gold marts if the source has a business mart.
8. Add fixtures and a pipeline test.

### Add a Silver entity

1. Build the `_raw_*` temp table and `silver_*` dedupe query in `silver.py`.
2. Add the entity to `PASSTHROUGH_ENTITIES` or `ENTITY_RULE_SPECS` in `quality.py`.
3. Add it to `ENTITY_TO_SOURCE`.
4. Add it to `ALLOWED_SILVER_ENTITIES` (and `QUARANTINE_ENTITIES` if it can be quarantined).
5. Update tests and the read API if needed.

### Add a Quality Gate rule

1. Append `(_rule_id, sql_predicate, failure_reason)` to the entity's `rules` tuple.
2. Ensure the predicate is valid DuckDB SQL against the Silver schema.
3. Add a fixture that violates it and assert Quarantine output and status.

### Add a Gold mart

1. Add the SQL in `gold.py`.
2. Add the name to `ALLOWED_MARTS`.
3. Add it to the `mart_source_deps` map in `service.py`.
4. Add it to the UI mart selector and API tests.

---

## 14. Source Map

| Concern | File |
|---|---|
| Configuration and paths | `config.py` |
| Contracts, allowlists, enums | `models.py` |
| Adapter protocol, hashing, JSONL/landing readers | `adapters/base.py` |
| Adapter registry | `adapters/__init__.py` |
| Six source adapters | `adapters/{gemini_ocr,telegram,database,youtube,survey,telemetry}.py` |
| Bronze staging, watermarks, Parquet writer | `bronze.py` |
| Silver transforms and dedupe | `silver.py` |
| Rules, quarantine split, status | `quality.py` |
| Gold marts and `.duckdb` export | `gold.py` |
| Batch orchestration, lock, manifest, reads | `service.py` |
| FastAPI routes | `frontend/lakehouse_routes.py` |
| CLI | `scripts/run_lakehouse.py` |
| Tests | `tests/test_ducklake_pipeline.py`, `tests/test_ducklake_api.py` |
| Design intent and ADRs | `docs/designs/ducklake_medallion_prototype.md`, `docs/adr/` |
