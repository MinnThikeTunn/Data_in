# Layered Architecture Plan: Data Extraction & DuckLake Pipeline

## 1. Is Layered Architecture Good Here?

**Short answer:** **Yes — if you use a _Deep-Module_ Layered Architecture (3 cohesive layers with narrow seams), NOT a thin horizontal-wrapper layered architecture.**

- **Why naive layering hurts:** Adding thin `Controller → Service → Repository → DTO` pass-throughs around each of the 6 parsers creates *shallow* modules where every change still touches 4 files.
- **Why 3-layer Deep-Module Architecture works here:** Your system naturally splits into 3 distinct responsibilities with real seams between them:
  1. **Presentation / Transport Layer (`frontend/`)** — Thin HTTP routes (`FastAPI`) and UI (`static/`). No parsing, no JSONL formatting, no DuckDB SQL.
  2. **Data Extraction Layer (`src/extraction/` + 6 parser adapters)** — Deep `Extraction Run` intake module that accepts a `Source Artifact`, runs the right parser adapter off the async event loop, and writes a **single standardized `Extraction Run` envelope** to `logs/*_log.jsonl` (or `telemetry.db`).
  3. **Lakehouse Pipeline Layer (`src/ducklake/`)** — Restored as a peer top-level package (not nested inside `gemini_ocr/`), structured into **Source Modules** (Bronze + Silver per source) feeding the **Quality Gate → Quarantine → Gold Mart** pipeline.

> [!NOTE]
> This design respects all 3 existing ADRs ([ADR-0001](../adr/0001-pure-duckdb-sql-over-dbt-and-docker.md), [ADR-0002](../adr/0002-pull-logs-and-sqlite-without-modifying-parsers.md), [ADR-0003](../adr/0003-row-level-quarantine-before-gx-gate.md)): the 6 upstream parsers remain untouched internally, DuckDB SQL + Parquet remains local, and row-level Quarantine stays intact.

---

## 2. Target Layered Architecture Overview

```mermaid
flowchart TB
    subgraph L1["Layer 1: Transport & UI (frontend/)"]
        UI["SPA (index.html, app.js, lakehouse.js)"]
        Routes["Thin FastAPI Routers (routes/extraction.py, lakehouse_routes.py)"]
    end

    subgraph L2["Layer 2: Data Extraction Layer (src/)"]
        Intake["Deep Extraction Run Intake (validate, thread-offload, log, history)"]
        Parsers["6 Parser Adapters: gemini_ocr | telegram | database | youtube | survey | telemetry"]
    end

    subgraph Seam["Artifact & Log Seam (logs/*_log.jsonl, logs/telemetry.db, lakehouse/landing/)"]
        Logs[("Append-Only Extraction Run Logs + SQLite")]
    end

    subgraph L3["Layer 3: DuckLake Pipeline Layer (src/ducklake/)"]
        Bronze["Bronze Staging (watermarks + Parquet)"]
        Silver["Per-Source Silver Conformers (co-located with adapters)"]
        Gate["Quality Gate & Quarantine Splitter (DuckDB SQL)"]
        Gold["Gold Marts & Atomic Manifest Commit"]
    end

    UI --> Routes
    Routes -->|"Seam: Extraction Run"| Intake
    Intake --> Parsers
    Parsers --> Logs
    Logs -->|"Seam: Read-Only Pull (ADR-0002)"| Bronze
    Bronze --> Silver --> Gate --> Gold
    Routes -->|"Seam: LakehouseService"| Gold
```

---

## 3. Data Extraction Layer Design

### Current Friction
- `frontend/app.py` (916 lines) mixes HTTP handling, file staging, parser invocation, JSONL log formatting, and 6 near-identical `get_*_history()` endpoints.
- Synchronous parsers, SQLite writes, and live YouTube HTTP fetches run directly inside `async def` routes, blocking FastAPI's event loop.
- No centralized upload size guard or URL host validation.

### Proposed Design
1. **Thin FastAPI Routers (`frontend/routes/`)**:
   - Split `frontend/app.py` into focused routers (`extraction_routes.py`, `telemetry_routes.py`, `lakehouse_routes.py`).
   - All blocking extraction calls go through `asyncio.to_thread(...)`.
   - Enforce upload size limits and YouTube domain allowlisting at the transport edge.
2. **Deep `ExtractionRunService` (or `ExtractionIntake` module)**:
   - One deep module behind a small interface: `execute_run(source, artifact, options)` and `list_history(source, limit)`.
   - Centralizes `Source Artifact` validation, standardized JSONL `Extraction Run` logging, and history reading (eliminating 5× duplicated history functions).
   - Keeps the 6 parser packages (`gemini_ocr`, `telegram_parser`, `database_parser`, `youtube_parser`, `survey_extractor`, `telemetry`) as pure domain extractors behind thin adapters.

---

## 4. DuckLake Pipeline Layer Design

### Current Friction
- **Broken Package Seam:** `ducklake` was moved into `src/gemini_ocr/ducklake/` in commit `750488b`, breaking 6 callers and 5 test modules (`ModuleNotFoundError: No module named 'ducklake'`).
- **Split Source Knowledge:** `ducklake/adapters/*.py` unpacks Bronze payloads while a 765-line `silver.py` hardcodes all 6 Silver schemas separately.
- **Pre-Rollback Gold Leak:** `LakehouseService.run_batch` builds `gold_ingestion_overview` before rolling back `BLOCKED` Bronze files.

### Proposed Design
1. **Restore `src/ducklake/` as a peer package** alongside `gemini_ocr`, `telegram_parser`, etc., and fix all 6 import sites + `CONTEXT-MAP.md`.
2. **Co-locate Bronze + Silver per Source**:
   - Each source module in `src/ducklake/sources/` owns both its Bronze `read_records()` and its Silver SQL conformer `build_silver(conn, bronze_files)`.
   - `silver.py` becomes a small coordinator iterating over registered source modules instead of a 765-line schema monolith.
3. **Fix Quality Gate → Rollback → Gold Ordering**:
   - In `LakehouseService.run_batch`:
     1. Stage Bronze + build Silver
     2. Run `QualityGate.evaluate_and_materialize()`
     3. Immediately unlink `BLOCKED` staged Bronze files and recompute `total_bronze_counts`
     4. Build Gold Marts from the post-rollback committed state
     5. Atomically swap `watermarks.json` and `latest_manifest.json`

---

## 5. Phased Implementation Plan

1. **Phase 1 — Unblock & Restore Seam**: Move `src/gemini_ocr/ducklake/` back to `src/ducklake/`, verify `python -m pytest -v` passes all 12 test modules.
2. **Phase 2 — Deepen Extraction Layer**: Extract `ExtractionIntake` + shared JSONL history helper, split `frontend/app.py` into routers with `asyncio.to_thread`, and harden CORS / upload limits / YouTube URL validation / drain secret check.
3. **Phase 3 — Deepen Pipeline Layer**: Co-locate per-source Bronze + Silver modules, fix `BLOCKED` rollback ordering before Gold Mart generation, and clean up `youtube_channels` passthrough vs. `QUARANTINE_ENTITIES` drift.

---

*Visual interactive report: [architecture-review.html](./architecture-review.html)*
