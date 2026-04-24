# Argus AI

AI-driven extractor log analysis. Deploys CDF Functions and a data model that segments extractor logs into per-run chunks and generates structured root cause analyses using Atlas AI.

## System Overview

Argus AI is an end-to-end log monitoring and analysis system built on Cognite Data Fusion (CDF). It turns raw extractor log files into structured, AI-generated root-cause analyses surfaced through a web dashboard. The full system has three layers:

### Layer 1 — Data Ingestion: Cognite File Extractor

The starting point is an on-premises server where an extractor is running. A **Cognite File Extractor** is installed on the same VM. It watches the extractor's log folder and continuously uploads the daily raw log files (named `log<YYYYMMDD>.txt` or `log<YYYYMMDD>.log`) to CDF as CDM `CogniteFile` nodes. No processing happens at this stage — the raw log file simply lands in CDF as a file resource.

### Layer 2 — Data Modeling & Processing (this repository)

This repository is packaged as a **CDF Toolkit library module** (`dp:argus_ai`) that clients deploy into their own CDF Toolkit project. It provisions a data model and two CDF Functions that process the uploaded log file:

1. **`argus_ai_log_chopper`** reads only new lines from the source log file (tracking state in CDF RAW), applies inline filtering to remove debug and backfill-related lines, and segments the remaining lines into discrete extractor runs based on start/end markers. Each complete run is uploaded as a separate `ArgusAILogChunkFile` node — a file containing just that run's log lines, together with metadata (timestamps, error/warning counts, pipeline ID, PI host). Runs that are still in progress at end of day are saved as a tail file (`log<YYYYMMDD>_tail.txt` / `log<YYYYMMDD>_tail.log`) to ensure continuity when the next day's file is processed.

2. **`argus_ai_log_analyzer`** processes unanalyzed chunks for a given pipeline. Clean runs (zero errors/warnings) receive a `no_issues` result directly. For all others, the chunk is sent to an **Atlas AI agent**, and the structured JSON response is validated against allowed enum values fetched from the DMS container schema, then written as an `ArgusAILogAnalysis` node.

### Layer 3 — Monitoring UI

A Dune application queries the `ArgusAILogAnalysis` nodes from CDF and presents them as a health timeline and detected-issues list, with severity badges, category and root cause labels, and an embedded AI chat for troubleshooting guidance.

### End-to-End Flow

```
Extractor VM
  └── Cognite File Extractor
        └── uploads raw log file ──► CDF (CogniteFile node: log<YYYYMMDD>.txt / .log)
                                               │
                                   dataModeling workflow trigger
                                   (fires on CogniteFile lastUpdatedTime change)
                                               │
                                  argus_ai_log_chopper
                                  - filters DBG + BackFiller lines
                                  - prepends previous day tail on first run
                                  - segments into per-run chunks
                                  - writes log<YYYYMMDD>_tail.{txt|log} if run in progress
                                               │
                                  ArgusAILogChunkFile nodes
                                  (one file per complete extractor run)
                                               │
                                  argus_ai_log_analyzer
                                  (Atlas AI → structured root cause)
                                               │
                                  ArgusAILogAnalysis nodes
                                  (CogniteActivity with severity,
                                   category, root cause code, …)
                                               │
                                  ArgusAI Web Dashboard
                                  (health timeline, issue list,
                                   AI-assisted troubleshooting)
```

## What gets deployed

| Resource | Description |
|---|---|
| **Data model** | `ArgusAI_model` with two views extending CDM types |
| **ArgusAILogChunkFile** | View extending `CogniteFile` — stores segmented log run chunks with metadata |
| **ArgusAILogAnalysis** | View extending `CogniteActivity` — stores AI-generated analysis results |
| **argus_ai_log_chopper** | CDF Function — monitors raw log files, filters, segments into per-run chunks; supports schedule-driven scan-space, workflow batch, and direct invocation |
| **argus_ai_log_analyzer** | CDF Function — sends chunks to an Atlas AI agent, stores structured analysis |

## Usage as a Toolkit Library

Client projects import this module via their `cdf.toml` (requires Toolkit >= 0.7.0):

```toml
[library.argus-ai]
url = "https://github.com/<org>/argus-ai/releases/download/<version>/packages.zip"
checksum = "sha256:<from-release-checksum.txt>"
```

Then run `cdf modules add` to interactively select the Argus AI module.

Configure the module variables in `config.<env>.yaml`:

```yaml
environment:
  name: dev
  project: <your-cdf-project>
  selected:
    - argus_ai

variables:
  modules:
    argus_ai:
      schemaSpace: <your-schema-space>
```

### Required variable

| Variable | Description |
|---|---|
| `schemaSpace` | The DMS space where Argus AI views and containers are created |

## Function payload schemas

### argus_ai_log_chopper

The function supports three invocation modes.

**Scan-space invocation** — called on a schedule; discovers all files in a space:

| Key | Required | Description |
|---|---|---|
| `source_space` | Yes | DMS space to scan for `log{YYYYMMDD}.txt` / `log{YYYYMMDD}.log` files |
| `schema_space` | Yes | DMS space for Argus AI views (must match `schemaSpace` variable) |
| `max_files` | No | Maximum number of files with new or changed content to process per invocation (default: all). Files already up-to-date are checked cheaply and do not count against this limit. Pass `-1` or omit to process all changed files. |
| `raw_database` | No | RAW database for state tracking (default: `log_processor`) |
| `raw_table` | No | RAW table for state tracking (default: `state`) |
| `target_space` | No | DMS space for created chunk nodes (default: same as `source_space`) |
| `default_pipeline_eid` | No | Fallback pipeline external ID if not found in logs (default: `UNKNOWN_PIPELINE`) |

This is the recommended mode for continuous operation. Deploy the function with a CDF schedule and pass `source_space` and `schema_space` as the fixed payload. On each run the function discovers all conforming files, processes only those with new content (delta), and self-heals any with missing chunks. Set `max_files` as a safeguard against timeouts — it caps the number of files with actual content changes processed per invocation (files already up-to-date are skipped cheaply and do not count). A value of `7` covers a week of daily files and completes well within the 15-minute function limit under normal conditions. Pass `-1` or omit the key to process all changed files with no limit.

**Direct invocation** — called with a single source file:

| Key | Required | Description |
|---|---|---|
| `source_file_name` | Yes* | Name of the raw CDM log file node as it appears in CDF (e.g. `log20260327.txt`). The function looks up the node by name and resolves its external ID automatically. |
| `source_file_external_id` | Yes* | External ID of the raw CDM log file node. Use this only when the external ID is known. Ignored if `source_file_name` is provided. |
| `source_space` | Yes | DMS space of the source file node |
| `schema_space` | Yes | DMS space for Argus AI views (must match `schemaSpace` variable) |
| `raw_database` | No | RAW database for state tracking (default: `log_processor`) |
| `raw_table` | No | RAW table for state tracking (default: `state`) |
| `target_space` | No | DMS space for created chunk nodes (default: same as `source_space`) |
| `default_pipeline_eid` | No | Fallback pipeline external ID if not found in logs (default: `UNKNOWN_PIPELINE`) |

\* Exactly one of `source_file_name` or `source_file_external_id` is required.

**Batch invocation** — called from a `dataModeling` workflow trigger:

The trigger passes `${workflow.input.items}` as the `items` key. Each item must have `space` and `externalId` fields. The function resolves each item's file name from CDF (or from item properties if the trigger is configured to include them), filters to items whose name matches the required format `log{YYYYMMDD}.txt` or `log{YYYYMMDD}.log`, and processes them in chronological order. All other payload keys are the same as direct invocation; `source_file_name` and `source_file_external_id` are not used in this mode.

**Source file naming requirement**: source files uploaded to CDF must be named `log{YYYYMMDD}.txt` or `log{YYYYMMDD}.log` (e.g. `log20260327.log`). These are the only supported formats and apply to the file's `name` property in CDF, not its external ID (which is assigned by the File Extractor and may be opaque). The tail file inherits the same extension as the source file. If a file's name does not match either format, a warning is logged and day-boundary continuity (tail file logic) is skipped for that file; filtering and segmentation still proceed normally.

**File Extractor space alignment**: the `data_model.space` value in the Cognite File Extractor configuration determines which DMS space the uploaded `CogniteFile` nodes are written to. The `source_space` passed to `argus_ai_log_chopper` must match this value exactly. A mismatch means the chopper will scan the wrong space and find no files to process — even if files are present in CDF.

**Source file external IDs**: when using the Cognite File Extractor with a local file provider, external IDs are generated automatically as a SHA1 hash of the source file path (e.g. `e066faf7375b9759315bc985c8947dc6db029e83`). These are not human-readable but are stable and deterministic — the same file path always produces the same hash. This means the chopper's RAW state (keyed by external ID) remains valid across extractor restarts, as long as the source path does not change. In scan-space and direct-by-name invocation modes, the external ID is resolved from the DMS node automatically and does not need to be known in advance.

**Processing state**: the function stores per-file processing state in CDF RAW (database: `log_processor`, table: `state` by default). Each source file has one row, keyed by its external ID, with the following columns:

| Column | Description |
|---|---|
| `last_processed_timestamp` | Epoch timestamp (float) of the last log line successfully processed. Used for delta extraction on subsequent invocations. |
| `last_file_version` | CDF DMS node version at last processing. Used as a cheap change-detection check to avoid re-downloading unchanged files. |
| `last_run_time` | ISO 8601 timestamp of when the function last ran for this file. |

**Self-healing behaviour**: if a file's version has not changed since last processing but its `ArgusAILogChunkFile` nodes are missing (deleted or never created despite a prior run completing at least one chunk), the function automatically resets its state and reprocesses the file from scratch.

**Day-boundary continuity**: on the first invocation for a new daily file, the function looks for a tail file from the previous day (`log<prev-YYYYMMDD>_tail.txt` / `log<prev-YYYYMMDD>_tail.log`, matching the source file's extension) and prepends its lines. This ensures that extractor runs spanning midnight are captured as complete chunks rather than lost.

### argus_ai_log_analyzer

| Key | Required | Description |
|---|---|---|
| `agent_external_id` | Yes | External ID of the Atlas AI agent to use for analysis |
| `schema_space` | Yes | DMS space for Argus AI views (must match `schemaSpace` variable) |
| `source_space` | Yes | DMS space where LogChunkFile nodes exist |
| `extraction_pipeline_eid` | Yes | Filter chunks by this extraction pipeline |
| `target_space` | No | DMS space for created analysis nodes (default: same as `source_space`) |
| `max_chunks` | No | Limit number of chunks to process (default: all) |

## Pipeline flow

```
Raw log file (CDM CogniteFile: log<YYYYMMDD>.txt / .log)
        │
        ▼
┌─────────────────────────┐
│  argus_ai_log_chopper   │  Filters, segments into per-run chunks
│                         │  Writes log<YYYYMMDD>_tail.{txt|log} if run in progress
└─────────┬───────────────┘
          │ Creates ArgusAILogChunkFile nodes
          ▼
┌──────────────────────────┐
│  argus_ai_log_analyzer   │  Sends chunks to Atlas AI for analysis
└─────────┬────────────────┘
          │ Creates ArgusAILogAnalysis nodes
          ▼
  Structured analysis results (CDM CogniteActivity)
```

## CDF Artifacts

| Artifact | Type | Description |
|---|---|---|
| `log<YYYYMMDD>.txt` / `log<YYYYMMDD>.log` | CDM `CogniteFile` | Raw daily log file uploaded from the VM |
| `log<YYYYMMDD>_tail.txt` / `log<YYYYMMDD>_tail.log` | CDM `CogniteFile` | Incomplete trailing run lines saved for day-boundary continuity; extension matches the source file; overwritten on each invocation throughout the day |
| `ArgusAILogChunkFile` | CDM view (extends `CogniteFile`) | One node per complete extractor run |
| `ArgusAILogAnalysis` | CDM view (extends `CogniteActivity`) | AI-generated structured diagnosis per run |
| RAW state table | CDF RAW | Per-source-file processing state: last processed timestamp, last file version, last run time |

## Local development

1. Copy `.env.tmpl` to `.env` and fill in your CDF credentials.
2. Install dependencies:
   ```bash
   pip install -r modules/argus_ai/functions/argus_ai_log_analyzer/requirements.txt \
               -r modules/argus_ai/functions/argus_ai_log_analyzer/requirements-dev.txt
   ```
3. Install pre-commit hooks:
   ```bash
   pre-commit install
   ```
4. Edit `local_run.py` in the function directory with your project-specific values. The key fields to set are:
   - `source_space` — must match `data_model.space` in the File Extractor config (the space where raw log files are uploaded)
   - `target_space` — the space where chunk nodes will be created (can be the same as `source_space`)
   - `default_pipeline_eid` — the external ID of the extraction pipeline, used as a fallback when it cannot be parsed from the log
5. Run: `python local_run.py`

## Releasing a new version

1. Merge changes to `main`.
2. Create and push a tag (increment from the previous release):

```bash
git tag v<new-version>
git push origin v<new-version>
```

3. The `release.yaml` workflow creates a GitHub Release with `packages.zip` and `checksum.txt`.
4. Client projects update the URL and checksum in their `cdf.toml`.

## Reference data

Category, severity, and root cause code allowed values are defined in the DMS schema (`LogAnalysis.Container.yaml`) and are the single source of truth. The analyzer handler fetches these from the DMS API at runtime, so changes to the schema take effect without redeploying the function.
