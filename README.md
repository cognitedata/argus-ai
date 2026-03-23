# Argus AI

AI-driven extractor log analysis. Deploys CDF Functions and a data model that segments extractor logs into per-run chunks and generates structured root cause analyses using Atlas AI.

## What gets deployed

| Resource | Description |
|---|---|
| **Data model** | `ArgusAI_model` with two views extending CDM types |
| **ArgusAILogChunkFile** | View extending `CogniteFile` — stores segmented log run chunks with metadata |
| **ArgusAILogAnalysis** | View extending `CogniteActivity` — stores AI-generated analysis results |
| **argus_ai_log_chopper** | CDF Function — monitors a source log file, segments it into per-run chunks |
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

Called via CDF Functions with a `data` dict:

| Key | Required | Description |
|---|---|---|
| `source_file_external_id` | Yes | External ID of the CDM file node containing the filtered log |
| `source_space` | Yes | DMS space of the source file node |
| `schema_space` | Yes | DMS space for Argus AI views (must match `schemaSpace` variable) |
| `raw_database` | No | RAW database for state tracking (default: `log_processor`) |
| `raw_table` | No | RAW table for state tracking (default: `state`) |
| `target_space` | No | DMS space for created chunk nodes (default: same as `source_space`) |
| `default_pipeline_eid` | No | Fallback pipeline external ID if not found in logs (default: `UNKNOWN_PIPELINE`) |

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
Source log file (CDM CogniteFile)
        │
        ▼
┌─────────────────────┐
│  argus_ai_log_chopper │  Segments logs into per-run chunks
└─────────┬───────────┘
          │ Creates ArgusAILogChunkFile nodes
          ▼
┌──────────────────────┐
│ argus_ai_log_analyzer │  Sends chunks to Atlas AI for analysis
└─────────┬────────────┘
          │ Creates ArgusAILogAnalysis nodes
          ▼
  Structured analysis results (CDM CogniteActivity)
```

## Local development

1. Copy `.env.tmpl` to `.env` and fill in your CDF credentials.
2. Install dependencies: `pip install cognite-sdk python-dotenv`
3. Edit `local_run.py` in the function directory with your project-specific values.
4. Run: `python local_run.py`

## Releasing a new version

1. Merge changes to `main`.
2. Create and push a tag:

```bash
git tag v1.0.0
git push origin v1.0.0
```

3. The `release.yaml` workflow creates a GitHub Release with `packages.zip` and `checksum.txt`.
4. Client projects update the URL and checksum in their `cdf.toml`.

## Reference data

The `modules/argus_ai/functions/argus_ai_log_analyzer/extractor_rca_catalog.yaml` file contains a structured catalog of known PI extractor root causes, log signatures, and mitigations. It is loaded dynamically by the analyzer handler at runtime and also drives the `root_cause_code` enum values in the data model.
