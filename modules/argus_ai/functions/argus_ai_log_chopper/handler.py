from __future__ import annotations

import re
from datetime import datetime, timezone
from enum import StrEnum
from urllib.request import urlopen

from cognite.client import CogniteClient
from cognite.client.data_classes import Row
from cognite.client.data_classes.data_modeling import (
    NodeApply,
    NodeId,
    NodeOrEdgeData,
    ViewId,
)

COGNITE_FILE_SOURCE = ViewId("cdf_cdm", "CogniteFile", "v1")

class RunStatus(StrEnum):
    CRASHED = "crashed"
    CLEAN = "clean"
    UNKNOWN = "unknown"

START_MARKERS = [
    "Connecting to PI Server",
    "Starting time series update",
]
END_MARKERS = {
    "Error terminating scheduler": RunStatus.CRASHED,
    "Completed time series update": RunStatus.CLEAN,
}

_EPOCH_TS_RE = re.compile(r"^\[(\d+\.\d+)\s+\w{3}\]")
_HUMAN_TS_RE = re.compile(
    r"^\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3})\s+\w{3}\]"
)
_PIPELINE_RE = re.compile(r"pipeline with id (\S+)")
_HOST_RE = re.compile(r"Connecting to PI Server \(using AF SDK .+?\):\s*(.+)")
_MEMBER_RE = re.compile(
    r"Connected to PI Collective .+?, member (.+?)\. Version:"
)


def handle(client: CogniteClient, data: dict) -> dict:
    """Segments filtered extractor logs into per-run chunks.

    Monitors a CDM file node for changes, downloads the filtered log,
    splits it into complete extractor runs, and uploads each run as a
    CDM ArgusAILogChunkFile node.
    """
    source_eid = data["source_file_external_id"]
    source_space = data["source_space"]
    schema_space = data["schema_space"]
    raw_db = data.get("raw_database", "log_processor")
    raw_table = data.get("raw_table", "state")
    target_space = data.get("target_space", source_space)
    default_pipeline_eid = data.get("default_pipeline_eid", "UNKNOWN_PIPELINE")

    _ensure_raw_storage(client, raw_db, raw_table)

    cdm_node = _get_cdm_node(client, source_space, source_eid)
    if cdm_node is None:
        return {
            "status": "error",
            "message": f"Source node not found: {source_space}/{source_eid}",
        }

    current_version = cdm_node.version
    state = _load_state(client, raw_db, raw_table, source_eid)

    if state.get("last_file_version") == current_version:
        print(f"No changes (version {current_version})")
        return {"status": "no_changes", "version": current_version}

    print(
        f"File changed: version {state.get('last_file_version')} → {current_version}"
    )

    source_node_id = NodeId(source_space, source_eid)
    content = _download_file_content(client, source_node_id)
    lines = content.splitlines()

    last_ts = float(state.get("last_processed_timestamp", 0.0))
    new_lines = _extract_new_lines(lines, last_ts)

    if not new_lines:
        _save_state(client, raw_db, raw_table, source_eid, last_ts, current_version)
        print("File changed but no new lines after last processed timestamp")
        return {"status": "no_new_lines", "version": current_version}

    print(f"Found {len(new_lines)} new lines")

    complete_runs, has_incomplete = _segment_runs(new_lines)
    print(
        f"Segmented into {len(complete_runs)} complete runs"
        f" (incomplete trailing: {has_incomplete})"
    )

    chunks_created = []
    for run_lines in complete_runs:
        metadata = _extract_metadata(run_lines, default_pipeline_eid, source_eid)
        chunk_name = _unique_chunk_name(metadata, chunks_created)
        print(
            f"Uploading chunk: {chunk_name}"
            f" ({metadata['line_count']} lines, {metadata['error_count']} errors)"
        )
        _upload_chunk(client, target_space, schema_space, chunk_name, run_lines, metadata)
        chunks_created.append(chunk_name)

    new_last_ts = last_ts
    if complete_runs:
        end_ts = _parse_timestamp(complete_runs[-1][-1])
        if end_ts is not None:
            new_last_ts = end_ts

    _save_state(client, raw_db, raw_table, source_eid, new_last_ts, current_version)

    return {
        "status": "ok",
        "runs_processed": len(complete_runs),
        "runs_skipped_incomplete": 1 if has_incomplete else 0,
        "chunks_created": chunks_created,
        "new_last_processed_timestamp": datetime.fromtimestamp(
            new_last_ts, tz=timezone.utc
        ).isoformat(),
        "source_file_version": current_version,
    }


# ---------------------------------------------------------------------------
# Timestamp parsing
# ---------------------------------------------------------------------------


def _parse_timestamp(line: str) -> float | None:
    """Extract epoch timestamp from a log line.

    Handles both epoch format ``[1770988619.541000 INF]`` and
    human-readable format ``[2026-02-16 19:07:34.372 INF]``.
    Returns None for continuation lines (no timestamp prefix).
    """
    m = _EPOCH_TS_RE.match(line)
    if m:
        return float(m.group(1))
    m = _HUMAN_TS_RE.match(line)
    if m:
        dt = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S.%f")
        return dt.replace(tzinfo=timezone.utc).timestamp()
    return None


def _epoch_to_iso(epoch: float) -> str:
    """Convert epoch seconds to ISO 8601 with millisecond precision (max 3 digits)."""
    dt = datetime.fromtimestamp(epoch, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


# ---------------------------------------------------------------------------
# Delta extraction
# ---------------------------------------------------------------------------


def _extract_new_lines(lines: list[str], last_ts: float) -> list[str]:
    """Return only lines newer than *last_ts*.

    Continuation lines (no timestamp) are included when they follow a
    qualifying timestamped line.
    """
    new_lines: list[str] = []
    for line in lines:
        ts = _parse_timestamp(line)
        if ts is not None and ts > last_ts:
            new_lines.append(line)
        elif ts is None and new_lines:
            new_lines.append(line)
    return new_lines


# ---------------------------------------------------------------------------
# Run segmentation
# ---------------------------------------------------------------------------


def _segment_runs(lines: list[str]) -> tuple[list[list[str]], bool]:
    """Split *lines* into complete runs bounded by start/end markers.

    Returns a tuple of (complete_runs, has_incomplete_trailing).
    """
    runs: list[list[str]] = []
    current_run: list[str] = []
    in_run = False

    for line in lines:
        if any(marker in line for marker in START_MARKERS):
            if in_run and current_run:
                print(
                    f"Discarding incomplete run"
                    f" ({len(current_run)} lines, no end marker)"
                )
            current_run = [line]
            in_run = True
        elif in_run:
            current_run.append(line)
            if _match_end_marker(line) is not None:
                runs.append(current_run)
                current_run = []
                in_run = False

    has_incomplete = in_run and len(current_run) > 0
    return runs, has_incomplete


def _match_end_marker(line: str) -> RunStatus | None:
    """Return the RunStatus if *line* matches an end marker."""
    for marker, status in END_MARKERS.items():
        if marker in line:
            return status
    return None


# ---------------------------------------------------------------------------
# Metadata extraction
# ---------------------------------------------------------------------------


def _extract_metadata(
    run_lines: list[str],
    default_pipeline_eid: str,
    source_eid: str,
) -> dict:
    """Parse structured metadata from a run's log lines."""
    error_count = 0
    warning_count = 0
    pipeline_eid = None
    host = None
    member = None
    run_status = RunStatus.UNKNOWN

    for line in run_lines:
        if " ERR] " in line:
            error_count += 1
        if " WRN] " in line:
            warning_count += 1

        if pipeline_eid is None:
            m = _PIPELINE_RE.search(line)
            if m:
                pipeline_eid = m.group(1).rstrip(".")

        if host is None:
            m = _HOST_RE.search(line)
            if m:
                host = m.group(1).strip()

        if member is None:
            m = _MEMBER_RE.search(line)
            if m:
                member = m.group(1).strip()

        status = _match_end_marker(line)
        if status is not None:
            run_status = status

    return {
        "source_file_external_id": source_eid,
        "run_start_time": _parse_timestamp(run_lines[0]),
        "run_end_time": _parse_timestamp(run_lines[-1]),
        "run_status": run_status,
        "error_count": error_count,
        "warning_count": warning_count,
        "line_count": len(run_lines),
        "extraction_pipeline_eid": pipeline_eid or default_pipeline_eid,
        "pi_server_host": host,
        "pi_server_member": member,
    }


# ---------------------------------------------------------------------------
# Chunk naming
# ---------------------------------------------------------------------------


def _unique_chunk_name(metadata: dict, existing: list[str]) -> str:
    """Generate a unique chunk name: ``{pipeline}_{YYYYMMDD}_{HHMMSS}``."""
    ts = metadata["run_start_time"]
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    base = f"{metadata['extraction_pipeline_eid']}_{dt.strftime('%Y%m%d_%H%M%S')}"

    name = base
    seq = 2
    while name in existing:
        name = f"{base}_{seq}"
        seq += 1
    return name


# ---------------------------------------------------------------------------
# Upload
# ---------------------------------------------------------------------------


def _upload_chunk(
    client: CogniteClient,
    target_space: str,
    schema_space: str,
    chunk_name: str,
    run_lines: list[str],
    metadata: dict,
) -> None:
    """Create a CDM ArgusAILogChunkFile node and upload the log chunk content.

    Two-step CDM-native approach:
    1. ``instances.apply`` creates the node with both CogniteFile (name,
       mimeType) and ArgusAILogChunkFile (custom metadata) sources.
    2. ``files.upload_content_bytes`` streams content in-memory — no disk.
    """
    start_iso = _epoch_to_iso(metadata["run_start_time"])
    end_iso = _epoch_to_iso(metadata["run_end_time"])

    node = NodeApply(
        space=target_space,
        external_id=chunk_name,
        sources=[
            NodeOrEdgeData(
                source=COGNITE_FILE_SOURCE,
                properties={
                    "name": chunk_name,
                    "mimeType": "text/plain",
                },
            ),
            NodeOrEdgeData(
                source=ViewId(
                    space=schema_space,
                    external_id="ArgusAILogChunkFile",
                    version="v1",
                ),
                properties={
                    "source_file_external_id": metadata["source_file_external_id"],
                    "run_start_time": start_iso,
                    "run_end_time": end_iso,
                    "run_status": metadata["run_status"],
                    "error_count": metadata["error_count"],
                    "warning_count": metadata["warning_count"],
                    "line_count": metadata["line_count"],
                    "extraction_pipeline_eid": metadata["extraction_pipeline_eid"],
                    "pi_server_host": metadata["pi_server_host"],
                    "pi_server_member": metadata["pi_server_member"],
                },
            ),
        ],
    )
    client.data_modeling.instances.apply(nodes=[node])

    file_content = "\n".join(run_lines).encode("utf-8")
    chunk_node_id = NodeId(target_space, chunk_name)
    client.files.upload_content_bytes(content=file_content, instance_id=chunk_node_id)


# ---------------------------------------------------------------------------
# CDM helpers
# ---------------------------------------------------------------------------


def _download_file_content(client: CogniteClient, node_id: NodeId) -> str:
    """Download file content in-memory via a CDM instance ID.

    Uses ``retrieve_download_urls`` to obtain a signed URL, then fetches
    the bytes with ``urllib`` — no disk I/O required.
    """
    urls = client.files.retrieve_download_urls(instance_id=node_id)
    download_url = next(iter(urls.values()))
    with urlopen(download_url) as response:
        return response.read().decode("utf-8", errors="replace")


def _get_cdm_node(client: CogniteClient, space: str, external_id: str):
    """Retrieve a single CDM node, or None if it doesn't exist."""
    result = client.data_modeling.instances.retrieve(
        nodes=[NodeId(space=space, external_id=external_id)]
    )
    return result.nodes[0] if result.nodes else None


# ---------------------------------------------------------------------------
# State management (CDF RAW)
# ---------------------------------------------------------------------------


def _ensure_raw_storage(client: CogniteClient, db: str, table: str) -> None:
    """Create the RAW database and table if they don't already exist."""
    try:
        client.raw.databases.create(db)
    except Exception:
        pass
    try:
        client.raw.tables.create(db, table)
    except Exception:
        pass


def _load_state(client: CogniteClient, db: str, table: str, key: str) -> dict:
    """Load processing state from CDF RAW. Returns empty dict if not found."""
    try:
        row = client.raw.rows.retrieve(db_name=db, table_name=table, key=key)
        return row.columns if row else {}
    except Exception:
        return {}


def _save_state(
    client: CogniteClient,
    db: str,
    table: str,
    key: str,
    last_ts: float,
    version: int,
) -> None:
    """Persist processing state to CDF RAW."""
    client.raw.rows.insert(
        db_name=db,
        table_name=table,
        row=Row(
            key=key,
            columns={
                "last_processed_timestamp": last_ts,
                "last_file_version": version,
                "last_run_time": datetime.now(tz=timezone.utc).isoformat(),
            },
        ),
    )
