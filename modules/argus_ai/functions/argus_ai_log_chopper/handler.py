from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from urllib.request import urlopen

from cognite.client import CogniteClient
from cognite.client.data_classes import Row, RowWrite
from cognite.client.data_classes.data_modeling import (
    NodeApply,
    NodeId,
    NodeOrEdgeData,
    ViewId,
)
from cognite.client.data_classes.filters import Equals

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
_SOURCE_RE = re.compile(r"^\[.+\s+(\w{3})\]\s+\[([^\]]+)\]")
_SOURCE_FILE_RE = re.compile(r"^log(\d{8})\.(txt|log)$")
_SOURCE_FILE_FORMAT = "log{YYYYMMDD}.txt / log{YYYYMMDD}.log"


def handle(client: CogniteClient, data: dict) -> dict:
    """Segments raw extractor logs into per-run chunks.

    Supports three invocation modes:
    - Scan-space (schedule-driven): ``data`` contains ``source_space`` but no
      ``source_file_name`` / ``source_file_external_id`` / ``items``. The
      function lists all CogniteFile nodes in the space whose name matches
      ``log{YYYYMMDD}.txt``, sorts them chronologically, and processes each
      one. Use ``max_files`` to limit how many files with new or changed
      content are processed per invocation. Files already up-to-date (version
      unchanged) are checked cheaply and do not count against the limit.
      Pass ``-1`` or omit the key to process all changed files.
    - Batch (from a dataModeling workflow trigger): ``data`` contains an
      ``items`` list of CogniteFile nodes. Items are sorted chronologically
      and processed in order; tail files are automatically excluded.
    - Direct (manual / testing): ``data`` contains a single
      ``source_file_name`` or ``source_file_external_id`` plus
      ``source_space``.

    Line filtering (previously handled by Fluent Bit on the VM) is applied
    inline: DBG-level lines and PiExtractor.BackFiller source lines are
    excluded before segmentation.

    Self-healing: if a file's version is unchanged but its chunks have been
    deleted, the function resets its state and reprocesses from scratch.

    Day-boundary continuity: on the first invocation for a new daily file,
    the previous day's tail file (if present) is prepended so that runs
    spanning midnight are captured correctly.
    """
    schema_space = data["schema_space"]
    raw_db = data.get("raw_database", "log_processor")
    raw_table = data.get("raw_table", "state")
    target_space_override = data.get("target_space")
    default_pipeline_eid = data.get("default_pipeline_eid", "UNKNOWN_PIPELINE")
    max_files: int | None = data.get("max_files")
    if max_files == -1:
        max_files = None

    _ensure_raw_storage(client, raw_db, raw_table)

    if "items" in data:
        raw_items = data["items"]
        # Resolve the file name for each item (needed for format check, sort,
        # and tail file logic). Try item properties first (available when the
        # workflow trigger is configured to select the name field); fall back
        # to a CDF lookup when not present.
        resolved: list[tuple[str, str, str | None]] = []
        for item in raw_items:
            name = _extract_name_from_item(item) or _get_file_name(
                client, item["space"], item["externalId"]
            )
            resolved.append((item["space"], item["externalId"], name))

        # Keep only files whose name matches the required format; sort by date.
        files = sorted(
            [r for r in resolved if _date_suffix(r[2]) is not None],
            key=lambda r: _date_suffix(r[2]),  # type: ignore[arg-type]
        )
    elif "source_file_name" in data or "source_file_external_id" in data:
        source_space = data["source_space"]
        if "source_file_name" in data:
            source_name = data["source_file_name"]
            node = _find_node_by_name(client, source_space, source_name)
            if node is None:
                msg = (
                    f"No CogniteFile node found with name '{source_name}'"
                    f" in space '{source_space}'"
                )
                print(f"ERROR: {msg}")
                return {"status": "error", "message": msg}
            files = [(source_space, node.external_id, source_name)]
        else:
            source_eid = data["source_file_external_id"]
            # Name is not known; _process_file will fetch it from CDF.
            files = [(source_space, source_eid, None)]
    elif "source_space" in data:
        # Scan-space mode: discover all conforming files in the space.
        source_space = data["source_space"]
        files = _list_source_files_in_space(client, source_space)
        if not files:
            print(
                f"INFO: No log{{YYYYMMDD}}.{{txt|log}} files found in space '{source_space}'"
            )
            return {"status": "ok", "results": []}
    else:
        raise ValueError(
            "Payload must contain one of: 'items' (batch), 'source_file_name',"
            " 'source_file_external_id' (direct), or 'source_space' (scan-space)."
        )

    results = []
    processed_count = 0
    for source_space, source_eid, source_name in files:
        target_space = target_space_override or source_space
        result = _process_file(
            client=client,
            source_space=source_space,
            source_eid=source_eid,
            source_name=source_name,
            schema_space=schema_space,
            target_space=target_space,
            raw_db=raw_db,
            raw_table=raw_table,
            default_pipeline_eid=default_pipeline_eid,
        )
        results.append(result)
        if result.get("status") != "no_changes":
            processed_count += 1
        if max_files is not None and processed_count >= max_files:
            break

    if len(results) == 1:
        return results[0]
    return {"status": "ok", "results": results}


# ---------------------------------------------------------------------------
# Per-file processing
# ---------------------------------------------------------------------------


def _process_file(
    client: CogniteClient,
    source_space: str,
    source_eid: str,
    source_name: str | None,
    schema_space: str,
    target_space: str,
    raw_db: str,
    raw_table: str,
    default_pipeline_eid: str,
) -> dict:
    # Resolve name if not already known (e.g. direct invocation with EID only).
    if source_name is None:
        source_name = _get_file_name(client, source_space, source_eid)

    if source_name is None or _date_suffix(source_name) is None:
        print(
            f"WARNING: could not resolve a file name matching the required"
            f" format '{_SOURCE_FILE_FORMAT}' for '{source_eid}'."
            " Only this format is supported. Day-boundary continuity"
            " (tail file logic) will be skipped for this file."
        )

    cdm_node = _get_cdm_node(client, source_space, source_eid)
    if cdm_node is None:
        print(f"ERROR: Source node not found: {source_space}/{source_eid}")
        return {
            "status": "error",
            "source_file_external_id": source_eid,
            "message": f"Source node not found: {source_space}/{source_eid}",
        }

    current_version = cdm_node.version
    state = _load_state(client, raw_db, raw_table, source_eid)

    if state.get("last_file_version") == current_version:
        last_ts_check = float(state.get("last_processed_timestamp", 0.0))
        # Only trigger self-healing when we have previously completed at least
        # one run (last_ts > 0) but the resulting chunks are now gone.
        if last_ts_check > 0 and not _has_existing_chunks(
            client, target_space, schema_space, source_eid
        ):
            print(
                f"Version {current_version} seen but no chunks found"
                " — resetting state for reprocessing"
            )
            state = {}
        else:
            print(f"No changes (version {current_version})")
            return {
                "status": "no_changes",
                "source_file_external_id": source_eid,
                "version": current_version,
            }

    print(
        f"Processing file {source_name!r}, external ID {source_eid}:"
        f" version {state.get('last_file_version')} → {current_version}"
    )

    source_node_id = NodeId(source_space, source_eid)
    content = _download_file_content(client, source_node_id)
    lines = content.splitlines()

    last_ts = float(state.get("last_processed_timestamp", 0.0))
    is_first_invocation = not state

    if is_first_invocation:
        prev_tail_eid = _prev_day_tail_eid(source_name)
        if prev_tail_eid:
            tail_lines = _download_tail_lines(client, source_space, prev_tail_eid)
            if tail_lines:
                print(
                    f"Prepending {len(tail_lines)} lines from previous day tail:"
                    f" {prev_tail_eid}"
                )
                lines = tail_lines + lines

    new_lines = _extract_new_lines(lines, last_ts)
    new_lines = _filter_lines(new_lines)

    if not new_lines:
        _save_state(client, raw_db, raw_table, source_eid, last_ts, current_version)
        print("File changed but no new lines after filtering")
        return {
            "status": "no_new_lines",
            "source_file_external_id": source_eid,
            "version": current_version,
        }

    print(f"Found {len(new_lines)} new lines after filtering")

    complete_runs, trailing_lines = _segment_runs(new_lines)
    print(
        f"Segmented into {len(complete_runs)} complete runs"
        f" (incomplete trailing: {len(trailing_lines)} lines)"
    )

    if trailing_lines:
        tail_eid = _tail_file_eid(source_name)
        print(f"Uploading tail file: {tail_eid} ({len(trailing_lines)} lines)")
        _upload_tail_file(client, target_space, tail_eid, trailing_lines)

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
        "source_file_external_id": source_eid,
        "runs_processed": len(complete_runs),
        "runs_with_incomplete_trailing": 1 if trailing_lines else 0,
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
# Line filtering (previously handled by Fluent Bit on the VM)
# ---------------------------------------------------------------------------


def _filter_lines(lines: list[str]) -> list[str]:
    """Exclude DBG-level and PiExtractor.BackFiller source lines.

    Replicates the two Fluent Bit grep filters that previously ran on the VM.
    Continuation lines (no timestamp prefix) inherit the keep/discard
    decision of the preceding timestamped line.
    """
    filtered: list[str] = []
    keep = False
    for line in lines:
        m = _SOURCE_RE.match(line)
        if m:
            level, source = m.group(1), m.group(2)
            keep = level != "DBG" and source != "PiExtractor.BackFiller"
            if keep:
                filtered.append(line)
        elif keep:
            filtered.append(line)
    return filtered


# ---------------------------------------------------------------------------
# Run segmentation
# ---------------------------------------------------------------------------


def _segment_runs(lines: list[str]) -> tuple[list[list[str]], list[str]]:
    """Split *lines* into complete runs bounded by start/end markers.

    Returns a tuple of (complete_runs, trailing_lines) where trailing_lines
    contains the lines of an in-progress run that has not yet reached an end
    marker, or an empty list if no incomplete run is present. Callers should
    persist trailing_lines as a tail file for day-boundary continuity.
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

    trailing = current_run if (in_run and current_run) else []
    return runs, trailing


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
# Chunk upload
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
# Tail file management
# ---------------------------------------------------------------------------


def _date_suffix(eid: str) -> str | None:
    """Extract the YYYYMMDD date from a source file name, or None.

    Matches both supported source file formats: ``log{YYYYMMDD}.txt`` and
    ``log{YYYYMMDD}.log``. Returns None for tail files or non-conforming names.
    """
    m = _SOURCE_FILE_RE.match(eid)
    return m.group(1) if m else None


def _tail_file_eid(source_eid: str) -> str:
    """Derive the tail file external ID for the given source file.

    ``log20260327.txt`` → ``log20260327_tail.txt``
    ``log20260327.log`` → ``log20260327_tail.log``
    """
    m = _SOURCE_FILE_RE.match(source_eid)
    date, ext = m.group(1), m.group(2)
    return f"log{date}_tail.{ext}"


def _prev_day_tail_eid(source_eid: str) -> str | None:
    """Derive the previous day's tail file external ID from today's source EID.

    ``log20260327.txt`` → ``log20260326_tail.txt``
    ``log20260327.log`` → ``log20260326_tail.log``
    Returns None if the source EID does not match the required format.
    """
    m = _SOURCE_FILE_RE.match(source_eid)
    if not m:
        return None
    date_str, ext = m.group(1), m.group(2)
    date = datetime.strptime(date_str, "%Y%m%d").replace(tzinfo=timezone.utc)
    prev = date - timedelta(days=1)
    return f"log{prev.strftime('%Y%m%d')}_tail.{ext}"


def _upload_tail_file(
    client: CogniteClient, space: str, eid: str, lines: list[str]
) -> None:
    """Create or overwrite a plain CogniteFile node with the trailing run lines."""
    node = NodeApply(
        space=space,
        external_id=eid,
        sources=[
            NodeOrEdgeData(
                source=COGNITE_FILE_SOURCE,
                properties={
                    "name": eid,
                    "mimeType": "text/plain",
                },
            ),
        ],
    )
    client.data_modeling.instances.apply(nodes=[node])
    client.files.upload_content_bytes(
        content="\n".join(lines).encode("utf-8"),
        instance_id=NodeId(space, eid),
    )


def _download_tail_lines(
    client: CogniteClient, space: str, eid: str
) -> list[str]:
    """Download tail file content as lines. Returns an empty list if not found."""
    if _get_cdm_node(client, space, eid) is None:
        return []
    try:
        content = _download_file_content(client, NodeId(space, eid))
        return content.splitlines()
    except Exception:
        return []


# ---------------------------------------------------------------------------
# Chunk existence check (self-healing)
# ---------------------------------------------------------------------------


def _has_existing_chunks(
    client: CogniteClient,
    target_space: str,
    schema_space: str,
    source_eid: str,
) -> bool:
    """Return True if any ArgusAILogChunkFile nodes exist for this source file."""
    chunk_view = ViewId(schema_space, "ArgusAILogChunkFile", "v1")
    result = client.data_modeling.instances.list(
        instance_type="node",
        space=target_space,
        sources=[chunk_view],
        filter=Equals(
            chunk_view.as_property_ref("source_file_external_id"),
            source_eid,
        ),
        limit=1,
    )
    return len(result) > 0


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


def _list_source_files_in_space(
    client: CogniteClient, space: str
) -> list[tuple[str, str, str]]:
    """List all CogniteFile nodes in ``space`` whose name matches log{YYYYMMDD}.txt.

    Returns a list of (space, external_id, name) tuples sorted chronologically
    (oldest first). Tail files and any non-conforming names are excluded.
    """
    result = client.data_modeling.instances.list(
        instance_type="node",
        space=space,
        sources=[COGNITE_FILE_SOURCE],
        limit=-1,
    )
    files: list[tuple[str, str, str]] = []
    for node in result:
        props = node.properties.get(COGNITE_FILE_SOURCE) if node.properties else None
        name = props.get("name") if props else None
        if name and _date_suffix(name) is not None:
            files.append((space, node.external_id, name))

    files.sort(key=lambda r: _date_suffix(r[2]))  # type: ignore[arg-type]

    print(
        f"INFO: Found {len(files)} log{{YYYYMMDD}}.{{txt|log}} file(s) in space '{space}'"
    )
    return files


def _find_node_by_name(client: CogniteClient, space: str, name: str):
    """Find a CogniteFile node in the given space by its name property.

    Used for direct invocation when the file's external ID is not known.
    Returns the first matching node, or None if not found.
    """
    result = client.data_modeling.instances.list(
        instance_type="node",
        space=space,
        sources=[COGNITE_FILE_SOURCE],
        filter=Equals(
            COGNITE_FILE_SOURCE.as_property_ref("name"),
            name,
        ),
        limit=1,
    )
    return result[0] if result else None


def _get_file_name(
    client: CogniteClient, space: str, external_id: str
) -> str | None:
    """Fetch the name property of a CogniteFile node by its external ID.

    Returns None if the node does not exist or has no name property.
    """
    result = client.data_modeling.instances.retrieve(
        nodes=[NodeId(space=space, external_id=external_id)],
        sources=[COGNITE_FILE_SOURCE],
    )
    if not result.nodes:
        return None
    props = result.nodes[0].properties
    if not props:
        return None
    cf_props = props.get(COGNITE_FILE_SOURCE)
    if not cf_props:
        return None
    return cf_props.get("name")


def _extract_name_from_item(item: dict) -> str | None:
    """Extract the CogniteFile name from a workflow trigger item's properties.

    Returns None if the name was not included in the trigger's select clause.
    """
    for space_props in item.get("properties", {}).values():
        for view_props in space_props.values():
            name = view_props.get("name")
            if name:
                return name
    return None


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
        row=RowWrite(
            key=key,
            columns={
                "last_processed_timestamp": last_ts,
                "last_file_version": version,
                "last_run_time": datetime.now(tz=timezone.utc).isoformat(),
            },
        ),
    )
