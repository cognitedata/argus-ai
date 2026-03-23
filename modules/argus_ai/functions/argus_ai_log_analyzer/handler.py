from __future__ import annotations

import json
import re
from enum import Enum
from pathlib import Path
from urllib.request import urlopen

import yaml
from cognite.client import CogniteClient
from cognite.client.data_classes.agents import Message
from cognite.client.data_classes.data_modeling import (
    NodeApply,
    NodeId,
    NodeOrEdgeData,
    ViewId,
)
from cognite.client.data_classes.filters import Equals

COGNITE_ACTIVITY_SOURCE = ViewId("cdf_cdm", "CogniteActivity", "v1")


class AnalysisCategory(str, Enum):
    connectivity = "connectivity"
    authentication = "authentication"
    configuration = "configuration"
    timeout = "timeout"
    data_quality = "data_quality"
    resource = "resource"
    unknown = "unknown"
    no_issues = "no_issues"


class AnalysisSeverity(str, Enum):
    critical = "critical"
    high = "high"
    medium = "medium"
    low = "low"


def _load_rca_catalog() -> dict[str, str]:
    """Load the RCA catalog from the YAML file packaged alongside this handler."""
    catalog_path = Path(__file__).parent / "extractor_rca_catalog.yaml"
    with open(catalog_path) as f:
        data = yaml.safe_load(f)
    catalog = {}
    for section in data.get("pi_extractor_root_cause_catalog", {}).values():
        for entry in section:
            catalog[entry["code"]] = entry["name"]
    return catalog


ROOT_CAUSE_CATALOG = _load_rca_catalog()

VALID_ROOT_CAUSE_CODES = set(ROOT_CAUSE_CATALOG) | {"UNKNOWN"}


def _format_catalog_for_prompt() -> str:
    return "\n".join(f"  {code}: {name}" for code, name in ROOT_CAUSE_CATALOG.items())


PROMPT_TEMPLATE = """\
Analyze this extractor log from pipeline {pipeline_eid}.
The run status was: {run_status} ({error_count} errors, {warning_count} warnings).

Respond ONLY with a JSON object (no markdown fences, no explanation) with these fields:
- title: short issue title (max 100 chars)
- summary: 1-2 sentence summary
- extended_description: detailed analysis of what happened and why
- category: one of [connectivity, authentication, configuration, timeout, data_quality, resource, unknown, no_issues]
- severity: one of [critical, high, medium, low]
- root_cause_code: one of the catalog codes listed below, or "UNKNOWN" if none match
- root_cause_description: free-text explanation of the identified root cause
- recommended_action: suggested remediation steps

Root cause catalog codes:
{rca_catalog}

Log content:
{log_content}"""


def handle(client: CogniteClient, data: dict) -> dict:
    """Sends unprocessed ArgusAILogChunkFile content to an Atlas AI agent and
    stores structured analysis results as CDM LogAnalysis nodes."""

    agent_eid = data["agent_external_id"]
    schema_space = data["schema_space"]
    source_space = data["source_space"]
    target_space = data.get("target_space", source_space)
    pipeline_eid = data["extraction_pipeline_eid"]

    chunk_view = ViewId(schema_space, "ArgusAILogChunkFile", "v1")
    analysis_view = ViewId(schema_space, "ArgusAILogAnalysis", "v1")

    max_chunks: int | None = data.get("max_chunks")
    chunks = _list_all_chunks(client, chunk_view, source_space, pipeline_eid, max_chunks)
    if not chunks:
        print("No ArgusAILogChunkFile nodes found")
        return {"status": "no_chunks", "analyzed": 0}

    print(f"Found {len(chunks)} ArgusAILogChunkFile nodes")

    analyzed_set = _get_analyzed_chunk_ids(client, analysis_view, target_space)
    print(f"Already analyzed: {len(analyzed_set)}")

    created = []
    skipped = 0
    errors = []

    for chunk in chunks:
        chunk_eid = chunk.external_id
        if chunk_eid in analyzed_set:
            skipped += 1
            continue

        chunk_props = _get_chunk_properties(chunk, chunk_view)
        if chunk_props is None:
            print(f"Skipping {chunk_eid}: no LogChunkFile properties")
            continue

        print(f"Analyzing chunk: {chunk_eid}")

        if _is_clean_run(chunk_props):
            analysis = _no_issues_analysis()
        else:
            try:
                content = _download_file_content(client, NodeId(chunk.space, chunk_eid))
            except Exception as exc:
                msg = f"Failed to download {chunk_eid}: {exc}"
                print(msg)
                errors.append(msg)
                continue

            prompt = PROMPT_TEMPLATE.format(
                pipeline_eid=chunk_props.get("extraction_pipeline_eid", "UNKNOWN"),
                run_status=chunk_props.get("run_status", "unknown"),
                error_count=chunk_props.get("error_count", 0),
                warning_count=chunk_props.get("warning_count", 0),
                rca_catalog=_format_catalog_for_prompt(),
                log_content=content,
            )

            try:
                response = client.agents.chat(
                    agent_external_id=agent_eid,
                    messages=Message(prompt),
                )
                analysis = _parse_agent_response(response.text)
            except Exception as exc:
                msg = f"Agent error for {chunk_eid}: {exc}"
                print(msg)
                errors.append(msg)
                continue

        analysis_eid = f"analysis_{chunk_eid}"
        _create_analysis_node(
            client=client,
            target_space=target_space,
            schema_space=schema_space,
            analysis_view=analysis_view,
            analysis_eid=analysis_eid,
            analysis=analysis,
            chunk_eid=chunk_eid,
            chunk_props=chunk_props,
            agent_eid=agent_eid,
        )
        created.append(analysis_eid)
        print(f"Created analysis node: {analysis_eid}")

    return {
        "status": "ok",
        "total_chunks": len(chunks),
        "analyzed": len(created),
        "skipped_existing": skipped,
        "errors": errors,
        "created": created,
    }


# ---------------------------------------------------------------------------
# Chunk listing
# ---------------------------------------------------------------------------


def _list_all_chunks(
    client: CogniteClient,
    chunk_view: ViewId,
    space: str,
    pipeline_eid: str,
    max_chunks: int | None = None,
) -> list:
    """List ArgusAILogChunkFile nodes filtered by extraction pipeline."""
    result = client.data_modeling.instances.list(
        instance_type="node",
        sources=[chunk_view],
        space=space,
        filter=Equals(
            chunk_view.as_property_ref("extraction_pipeline_eid"),
            pipeline_eid,
        ),
        limit=max_chunks if max_chunks is not None else -1,
    )
    return list(result)


# ---------------------------------------------------------------------------
# Idempotency check
# ---------------------------------------------------------------------------


def _get_analyzed_chunk_ids(
    client: CogniteClient, analysis_view: ViewId, space: str
) -> set[str]:
    """Return the set of chunk external_ids that already have an analysis node."""
    result = client.data_modeling.instances.list(
        instance_type="node",
        sources=[analysis_view],
        space=space,
        limit=-1,
    )
    analyzed = set()
    for node in result:
        props = _get_node_properties(node, analysis_view)
        if props and props.get("source_chunk_external_id"):
            analyzed.add(props["source_chunk_external_id"])
    return analyzed


# ---------------------------------------------------------------------------
# Property helpers
# ---------------------------------------------------------------------------


def _get_chunk_properties(node, view: ViewId) -> dict | None:
    return _get_node_properties(node, view)


def _get_node_properties(node, view: ViewId) -> dict | None:
    """Extract properties dict for a given view from a node."""
    if not hasattr(node, "properties") or not node.properties:
        return None
    return node.properties.get(view)


# ---------------------------------------------------------------------------
# File download
# ---------------------------------------------------------------------------


def _download_file_content(client: CogniteClient, node_id: NodeId) -> str:
    """Download file content in-memory via a CDM instance ID."""
    urls = client.files.retrieve_download_urls(instance_id=node_id)
    download_url = next(iter(urls.values()))
    with urlopen(download_url) as resp:
        return resp.read().decode("utf-8", errors="replace")


# ---------------------------------------------------------------------------
# Atlas AI interaction
# ---------------------------------------------------------------------------

_JSON_BLOCK_RE = re.compile(r"```(?:json)?\s*(.*?)```", re.DOTALL)

ANALYSIS_DEFAULTS = {
    "title": "Untitled Analysis",
    "summary": "",
    "extended_description": "",
    "category": AnalysisCategory.unknown.value,
    "severity": AnalysisSeverity.medium.value,
    "root_cause_code": "UNKNOWN",
    "root_cause_description": "",
    "recommended_action": "",
}


def _parse_agent_response(text: str | None) -> dict:
    """Parse structured JSON from the agent's text response.

    Handles both raw JSON and JSON wrapped in markdown code fences.
    Falls back to defaults for missing or invalid fields.
    """
    if not text:
        return dict(ANALYSIS_DEFAULTS)

    raw = text.strip()

    fence_match = _JSON_BLOCK_RE.search(raw)
    if fence_match:
        raw = fence_match.group(1).strip()

    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return {
            **ANALYSIS_DEFAULTS,
            "title": "Parse Error",
            "summary": "Could not parse agent response as JSON.",
            "extended_description": text,
        }

    result = {}
    for key, default in ANALYSIS_DEFAULTS.items():
        result[key] = parsed.get(key, default)

    try:
        result["category"] = AnalysisCategory(result["category"]).value
    except ValueError:
        result["category"] = ANALYSIS_DEFAULTS["category"]

    try:
        result["severity"] = AnalysisSeverity(result["severity"]).value
    except ValueError:
        result["severity"] = ANALYSIS_DEFAULTS["severity"]

    code = result.get("root_cause_code", "UNKNOWN")
    if code not in VALID_ROOT_CAUSE_CODES:
        if not result.get("root_cause_description"):
            result["root_cause_description"] = code
        result["root_cause_code"] = "UNKNOWN"

    return result


def _is_clean_run(chunk_props: dict) -> bool:
    """Return True when the chunk represents a clean run with no errors or warnings."""
    return (
        chunk_props.get("run_status") == "clean"
        and int(chunk_props.get("error_count", 1)) == 0
        and int(chunk_props.get("warning_count", 1)) == 0
    )


def _no_issues_analysis() -> dict:
    """Return the standard analysis dict for a clean run."""
    return {
        "title": "No issues",
        "summary": "",
        "extended_description": "",
        "category": AnalysisCategory.no_issues.value,
        "severity": None,
        "root_cause_code": "UNKNOWN",
        "root_cause_description": "N/A",
        "recommended_action": "N/A",
    }


# ---------------------------------------------------------------------------
# Node creation
# ---------------------------------------------------------------------------


def _create_analysis_node(
    client: CogniteClient,
    target_space: str,
    schema_space: str,
    analysis_view: ViewId,
    analysis_eid: str,
    analysis: dict,
    chunk_eid: str,
    chunk_props: dict,
    agent_eid: str,
) -> None:
    """Create a CDM node implementing CogniteActivity + LogAnalysis."""
    start_time = chunk_props.get("run_start_time")
    end_time = chunk_props.get("run_end_time")

    node = NodeApply(
        space=target_space,
        external_id=analysis_eid,
        sources=[
            NodeOrEdgeData(
                source=COGNITE_ACTIVITY_SOURCE,
                properties={
                    "name": analysis["title"],
                    "description": analysis["summary"],
                    "startTime": start_time,
                    "endTime": end_time,
                },
            ),
            NodeOrEdgeData(
                source=analysis_view,
                properties={
                    "title": analysis["title"],
                    "summary": analysis["summary"],
                    "extended_description": analysis["extended_description"],
                    "category": analysis["category"],
                    "severity": analysis["severity"],
                    "root_cause_code": analysis["root_cause_code"],
                    "root_cause_description": analysis["root_cause_description"],
                    "recommended_action": analysis["recommended_action"],
                    "source_chunk_external_id": chunk_eid,
                    "extraction_pipeline_eid": chunk_props.get(
                        "extraction_pipeline_eid", ""
                    ),
                    "agent_external_id": agent_eid,
                },
            ),
        ],
    )
    client.data_modeling.instances.apply(nodes=[node])
