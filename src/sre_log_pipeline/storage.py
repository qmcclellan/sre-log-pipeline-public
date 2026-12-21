import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def slugify(value: str) -> str:
    value = value.strip().lower()
    value = re.sub(r"[^a-z0-9]+", "-", value)
    return value.strip("-") or "unknown-source"


def infer_source_name(input_path: Path) -> str:
    if input_path.name:
        return slugify(input_path.stem)
    return "unknown-source"


def make_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def resolve_output_paths(
    input_path: Path,
    output_root: Path,
    source_name: str | None = None,
) -> tuple[Path, Path]:
    source_slug = slugify(source_name) if source_name else infer_source_name(input_path)
    source_dir = output_root / source_slug

    return (
        source_dir / "summary.json",
        source_dir / "summary.md",
    )


def resolve_lineage_paths(
    input_path: Path,
    output_root: Path,
    source_name: str | None = None,
    run_id: str | None = None,
) -> dict[str, Path | str]:
    source_slug = slugify(source_name) if source_name else infer_source_name(input_path)
    run_id = run_id or make_run_id()

    source_dir = output_root / source_slug
    latest_dir = source_dir / "latest"
    run_dir = source_dir / "runs" / run_id

    return {
        "source_slug": source_slug,
        "run_id": run_id,
        "latest_dir": latest_dir,
        "run_dir": run_dir,
        "latest_json": latest_dir / "summary.json",
        "latest_markdown": latest_dir / "summary.md",
        "run_json": run_dir / "summary.json",
        "run_markdown": run_dir / "summary.md",
        "manifest": run_dir / "manifest.json",
        "normalized_run": run_dir / "normalized.jsonl",
        "normalized_latest": latest_dir / "normalized.jsonl",
        "incident_run": run_dir / "incident-evidence.json",
        "incident_latest": latest_dir / "incident-evidence.json",
    }


def build_manifest(
    summary: dict[str, Any],
    source_name: str | None,
    source_slug: str,
    run_id: str,
    adapter: str | None = None,
    normalized_records: int | None = None,
    incident_count: int | None = None,
    incident_schema_version: str | None = None,
) -> dict[str, Any]:
    manifest = {
        "tool": "sre-log-pipeline",
        "sourceName": source_name or source_slug,
        "sourceSlug": source_slug,
        "runId": run_id,
        "inputPath": summary["inputPath"],
        "totalRecords": summary["totalRecords"],
        "invalidRecords": summary["invalidRecords"],
        "summaryJson": "summary.json",
        "summaryMarkdown": "summary.md",
        "manifest": "manifest.json",
    }

    for field in (
        "scanMode",
        "originalBytes",
        "scannedBytes",
        "maxBytesPerFile",
        "truncated",
        "includedRecords",
        "filteredRecords",
        "onlyFailures",
    ):
        if field in summary:
            manifest[field] = summary[field]

    if adapter is not None:
        manifest["adapter"] = adapter
        manifest["normalizedJsonl"] = "normalized.jsonl"
        manifest["incidentEvidenceFile"] = "incident-evidence.json"
        if normalized_records is not None:
            manifest["normalizedRecords"] = normalized_records
        if incident_count is not None:
            manifest["incidentCount"] = incident_count
        if incident_schema_version is not None:
            manifest["incidentSchemaVersion"] = incident_schema_version

    for field in (
        "benchmarkWindow",
        "benchmarkIncludedRecords",
        "benchmarkExcludedRecords",
        "benchmarkMissingTimestampRecords",
        "benchmarkInvalidTimestampRecords",
    ):
        if field in summary:
            manifest[field] = summary[field]

    return manifest


def write_manifest(manifest: dict[str, Any], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
