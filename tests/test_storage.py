from pathlib import Path

from src.sre_log_pipeline.storage import infer_source_name, resolve_output_paths, slugify


def test_slugify():
    assert slugify("StarkGrid DLQ!") == "starkgrid-dlq"


def test_infer_source_name():
    assert infer_source_name(Path("/tmp/starkgrid-dlq.jsonl")) == "starkgrid-dlq"


def test_resolve_output_paths_with_source_name(tmp_path):
    json_path, markdown_path = resolve_output_paths(
        input_path=Path("/tmp/input.jsonl"),
        output_root=tmp_path,
        source_name="StarkGrid DLQ",
    )

    assert json_path == tmp_path / "starkgrid-dlq" / "summary.json"
    assert markdown_path == tmp_path / "starkgrid-dlq" / "summary.md"


def test_resolve_lineage_paths(tmp_path):
    from src.sre_log_pipeline.storage import resolve_lineage_paths

    paths = resolve_lineage_paths(
        input_path=Path("/tmp/input.jsonl"),
        output_root=tmp_path,
        source_name="StarkGrid DLQ",
        run_id="20260609T150000Z",
    )

    assert paths["source_slug"] == "starkgrid-dlq"
    assert paths["run_id"] == "20260609T150000Z"
    assert paths["latest_json"] == tmp_path / "starkgrid-dlq" / "latest" / "summary.json"
    assert paths["latest_markdown"] == tmp_path / "starkgrid-dlq" / "latest" / "summary.md"
    assert paths["run_json"] == tmp_path / "starkgrid-dlq" / "runs" / "20260609T150000Z" / "summary.json"
    assert paths["run_markdown"] == tmp_path / "starkgrid-dlq" / "runs" / "20260609T150000Z" / "summary.md"
    assert paths["manifest"] == tmp_path / "starkgrid-dlq" / "runs" / "20260609T150000Z" / "manifest.json"


def test_build_manifest():
    from src.sre_log_pipeline.storage import build_manifest

    manifest = build_manifest(
        summary={
            "inputPath": "/tmp/input.jsonl",
            "totalRecords": 4,
            "invalidRecords": 1,
        },
        source_name="StarkGrid DLQ",
        source_slug="starkgrid-dlq",
        run_id="20260609T150000Z",
    )

    assert manifest["tool"] == "sre-log-pipeline"
    assert manifest["sourceName"] == "StarkGrid DLQ"
    assert manifest["sourceSlug"] == "starkgrid-dlq"
    assert manifest["runId"] == "20260609T150000Z"
    assert manifest["totalRecords"] == 4
    assert manifest["invalidRecords"] == 1


def test_build_manifest_includes_scan_metadata():
    from src.sre_log_pipeline.storage import build_manifest

    manifest = build_manifest(
        summary={
            "inputPath": "/tmp/input.jsonl",
            "totalRecords": 4,
            "invalidRecords": 1,
            "scanMode": "tail",
            "originalBytes": 4096,
            "scannedBytes": 1024,
            "maxBytesPerFile": 1024,
            "truncated": True,
        },
        source_name="Large Evidence Export",
        source_slug="large-evidence-export",
        run_id="20260609T150000Z",
    )

    assert manifest["scanMode"] == "tail"
    assert manifest["originalBytes"] == 4096
    assert manifest["scannedBytes"] == 1024
    assert manifest["maxBytesPerFile"] == 1024
    assert manifest["truncated"] is True


def test_build_manifest_includes_filter_metadata():
    from src.sre_log_pipeline.storage import build_manifest

    manifest = build_manifest(
        summary={
            "inputPath": "/tmp/input.jsonl",
            "totalRecords": 20,
            "includedRecords": 3,
            "filteredRecords": 17,
            "onlyFailures": True,
            "invalidRecords": 1,
        },
        source_name="Large Evidence Export",
        source_slug="large-evidence-export",
        run_id="20260609T150000Z",
    )

    assert manifest["includedRecords"] == 3
    assert manifest["filteredRecords"] == 17
    assert manifest["onlyFailures"] is True
