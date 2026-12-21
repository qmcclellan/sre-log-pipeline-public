"""Tests for the StarkGrid evidence adapter and its integration with the pipeline."""

import json
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from src.sre_log_pipeline.adapters.starkgrid import normalize_record
from src.sre_log_pipeline.jsonl_summary import summarize_jsonl
from src.sre_log_pipeline.main import build_parser, process_input_file
from src.sre_log_pipeline.storage import build_manifest

FIXTURE = Path(__file__).parent / "fixtures" / "starkgrid_sample.jsonl"

# ---------------------------------------------------------------------------
# normalize_record — unit tests
# ---------------------------------------------------------------------------


def test_normalize_record_extracts_all_supported_fields():
    record = {
        "runId": "control-870-post-pr354-20260619T170418Z",
        "digPlateId": "DIG-1E5AEB02",
        "traceId": "DIG-1E5AEB02::abc::xlsx::sheet:0",
        "service": "argus",
        "stage": "ARGUS_EXTRACT",
        "failureCode": "ATLAS_IO_FAILURE",
        "failureAction": "DLQ",
        "sourceType": "XLSX",
        "sourcePath": "xlsx-order-guides/example.xlsx",
        "timestamp": "2026-06-19T17:04:18Z",
        "benchmarkStart": "2026-06-19T17:00:00Z",
        "benchmarkEnd": "2026-06-19T17:05:00Z",
        "finalKafkaLag": 0,
        "inputMutationDetected": True,
        "changedInputCount": 3,
        "manifestCollisionCount": 0,
    }

    result = normalize_record(record, source_file="/tmp/events.jsonl", source_line=1)

    assert result["runId"] == "control-870-post-pr354-20260619T170418Z"
    assert result["digPlateId"] == "DIG-1E5AEB02"
    assert result["traceId"] == "DIG-1E5AEB02::abc::xlsx::sheet:0"
    assert result["service"] == "argus"
    assert result["stage"] == "ARGUS_EXTRACT"
    assert result["failureCode"] == "ATLAS_IO_FAILURE"
    assert result["failureAction"] == "DLQ"
    assert result["sourceType"] == "XLSX"
    assert result["sourceFile"] == "/tmp/events.jsonl"
    assert result["sourcePath"] == "xlsx-order-guides/example.xlsx"
    assert result["sourceLine"] == 1
    assert result["timestamp"] == "2026-06-19T17:04:18Z"
    assert result["benchmarkStart"] == "2026-06-19T17:00:00Z"
    assert result["benchmarkEnd"] == "2026-06-19T17:05:00Z"
    assert result["finalKafkaLag"] == 0
    assert result["inputMutationDetected"] is True
    assert result["changedInputCount"] == 3
    assert result["manifestCollisionCount"] == 0


def test_normalize_record_missing_fields_are_none():
    result = normalize_record({})

    assert result["runId"] is None
    assert result["digPlateId"] is None
    assert result["traceId"] is None
    assert result["service"] is None
    assert result["stage"] is None
    assert result["failureCode"] is None
    assert result["failureAction"] is None
    assert result["sourceType"] is None
    assert result["sourceFile"] is None
    assert result["sourcePath"] is None
    assert result["sourceLine"] is None
    assert result["timestamp"] is None
    assert result["benchmarkStart"] is None
    assert result["benchmarkEnd"] is None
    assert result["finalKafkaLag"] is None
    assert result["inputMutationDetected"] is None
    assert result["changedInputCount"] is None
    assert result["manifestCollisionCount"] is None


def test_normalize_record_source_file_and_source_line_come_from_parameters():
    result = normalize_record({}, source_file="/data/events.jsonl", source_line=42)

    assert result["sourceFile"] == "/data/events.jsonl"
    assert result["sourceLine"] == 42


def test_normalize_record_source_file_defaults_to_none():
    result = normalize_record({})
    assert result["sourceFile"] is None


def test_normalize_record_source_line_defaults_to_none():
    result = normalize_record({})
    assert result["sourceLine"] is None


def test_normalize_record_preserves_int_numeric_fields():
    record = {"finalKafkaLag": 7, "changedInputCount": 3, "manifestCollisionCount": 0}
    result = normalize_record(record)

    assert result["finalKafkaLag"] == 7
    assert isinstance(result["finalKafkaLag"], int)
    assert result["changedInputCount"] == 3
    assert result["manifestCollisionCount"] == 0


def test_normalize_record_preserves_float_numeric_fields():
    record = {"finalKafkaLag": 1.5}
    result = normalize_record(record)

    assert result["finalKafkaLag"] == 1.5
    assert isinstance(result["finalKafkaLag"], float)


def test_normalize_record_preserves_boolean_true():
    result = normalize_record({"inputMutationDetected": True})
    assert result["inputMutationDetected"] is True


def test_normalize_record_preserves_boolean_false():
    result = normalize_record({"inputMutationDetected": False})
    assert result["inputMutationDetected"] is False


def test_normalize_record_does_not_place_bool_in_numeric_field():
    # True is a subclass of int; it must not appear in finalKafkaLag
    result = normalize_record({"finalKafkaLag": True})
    assert result["finalKafkaLag"] is None


def test_normalize_record_stringifies_non_string_identifier():
    result = normalize_record({"runId": 12345})
    assert result["runId"] == "12345"
    assert isinstance(result["runId"], str)


def test_normalize_record_stringifies_non_string_path():
    result = normalize_record({"sourcePath": 99})
    assert result["sourcePath"] == "99"


def test_normalize_record_benchmark_fields_only_when_present():
    result_absent = normalize_record({})
    assert result_absent["benchmarkStart"] is None
    assert result_absent["benchmarkEnd"] is None

    result_present = normalize_record(
        {"benchmarkStart": "2026-06-19T17:00:00Z", "benchmarkEnd": "2026-06-19T17:05:00Z"}
    )
    assert result_present["benchmarkStart"] == "2026-06-19T17:00:00Z"
    assert result_present["benchmarkEnd"] == "2026-06-19T17:05:00Z"


# ---------------------------------------------------------------------------
# summarize_jsonl with record_callback — streaming / line provenance
# ---------------------------------------------------------------------------


def test_callback_called_for_included_records(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"t1","service":"argus"}\n'
        '{"traceId":"t2","service":"hermes"}\n',
        encoding="utf-8",
    )

    collected: list[tuple[dict, int | None]] = []
    summarize_jsonl(input_path, record_callback=lambda r, l: collected.append((r, l)))

    assert len(collected) == 2
    assert collected[0][0]["traceId"] == "t1"
    assert collected[1][0]["traceId"] == "t2"


def test_full_scan_source_line_is_one_based(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"service":"argus"}\n'
        '{"service":"hermes"}\n'
        '{"service":"worker"}\n',
        encoding="utf-8",
    )

    lines_seen: list[int | None] = []
    summarize_jsonl(input_path, record_callback=lambda r, l: lines_seen.append(l))

    assert lines_seen == [1, 2, 3]


def test_full_scan_counts_blank_and_malformed_lines_for_source_line(tmp_path):
    # blank line at line 2, malformed at line 3 — valid records are at lines 1 and 4
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"service":"argus"}\n'
        "\n"
        "not-json\n"
        '{"service":"hermes"}\n',
        encoding="utf-8",
    )

    lines_seen: list[int | None] = []
    summarize_jsonl(input_path, record_callback=lambda r, l: lines_seen.append(l))

    assert lines_seen == [1, 4]


def test_tail_scan_source_line_is_null(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"old","service":"argus"}\n'
        '{"traceId":"new","service":"hermes"}\n',
        encoding="utf-8",
    )
    max_bytes = len('{"traceId":"new","service":"hermes"}\n') + 5

    lines_seen: list[int | None] = []
    summarize_jsonl(
        input_path,
        max_bytes_per_file=max_bytes,
        record_callback=lambda r, l: lines_seen.append(l),
    )

    assert all(line is None for line in lines_seen)


def test_malformed_lines_produce_no_callback(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text("not-json\nalso-not-json\n", encoding="utf-8")

    collected: list = []
    summarize_jsonl(input_path, record_callback=lambda r, l: collected.append(r))

    assert collected == []


def test_blank_lines_produce_no_callback(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text("\n\n\n", encoding="utf-8")

    collected: list = []
    summarize_jsonl(input_path, record_callback=lambda r, l: collected.append(r))

    assert collected == []


def test_only_failures_limits_callback_to_included_records(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"ok","service":"argus","status":"ok"}\n'
        '{"traceId":"fail","service":"argus","level":"ERROR"}\n',
        encoding="utf-8",
    )

    collected: list[dict] = []
    summarize_jsonl(
        input_path,
        only_failures=True,
        record_callback=lambda r, l: collected.append(r),
    )

    assert len(collected) == 1
    assert collected[0]["traceId"] == "fail"


# ---------------------------------------------------------------------------
# process_input_file — adapter integration (lineage mode)
# ---------------------------------------------------------------------------


def test_adapter_lineage_writes_normalized_jsonl(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"t1","service":"argus","failureCode":"ERR"}\n',
        encoding="utf-8",
    )

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=tmp_path / "out",
        source_name="test-source",
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=None,
    )

    run_dirs = list((tmp_path / "out" / "test-source" / "runs").iterdir())
    assert len(run_dirs) == 1
    norm_path = run_dirs[0] / "normalized.jsonl"
    assert norm_path.exists()

    records = [json.loads(line) for line in norm_path.read_text(encoding="utf-8").splitlines()]
    assert len(records) == 1
    assert records[0]["traceId"] == "t1"
    assert records[0]["service"] == "argus"
    assert records[0]["failureCode"] == "ERR"


def test_adapter_lineage_writes_latest_normalized_jsonl(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text('{"traceId":"t1"}\n', encoding="utf-8")

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=tmp_path / "out",
        source_name="test-source",
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=None,
    )

    latest_norm = tmp_path / "out" / "test-source" / "latest" / "normalized.jsonl"
    assert latest_norm.exists()


def test_adapter_direct_mode_writes_to_normalized_output(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text('{"traceId":"t1","service":"worker"}\n', encoding="utf-8")
    norm_out = tmp_path / "normalized.jsonl"

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
    )

    assert norm_out.exists()
    record = json.loads(norm_out.read_text(encoding="utf-8").strip())
    assert record["traceId"] == "t1"
    assert record["service"] == "worker"


def test_adapter_direct_mode_source_line_in_normalized_output(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"service":"argus"}\n'
        '{"service":"hermes"}\n',
        encoding="utf-8",
    )
    norm_out = tmp_path / "normalized.jsonl"

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
    )

    records = [json.loads(l) for l in norm_out.read_text(encoding="utf-8").splitlines()]
    assert records[0]["sourceLine"] == 1
    assert records[1]["sourceLine"] == 2


def test_adapter_tail_scan_source_line_is_null_in_normalized_output(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"service":"argus"}\n'
        '{"service":"hermes"}\n',
        encoding="utf-8",
    )
    norm_out = tmp_path / "normalized.jsonl"
    max_bytes = len('{"service":"hermes"}\n') + 5

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=max_bytes,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
    )

    records = [json.loads(l) for l in norm_out.read_text(encoding="utf-8").splitlines()]
    assert all(r["sourceLine"] is None for r in records)


def test_no_adapter_produces_no_normalized_file(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text('{"traceId":"t1"}\n', encoding="utf-8")

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=tmp_path / "out",
        source_name="test-source",
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter=None,
        normalized_output=None,
    )

    run_dirs = list((tmp_path / "out" / "test-source" / "runs").iterdir())
    norm_path = run_dirs[0] / "normalized.jsonl"
    assert not norm_path.exists()


def test_adapter_direct_without_destination_raises():
    with pytest.raises(SystemExit):
        process_input_file(
            input_path=Path("/tmp/nonexistent.jsonl"),
            output=Path("/tmp/summary.json"),
            markdown_output=None,
            output_root=None,
            source_name=None,
            group_by=None,
            sample_limit=10,
            max_bytes_per_file=None,
            only_failures=False,
            adapter="starkgrid",
            normalized_output=None,
        )


# ---------------------------------------------------------------------------
# Summary equivalence — adapter must not change summary semantics
# ---------------------------------------------------------------------------


def test_summary_unchanged_with_adapter(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"t1","module":"argus","error":{"reason":"timeout"}}\n'
        'bad-json\n',
        encoding="utf-8",
    )

    summary_no_adapter = summarize_jsonl(input_path)

    collected: list = []
    summary_with_adapter = summarize_jsonl(
        input_path, record_callback=lambda r, l: collected.append(r)
    )

    assert summary_no_adapter["totalRecords"] == summary_with_adapter["totalRecords"]
    assert summary_no_adapter["invalidRecords"] == summary_with_adapter["invalidRecords"]
    assert summary_no_adapter["groups"] == summary_with_adapter["groups"]
    assert summary_no_adapter["traceSamples"] == summary_with_adapter["traceSamples"]


# ---------------------------------------------------------------------------
# --only-failures interaction
# ---------------------------------------------------------------------------


def test_only_failures_limits_normalized_records(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"ok","status":"ok"}\n'
        '{"traceId":"fail","level":"ERROR"}\n',
        encoding="utf-8",
    )
    norm_out = tmp_path / "normalized.jsonl"

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=True,
        adapter="starkgrid",
        normalized_output=norm_out,
    )

    records = [json.loads(l) for l in norm_out.read_text(encoding="utf-8").splitlines()]
    assert len(records) == 1
    assert records[0]["traceId"] == "fail"


# ---------------------------------------------------------------------------
# Manifest — adapter metadata
# ---------------------------------------------------------------------------


def test_manifest_includes_adapter_metadata():
    manifest = build_manifest(
        summary={
            "inputPath": "/tmp/events.jsonl",
            "totalRecords": 3,
            "invalidRecords": 0,
        },
        source_name="Test Source",
        source_slug="test-source",
        run_id="20260619T170418Z",
        adapter="starkgrid",
        normalized_records=2,
    )

    assert manifest["adapter"] == "starkgrid"
    assert manifest["normalizedJsonl"] == "normalized.jsonl"
    assert manifest["normalizedRecords"] == 2


def test_manifest_unchanged_without_adapter():
    manifest = build_manifest(
        summary={
            "inputPath": "/tmp/events.jsonl",
            "totalRecords": 3,
            "invalidRecords": 0,
        },
        source_name="Test Source",
        source_slug="test-source",
        run_id="20260619T170418Z",
    )

    assert "adapter" not in manifest
    assert "normalizedJsonl" not in manifest
    assert "normalizedRecords" not in manifest


def test_manifest_adapter_count_in_lineage_run(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"t1","service":"argus"}\n'
        '{"traceId":"t2","service":"hermes"}\n',
        encoding="utf-8",
    )

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=tmp_path / "out",
        source_name="test-source",
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=None,
    )

    run_dirs = list((tmp_path / "out" / "test-source" / "runs").iterdir())
    manifest = json.loads((run_dirs[0] / "manifest.json").read_text(encoding="utf-8"))

    assert manifest["adapter"] == "starkgrid"
    assert manifest["normalizedRecords"] == 2


def test_manifest_no_adapter_fields_without_adapter_in_lineage(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text('{"traceId":"t1"}\n', encoding="utf-8")

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=tmp_path / "out",
        source_name="test-source",
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter=None,
        normalized_output=None,
    )

    run_dirs = list((tmp_path / "out" / "test-source" / "runs").iterdir())
    manifest = json.loads((run_dirs[0] / "manifest.json").read_text(encoding="utf-8"))

    assert "adapter" not in manifest
    assert "normalizedJsonl" not in manifest
    assert "normalizedRecords" not in manifest


# ---------------------------------------------------------------------------
# Unknown adapter rejection
# ---------------------------------------------------------------------------


def test_unknown_adapter_rejected_by_parser():
    parser = build_parser()
    with pytest.raises(SystemExit) as exc_info:
        parser.parse_args(["--input", "/tmp/x.jsonl", "--adapter", "unknown"])
    assert exc_info.value.code == 2


def test_known_adapter_accepted_by_parser():
    parser = build_parser()
    args = parser.parse_args(["--input", "/tmp/x.jsonl", "--adapter", "starkgrid"])
    assert args.adapter == "starkgrid"


# ---------------------------------------------------------------------------
# Batch mode
# ---------------------------------------------------------------------------


def test_batch_mode_each_file_gets_normalized_jsonl(tmp_path):
    batch_dir = tmp_path / "batch"
    batch_dir.mkdir()
    (batch_dir / "alpha.jsonl").write_text('{"traceId":"a1","service":"argus"}\n', encoding="utf-8")
    (batch_dir / "beta.jsonl").write_text('{"traceId":"b1","service":"hermes"}\n', encoding="utf-8")

    out_root = tmp_path / "out"

    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input-dir", str(batch_dir),
        "--output-root", str(out_root),
        "--adapter", "starkgrid",
    ]):
        from src.sre_log_pipeline.main import main
        main()

    for slug in ("alpha", "beta"):
        run_dirs = list((out_root / slug / "runs").iterdir())
        assert len(run_dirs) == 1
        norm = run_dirs[0] / "normalized.jsonl"
        assert norm.exists(), f"normalized.jsonl missing for {slug}"
        records = [json.loads(l) for l in norm.read_text(encoding="utf-8").splitlines()]
        assert len(records) == 1


# ---------------------------------------------------------------------------
# Fixture smoke test
# ---------------------------------------------------------------------------


def test_fixture_file_processes_correctly():
    summary = summarize_jsonl(FIXTURE)

    # 3 valid JSON lines, 1 malformed
    assert summary["totalRecords"] == 3
    assert summary["invalidRecords"] == 1


def test_fixture_normalized_output_excludes_malformed(tmp_path):
    norm_out = tmp_path / "normalized.jsonl"

    process_input_file(
        input_path=FIXTURE,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
    )

    records = [json.loads(l) for l in norm_out.read_text(encoding="utf-8").splitlines()]
    assert len(records) == 3  # 3 valid JSON records; malformed line skipped
    assert records[0]["runId"] == "control-870-post-pr354-20260619T170418Z"
    assert records[0]["inputMutationDetected"] is True
    assert records[0]["finalKafkaLag"] == 0


def test_fixture_source_lines_one_based(tmp_path):
    norm_out = tmp_path / "normalized.jsonl"

    process_input_file(
        input_path=FIXTURE,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
    )

    records = [json.loads(l) for l in norm_out.read_text(encoding="utf-8").splitlines()]
    # fixture: valid at lines 1, 2, 3; malformed at line 4
    assert records[0]["sourceLine"] == 1
    assert records[1]["sourceLine"] == 2
    assert records[2]["sourceLine"] == 3


# ---------------------------------------------------------------------------
# Batch mode rejects --normalized-output
# ---------------------------------------------------------------------------


def test_batch_mode_rejects_normalized_output(tmp_path):
    batch_dir = tmp_path / "batch"
    batch_dir.mkdir()
    (batch_dir / "alpha.jsonl").write_text('{"traceId":"a1"}\n', encoding="utf-8")
    out_root = tmp_path / "out"
    norm_path = tmp_path / "combined.jsonl"

    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input-dir", str(batch_dir),
        "--output-root", str(out_root),
        "--adapter", "starkgrid",
        "--normalized-output", str(norm_path),
    ]):
        from src.sre_log_pipeline.main import main
        with pytest.raises(SystemExit) as exc_info:
            main()

    msg = str(exc_info.value)
    assert "--normalized-output is not supported with --input-dir" in msg
    assert "batch mode writes per-source normalized.jsonl files under --output-root" in msg


def test_batch_mode_rejection_before_any_processing(tmp_path):
    batch_dir = tmp_path / "batch"
    batch_dir.mkdir()
    (batch_dir / "alpha.jsonl").write_text('{"traceId":"a1"}\n', encoding="utf-8")
    out_root = tmp_path / "out"
    norm_path = tmp_path / "combined.jsonl"

    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input-dir", str(batch_dir),
        "--output-root", str(out_root),
        "--adapter", "starkgrid",
        "--normalized-output", str(norm_path),
    ]):
        from src.sre_log_pipeline.main import main
        with pytest.raises(SystemExit):
            main()

    # Rejection must fire before any output files are created
    assert not out_root.exists()
    assert not norm_path.exists()


# ---------------------------------------------------------------------------
# Invalid max_bytes_per_file leaves no partial output
# ---------------------------------------------------------------------------


def test_invalid_max_bytes_raises_before_output(tmp_path):
    input_file = tmp_path / "events.jsonl"
    input_file.write_text('{"traceId":"t1"}\n', encoding="utf-8")
    norm_out = tmp_path / "normalized.jsonl"

    with pytest.raises(ValueError, match="max_bytes_per_file must be greater than zero"):
        process_input_file(
            input_path=input_file,
            output=tmp_path / "summary.json",
            markdown_output=None,
            output_root=None,
            source_name=None,
            group_by=None,
            sample_limit=10,
            max_bytes_per_file=0,
            only_failures=False,
            adapter="starkgrid",
            normalized_output=norm_out,
        )


def test_invalid_max_bytes_leaves_no_normalized_file(tmp_path):
    input_file = tmp_path / "events.jsonl"
    input_file.write_text('{"traceId":"t1"}\n', encoding="utf-8")
    norm_out = tmp_path / "normalized.jsonl"

    with pytest.raises(ValueError):
        process_input_file(
            input_path=input_file,
            output=tmp_path / "summary.json",
            markdown_output=None,
            output_root=None,
            source_name=None,
            group_by=None,
            sample_limit=10,
            max_bytes_per_file=0,
            only_failures=False,
            adapter="starkgrid",
            normalized_output=norm_out,
        )

    assert not norm_out.exists()


def test_invalid_max_bytes_leaves_no_evidence_bundle(tmp_path):
    input_file = tmp_path / "events.jsonl"
    input_file.write_text('{"traceId":"t1"}\n', encoding="utf-8")
    out_root = tmp_path / "out"

    with pytest.raises(ValueError):
        process_input_file(
            input_path=input_file,
            output=tmp_path / "summary.json",
            markdown_output=None,
            output_root=out_root,
            source_name="events",
            group_by=None,
            sample_limit=10,
            max_bytes_per_file=0,
            only_failures=False,
            adapter="starkgrid",
            normalized_output=None,
        )

    # No run directory, no evidence bundle of any kind should exist
    assert not out_root.exists()
