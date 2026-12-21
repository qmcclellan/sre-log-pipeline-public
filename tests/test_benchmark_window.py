"""Tests for Milestone 1B: timezone-aware benchmark-window filtering."""

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

from src.sre_log_pipeline.main import build_parser, process_input_file
from src.sre_log_pipeline.timestamp import (
    classify_timestamp,
    format_utc_datetime,
    parse_aware_datetime,
)

BENCH_FIXTURE = Path(__file__).parent / "fixtures" / "starkgrid_benchmark_window.jsonl"

# Sanitized benchmark window used throughout this suite
BENCH_START = "2026-06-19T17:06:46Z"
BENCH_END = "2026-06-19T18:13:41Z"


def _parsed_start() -> datetime:
    return parse_aware_datetime(BENCH_START)


def _parsed_end() -> datetime:
    return parse_aware_datetime(BENCH_END)


def _run_with_window(
    tmp_path: Path,
    records: list[dict],
    *,
    only_failures: bool = False,
) -> tuple[list[dict], dict]:
    """Write records to JSONL, run process_input_file with the benchmark window,
    and return (normalized_records, summary)."""
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        "\n".join(json.dumps(r) for r in records) + "\n",
        encoding="utf-8",
    )
    norm_out = tmp_path / "normalized.jsonl"
    summary_out = tmp_path / "summary.json"

    process_input_file(
        input_path=input_path,
        output=summary_out,
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=only_failures,
        adapter="starkgrid",
        normalized_output=norm_out,
        benchmark_start=_parsed_start(),
        benchmark_end=_parsed_end(),
    )

    norm_records = [
        json.loads(line)
        for line in norm_out.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    summary = json.loads(summary_out.read_text(encoding="utf-8"))
    return norm_records, summary


# ---------------------------------------------------------------------------
# parse_aware_datetime — unit coverage
# ---------------------------------------------------------------------------

def test_parse_utc_z():
    dt = parse_aware_datetime("2026-06-19T17:06:46Z")
    assert dt == datetime(2026, 6, 19, 17, 6, 46, tzinfo=timezone.utc)


def test_parse_utc_offset():
    dt = parse_aware_datetime("2026-06-19T17:06:46+00:00")
    assert dt == datetime(2026, 6, 19, 17, 6, 46, tzinfo=timezone.utc)


def test_parse_non_utc_offset():
    dt = parse_aware_datetime("2026-06-19T13:06:46-04:00")
    assert dt == datetime(2026, 6, 19, 17, 6, 46, tzinfo=timezone.utc)


def test_parse_with_milliseconds():
    dt = parse_aware_datetime("2026-06-19T17:06:46.123Z")
    assert dt.tzinfo is not None
    assert dt.year == 2026


def test_parse_naive_raises():
    with pytest.raises(ValueError, match="[Nn]aive"):
        parse_aware_datetime("2026-06-19T17:06:46")


def test_parse_malformed_raises():
    with pytest.raises(ValueError):
        parse_aware_datetime("not-a-timestamp")


def test_parse_empty_raises():
    with pytest.raises(ValueError):
        parse_aware_datetime("")


# ---------------------------------------------------------------------------
# classify_timestamp — unit coverage
# ---------------------------------------------------------------------------

def test_classify_inside():
    assert classify_timestamp("2026-06-19T17:30:00Z", _parsed_start(), _parsed_end()) == "included"


def test_classify_exactly_at_start():
    assert classify_timestamp(BENCH_START, _parsed_start(), _parsed_end()) == "included"


def test_classify_exactly_at_end():
    assert classify_timestamp(BENCH_END, _parsed_start(), _parsed_end()) == "included"


def test_classify_before():
    assert classify_timestamp("2026-06-19T17:06:45Z", _parsed_start(), _parsed_end()) == "excluded"


def test_classify_after():
    assert classify_timestamp("2026-06-19T18:13:42Z", _parsed_start(), _parsed_end()) == "excluded"


def test_classify_none_is_missing():
    assert classify_timestamp(None, _parsed_start(), _parsed_end()) == "missing"


def test_classify_malformed_is_invalid():
    assert classify_timestamp("not-a-date", _parsed_start(), _parsed_end()) == "invalid"


def test_classify_naive_is_invalid():
    assert classify_timestamp("2026-06-19T17:30:00", _parsed_start(), _parsed_end()) == "invalid"


def test_classify_non_utc_offset_in_window():
    # 2026-06-19T13:06:46-04:00 == 2026-06-19T17:06:46Z == window start
    assert classify_timestamp("2026-06-19T13:06:46-04:00", _parsed_start(), _parsed_end()) == "included"


# ---------------------------------------------------------------------------
# 1. CLI requires --benchmark-start and --benchmark-end together
# ---------------------------------------------------------------------------

def test_cli_start_without_end_rejected(tmp_path):
    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input", str(tmp_path / "x.jsonl"),
        "--adapter", "starkgrid",
        "--normalized-output", str(tmp_path / "norm.jsonl"),
        "--benchmark-start", BENCH_START,
    ]):
        with pytest.raises(SystemExit) as exc_info:
            from src.sre_log_pipeline.main import main
            main()
    assert exc_info.value.code == 2


def test_cli_end_without_start_rejected(tmp_path):
    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input", str(tmp_path / "x.jsonl"),
        "--adapter", "starkgrid",
        "--normalized-output", str(tmp_path / "norm.jsonl"),
        "--benchmark-end", BENCH_END,
    ]):
        with pytest.raises(SystemExit) as exc_info:
            from src.sre_log_pipeline.main import main
            main()
    assert exc_info.value.code == 2


# ---------------------------------------------------------------------------
# 2. Benchmark flags require --adapter starkgrid
# ---------------------------------------------------------------------------

def test_cli_benchmark_without_adapter_rejected(tmp_path):
    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input", str(tmp_path / "x.jsonl"),
        "--output", str(tmp_path / "summary.json"),
        "--benchmark-start", BENCH_START,
        "--benchmark-end", BENCH_END,
    ]):
        with pytest.raises(SystemExit) as exc_info:
            from src.sre_log_pipeline.main import main
            main()
    assert exc_info.value.code == 2


# ---------------------------------------------------------------------------
# 3. Invalid start timestamp is rejected
# ---------------------------------------------------------------------------

def test_cli_invalid_start_rejected(tmp_path):
    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input", str(tmp_path / "x.jsonl"),
        "--adapter", "starkgrid",
        "--normalized-output", str(tmp_path / "norm.jsonl"),
        "--benchmark-start", "not-a-timestamp",
        "--benchmark-end", BENCH_END,
    ]):
        with pytest.raises(SystemExit) as exc_info:
            from src.sre_log_pipeline.main import main
            main()
    assert exc_info.value.code == 2


# ---------------------------------------------------------------------------
# 4. Invalid end timestamp is rejected
# ---------------------------------------------------------------------------

def test_cli_invalid_end_rejected(tmp_path):
    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input", str(tmp_path / "x.jsonl"),
        "--adapter", "starkgrid",
        "--normalized-output", str(tmp_path / "norm.jsonl"),
        "--benchmark-start", BENCH_START,
        "--benchmark-end", "not-a-timestamp",
    ]):
        with pytest.raises(SystemExit) as exc_info:
            from src.sre_log_pipeline.main import main
            main()
    assert exc_info.value.code == 2


# ---------------------------------------------------------------------------
# 5. Naive start timestamp is rejected
# ---------------------------------------------------------------------------

def test_cli_naive_start_rejected(tmp_path):
    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input", str(tmp_path / "x.jsonl"),
        "--adapter", "starkgrid",
        "--normalized-output", str(tmp_path / "norm.jsonl"),
        "--benchmark-start", "2026-06-19T17:06:46",
        "--benchmark-end", BENCH_END,
    ]):
        with pytest.raises(SystemExit) as exc_info:
            from src.sre_log_pipeline.main import main
            main()
    assert exc_info.value.code == 2


# ---------------------------------------------------------------------------
# 6. Naive end timestamp is rejected
# ---------------------------------------------------------------------------

def test_cli_naive_end_rejected(tmp_path):
    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input", str(tmp_path / "x.jsonl"),
        "--adapter", "starkgrid",
        "--normalized-output", str(tmp_path / "norm.jsonl"),
        "--benchmark-start", BENCH_START,
        "--benchmark-end", "2026-06-19T18:13:41",
    ]):
        with pytest.raises(SystemExit) as exc_info:
            from src.sre_log_pipeline.main import main
            main()
    assert exc_info.value.code == 2


# ---------------------------------------------------------------------------
# 7. Start after end is rejected
# ---------------------------------------------------------------------------

def test_cli_start_after_end_rejected(tmp_path):
    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input", str(tmp_path / "x.jsonl"),
        "--adapter", "starkgrid",
        "--normalized-output", str(tmp_path / "norm.jsonl"),
        "--benchmark-start", BENCH_END,
        "--benchmark-end", BENCH_START,
    ]):
        with pytest.raises(SystemExit) as exc_info:
            from src.sre_log_pipeline.main import main
            main()
    assert exc_info.value.code == 2


# ---------------------------------------------------------------------------
# 8. Validation occurs before output creation
# ---------------------------------------------------------------------------

def test_invalid_start_no_output_created(tmp_path):
    out_root = tmp_path / "out"
    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input", str(tmp_path / "x.jsonl"),
        "--output-root", str(out_root),
        "--adapter", "starkgrid",
        "--benchmark-start", "bad-timestamp",
        "--benchmark-end", BENCH_END,
    ]):
        with pytest.raises(SystemExit) as exc_info:
            from src.sre_log_pipeline.main import main
            main()
    assert exc_info.value.code == 2
    assert not out_root.exists()


def test_start_after_end_no_output_created(tmp_path):
    out_root = tmp_path / "out"
    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input", str(tmp_path / "x.jsonl"),
        "--output-root", str(out_root),
        "--adapter", "starkgrid",
        "--benchmark-start", BENCH_END,
        "--benchmark-end", BENCH_START,
    ]):
        with pytest.raises(SystemExit):
            from src.sre_log_pipeline.main import main
            main()
    assert not out_root.exists()


# ---------------------------------------------------------------------------
# 9. Event exactly at start is included
# ---------------------------------------------------------------------------

def test_event_at_start_included(tmp_path):
    records, summary = _run_with_window(
        tmp_path, [{"traceId": "t", "timestamp": BENCH_START}]
    )
    assert len(records) == 1
    assert summary["benchmarkIncludedRecords"] == 1
    assert summary["benchmarkExcludedRecords"] == 0


# ---------------------------------------------------------------------------
# 10. Event exactly at end is included
# ---------------------------------------------------------------------------

def test_event_at_end_included(tmp_path):
    records, summary = _run_with_window(
        tmp_path, [{"traceId": "t", "timestamp": BENCH_END}]
    )
    assert len(records) == 1
    assert summary["benchmarkIncludedRecords"] == 1
    assert summary["benchmarkExcludedRecords"] == 0


# ---------------------------------------------------------------------------
# 11. Event inside interval is included
# ---------------------------------------------------------------------------

def test_event_inside_included(tmp_path):
    records, summary = _run_with_window(
        tmp_path, [{"traceId": "t", "timestamp": "2026-06-19T17:30:00Z"}]
    )
    assert len(records) == 1
    assert summary["benchmarkIncludedRecords"] == 1


# ---------------------------------------------------------------------------
# 12. Event before start is excluded
# ---------------------------------------------------------------------------

def test_event_before_start_excluded(tmp_path):
    records, summary = _run_with_window(
        tmp_path, [{"traceId": "t", "timestamp": "2026-06-19T17:06:45Z"}]
    )
    assert len(records) == 0
    assert summary["benchmarkExcludedRecords"] == 1
    assert summary["benchmarkIncludedRecords"] == 0


# ---------------------------------------------------------------------------
# 13. Event after end is excluded
# ---------------------------------------------------------------------------

def test_event_after_end_excluded(tmp_path):
    records, summary = _run_with_window(
        tmp_path, [{"traceId": "t", "timestamp": "2026-06-19T18:13:42Z"}]
    )
    assert len(records) == 0
    assert summary["benchmarkExcludedRecords"] == 1


# ---------------------------------------------------------------------------
# 14. Non-UTC offset equivalent to an in-window UTC time is included
# ---------------------------------------------------------------------------

def test_non_utc_offset_in_window_included(tmp_path):
    # 2026-06-19T13:06:46-04:00 == 2026-06-19T17:06:46Z == exactly at window start
    records, summary = _run_with_window(
        tmp_path, [{"traceId": "t", "timestamp": "2026-06-19T13:06:46-04:00"}]
    )
    assert len(records) == 1
    assert summary["benchmarkIncludedRecords"] == 1


# ---------------------------------------------------------------------------
# 15. Missing timestamp is classified as missing
# ---------------------------------------------------------------------------

def test_missing_timestamp_classified(tmp_path):
    _, summary = _run_with_window(tmp_path, [{"traceId": "t"}])
    assert summary["benchmarkMissingTimestampRecords"] == 1
    assert summary["benchmarkIncludedRecords"] == 0
    assert summary["benchmarkExcludedRecords"] == 0
    assert summary["benchmarkInvalidTimestampRecords"] == 0


# ---------------------------------------------------------------------------
# 16. Malformed timestamp is classified as invalid
# ---------------------------------------------------------------------------

def test_malformed_event_timestamp_classified_invalid(tmp_path):
    _, summary = _run_with_window(
        tmp_path, [{"traceId": "t", "timestamp": "not-a-date"}]
    )
    assert summary["benchmarkInvalidTimestampRecords"] == 1
    assert summary["benchmarkMissingTimestampRecords"] == 0


# ---------------------------------------------------------------------------
# 17. Naive event timestamp is classified as invalid
# ---------------------------------------------------------------------------

def test_naive_event_timestamp_classified_invalid(tmp_path):
    _, summary = _run_with_window(
        tmp_path, [{"traceId": "t", "timestamp": "2026-06-19T17:30:00"}]
    )
    assert summary["benchmarkInvalidTimestampRecords"] == 1
    assert summary["benchmarkMissingTimestampRecords"] == 0


# ---------------------------------------------------------------------------
# 18. CLI window overrides input benchmarkStart and benchmarkEnd
# ---------------------------------------------------------------------------

def test_cli_window_overrides_input_benchmark_fields(tmp_path):
    records, _ = _run_with_window(
        tmp_path,
        [{
            "traceId": "t",
            "timestamp": "2026-06-19T17:30:00Z",
            "benchmarkStart": "2099-01-01T00:00:00Z",
            "benchmarkEnd": "2099-01-01T01:00:00Z",
        }],
    )
    assert len(records) == 1
    assert records[0]["benchmarkStart"] == BENCH_START
    assert records[0]["benchmarkEnd"] == BENCH_END


# ---------------------------------------------------------------------------
# 19. Benchmark summary counters are correct (full fixture)
# ---------------------------------------------------------------------------

def test_benchmark_summary_counters_full_fixture(tmp_path):
    norm_out = tmp_path / "normalized.jsonl"
    summary_out = tmp_path / "summary.json"

    process_input_file(
        input_path=BENCH_FIXTURE,
        output=summary_out,
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
        benchmark_start=_parsed_start(),
        benchmark_end=_parsed_end(),
    )

    summary = json.loads(summary_out.read_text(encoding="utf-8"))

    # Fixture has 9 valid JSON records, 0 malformed JSON lines
    assert summary["totalRecords"] == 9
    assert summary["invalidRecords"] == 0

    # included: t-at-start, t-inside, t-at-end, t-offset (== start in UTC) → 4
    # excluded: t-before, t-after → 2
    # missing:  t-missing → 1
    # invalid:  t-malformed (bad string), t-naive (no tz) → 2
    assert summary["benchmarkIncludedRecords"] == 4
    assert summary["benchmarkExcludedRecords"] == 2
    assert summary["benchmarkMissingTimestampRecords"] == 1
    assert summary["benchmarkInvalidTimestampRecords"] == 2

    bw = summary["benchmarkWindow"]
    assert bw["start"] == BENCH_START
    assert bw["end"] == BENCH_END
    assert bw["boundary"] == "inclusive"


# ---------------------------------------------------------------------------
# 20. Benchmark manifest fields are correct
# ---------------------------------------------------------------------------

def test_benchmark_manifest_fields(tmp_path):
    out_root = tmp_path / "out"

    process_input_file(
        input_path=BENCH_FIXTURE,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=out_root,
        source_name="bench-test",
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=None,
        benchmark_start=_parsed_start(),
        benchmark_end=_parsed_end(),
    )

    run_dirs = list((out_root / "bench-test" / "runs").iterdir())
    assert len(run_dirs) == 1
    manifest = json.loads((run_dirs[0] / "manifest.json").read_text(encoding="utf-8"))

    assert manifest["benchmarkIncludedRecords"] == 4
    assert manifest["benchmarkExcludedRecords"] == 2
    assert manifest["benchmarkMissingTimestampRecords"] == 1
    assert manifest["benchmarkInvalidTimestampRecords"] == 2

    bw = manifest["benchmarkWindow"]
    assert bw["start"] == BENCH_START
    assert bw["end"] == BENCH_END
    assert bw["boundary"] == "inclusive"


# ---------------------------------------------------------------------------
# 21. No benchmark flags preserve existing summary shape
# ---------------------------------------------------------------------------

def test_no_benchmark_summary_shape_unchanged(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text('{"traceId":"t1","timestamp":"2026-06-19T17:30:00Z"}\n', encoding="utf-8")
    norm_out = tmp_path / "norm.jsonl"
    summary_out = tmp_path / "summary.json"

    process_input_file(
        input_path=input_path,
        output=summary_out,
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
        benchmark_start=None,
        benchmark_end=None,
    )

    summary = json.loads(summary_out.read_text(encoding="utf-8"))
    assert "benchmarkWindow" not in summary
    assert "benchmarkIncludedRecords" not in summary
    assert "benchmarkExcludedRecords" not in summary
    assert "benchmarkMissingTimestampRecords" not in summary
    assert "benchmarkInvalidTimestampRecords" not in summary


# ---------------------------------------------------------------------------
# 22. No benchmark flags preserve existing manifest shape
# ---------------------------------------------------------------------------

def test_no_benchmark_manifest_shape_unchanged(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text('{"traceId":"t1"}\n', encoding="utf-8")
    out_root = tmp_path / "out"

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=out_root,
        source_name="test",
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=None,
        benchmark_start=None,
        benchmark_end=None,
    )

    run_dirs = list((out_root / "test" / "runs").iterdir())
    manifest = json.loads((run_dirs[0] / "manifest.json").read_text(encoding="utf-8"))

    assert "benchmarkWindow" not in manifest
    assert "benchmarkIncludedRecords" not in manifest
    assert "benchmarkExcludedRecords" not in manifest
    assert "benchmarkMissingTimestampRecords" not in manifest
    assert "benchmarkInvalidTimestampRecords" not in manifest


# ---------------------------------------------------------------------------
# 23. --only-failures is applied before benchmark classification
# ---------------------------------------------------------------------------

def test_only_failures_before_benchmark_classification(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"ok","status":"ok","timestamp":"2026-06-19T17:30:00Z"}\n'
        '{"traceId":"fail","level":"ERROR","timestamp":"2026-06-19T17:30:00Z"}\n'
        '{"traceId":"fail-no-ts","level":"ERROR"}\n',
        encoding="utf-8",
    )
    norm_out = tmp_path / "norm.jsonl"
    summary_out = tmp_path / "summary.json"

    process_input_file(
        input_path=input_path,
        output=summary_out,
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=True,
        adapter="starkgrid",
        normalized_output=norm_out,
        benchmark_start=_parsed_start(),
        benchmark_end=_parsed_end(),
    )

    summary = json.loads(summary_out.read_text(encoding="utf-8"))
    norm_records = [
        json.loads(l)
        for l in norm_out.read_text(encoding="utf-8").splitlines()
        if l.strip()
    ]

    # "ok" filtered out by --only-failures before reaching benchmark
    assert summary["filteredRecords"] == 1
    # "fail" reaches benchmark with in-window timestamp → included
    # "fail-no-ts" reaches benchmark with no timestamp → missing
    assert len(norm_records) == 1
    assert norm_records[0]["traceId"] == "fail"
    assert summary["benchmarkIncludedRecords"] == 1
    assert summary["benchmarkMissingTimestampRecords"] == 1
    assert summary["benchmarkExcludedRecords"] == 0


# ---------------------------------------------------------------------------
# 24. Malformed and blank JSONL lines retain existing invalid-record behavior
#     and are not benchmark-classified
# ---------------------------------------------------------------------------

def test_malformed_jsonl_lines_not_benchmark_classified(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"a","timestamp":"2026-06-19T17:30:00Z"}\n'
        "not-valid-json\n"
        "\n"
        '{"traceId":"b","timestamp":"2026-06-19T17:30:00Z"}\n',
        encoding="utf-8",
    )
    norm_out = tmp_path / "norm.jsonl"
    summary_out = tmp_path / "summary.json"

    process_input_file(
        input_path=input_path,
        output=summary_out,
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
        benchmark_start=_parsed_start(),
        benchmark_end=_parsed_end(),
    )

    summary = json.loads(summary_out.read_text(encoding="utf-8"))

    # 2 valid JSON records, 1 malformed JSON line (blank is not counted)
    assert summary["totalRecords"] == 2
    assert summary["invalidRecords"] == 1

    # Benchmark only classifies the 2 valid JSON records
    assert summary["benchmarkIncludedRecords"] == 2
    assert summary["benchmarkExcludedRecords"] == 0
    assert summary["benchmarkMissingTimestampRecords"] == 0
    assert summary["benchmarkInvalidTimestampRecords"] == 0


# ---------------------------------------------------------------------------
# 25. Tail scans remain bounded and retain sourceLine: null
# ---------------------------------------------------------------------------

def test_tail_scan_bounded_with_benchmark_window(tmp_path):
    in_window_line = '{"traceId":"new","timestamp":"2026-06-19T17:30:00Z"}\n'
    before_window_line = '{"traceId":"old","timestamp":"2020-01-01T00:00:00Z"}\n'

    input_path = tmp_path / "events.jsonl"
    input_path.write_text(before_window_line + in_window_line, encoding="utf-8")

    norm_out = tmp_path / "norm.jsonl"
    summary_out = tmp_path / "summary.json"
    max_bytes = len(in_window_line.encode()) + 5

    process_input_file(
        input_path=input_path,
        output=summary_out,
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=max_bytes,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
        benchmark_start=_parsed_start(),
        benchmark_end=_parsed_end(),
    )

    summary = json.loads(summary_out.read_text(encoding="utf-8"))
    assert summary["scanMode"] == "tail"

    norm_records = [
        json.loads(l)
        for l in norm_out.read_text(encoding="utf-8").splitlines()
        if l.strip()
    ]
    assert len(norm_records) == 1
    assert norm_records[0]["traceId"] == "new"
    # Tail scan: sourceLine must be null for all emitted records
    assert all(r["sourceLine"] is None for r in norm_records)


# ---------------------------------------------------------------------------
# 26. Batch mode applies the same window independently to each source
# ---------------------------------------------------------------------------

def test_batch_mode_applies_window_to_each_source(tmp_path):
    batch_dir = tmp_path / "batch"
    batch_dir.mkdir()

    (batch_dir / "alpha.jsonl").write_text(
        '{"traceId":"a-in1","timestamp":"2026-06-19T17:30:00Z"}\n'
        '{"traceId":"a-in2","timestamp":"2026-06-19T18:00:00Z"}\n'
        '{"traceId":"a-out","timestamp":"2026-06-19T16:00:00Z"}\n',
        encoding="utf-8",
    )
    (batch_dir / "beta.jsonl").write_text(
        '{"traceId":"b-in","timestamp":"2026-06-19T17:30:00Z"}\n'
        '{"traceId":"b-missing"}\n',
        encoding="utf-8",
    )

    out_root = tmp_path / "out"

    with patch.object(sys, "argv", [
        "sre-log-pipeline",
        "--input-dir", str(batch_dir),
        "--output-root", str(out_root),
        "--adapter", "starkgrid",
        "--benchmark-start", BENCH_START,
        "--benchmark-end", BENCH_END,
    ]):
        from src.sre_log_pipeline.main import main
        main()

    alpha_runs = list((out_root / "alpha" / "runs").iterdir())
    assert len(alpha_runs) == 1
    alpha_norm = [
        json.loads(l)
        for l in (alpha_runs[0] / "normalized.jsonl").read_text(encoding="utf-8").splitlines()
        if l.strip()
    ]
    assert len(alpha_norm) == 2
    alpha_summary = json.loads((alpha_runs[0] / "summary.json").read_text(encoding="utf-8"))
    assert alpha_summary["benchmarkIncludedRecords"] == 2
    assert alpha_summary["benchmarkExcludedRecords"] == 1

    beta_runs = list((out_root / "beta" / "runs").iterdir())
    assert len(beta_runs) == 1
    beta_norm = [
        json.loads(l)
        for l in (beta_runs[0] / "normalized.jsonl").read_text(encoding="utf-8").splitlines()
        if l.strip()
    ]
    assert len(beta_norm) == 1
    assert beta_norm[0]["traceId"] == "b-in"
    beta_summary = json.loads((beta_runs[0] / "summary.json").read_text(encoding="utf-8"))
    assert beta_summary["benchmarkIncludedRecords"] == 1
    assert beta_summary["benchmarkMissingTimestampRecords"] == 1


# ---------------------------------------------------------------------------
# 27. Direct mode filtering works
# ---------------------------------------------------------------------------

def test_direct_mode_filtering(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"in","timestamp":"2026-06-19T17:30:00Z"}\n'
        '{"traceId":"out","timestamp":"2026-06-19T16:00:00Z"}\n',
        encoding="utf-8",
    )
    norm_out = tmp_path / "norm.jsonl"
    summary_out = tmp_path / "summary.json"

    process_input_file(
        input_path=input_path,
        output=summary_out,
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
        benchmark_start=_parsed_start(),
        benchmark_end=_parsed_end(),
    )

    norm_records = [
        json.loads(l)
        for l in norm_out.read_text(encoding="utf-8").splitlines()
        if l.strip()
    ]
    assert len(norm_records) == 1
    assert norm_records[0]["traceId"] == "in"

    summary = json.loads(summary_out.read_text(encoding="utf-8"))
    assert summary["benchmarkIncludedRecords"] == 1
    assert summary["benchmarkExcludedRecords"] == 1


# ---------------------------------------------------------------------------
# 28. Lineage run and latest normalized files contain only in-window records
# ---------------------------------------------------------------------------

def test_lineage_run_and_latest_contain_only_in_window_records(tmp_path):
    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"in","timestamp":"2026-06-19T17:30:00Z"}\n'
        '{"traceId":"out","timestamp":"2026-06-19T16:00:00Z"}\n',
        encoding="utf-8",
    )
    out_root = tmp_path / "out"

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=out_root,
        source_name="lineage-test",
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=None,
        benchmark_start=_parsed_start(),
        benchmark_end=_parsed_end(),
    )

    run_dirs = list((out_root / "lineage-test" / "runs").iterdir())
    assert len(run_dirs) == 1

    for norm_path in [
        run_dirs[0] / "normalized.jsonl",
        out_root / "lineage-test" / "latest" / "normalized.jsonl",
    ]:
        assert norm_path.exists(), f"Missing: {norm_path}"
        norm_records = [
            json.loads(l)
            for l in norm_path.read_text(encoding="utf-8").splitlines()
            if l.strip()
        ]
        assert len(norm_records) == 1
        assert norm_records[0]["traceId"] == "in"


# ---------------------------------------------------------------------------
# 29. format_utc_datetime — unit coverage
# ---------------------------------------------------------------------------


def test_format_utc_whole_second():
    dt = datetime(2026, 6, 19, 17, 6, 46, tzinfo=timezone.utc)
    assert format_utc_datetime(dt) == "2026-06-19T17:06:46Z"


def test_format_utc_fractional_seconds():
    dt = datetime(2026, 6, 19, 17, 6, 46, 750000, tzinfo=timezone.utc)
    assert format_utc_datetime(dt) == "2026-06-19T17:06:46.75Z"


def test_format_utc_fractional_microseconds():
    dt = datetime(2026, 6, 19, 17, 6, 46, 1, tzinfo=timezone.utc)
    assert format_utc_datetime(dt) == "2026-06-19T17:06:46.000001Z"


def test_format_non_utc_offset_normalizes_to_utc_with_fractional():
    # -04:00 offset; 13:06:46.500 local == 17:06:46.500 UTC
    from datetime import timedelta, timezone as tz
    eastern = tz(timedelta(hours=-4))
    dt = datetime(2026, 6, 19, 13, 6, 46, 500000, tzinfo=eastern)
    assert format_utc_datetime(dt) == "2026-06-19T17:06:46.5Z"


def test_format_naive_datetime_raises():
    dt = datetime(2026, 6, 19, 17, 6, 46)
    with pytest.raises(ValueError, match="[Nn]aive"):
        format_utc_datetime(dt)


# ---------------------------------------------------------------------------
# 30. process_input_file preserves fractional benchmark boundaries in summary
# ---------------------------------------------------------------------------


def test_fractional_benchmark_boundaries_preserved_in_summary(tmp_path):
    # Use a sub-second start boundary to expose the strftime truncation bug.
    frac_start = parse_aware_datetime("2026-06-19T17:06:46.75Z")
    frac_end = parse_aware_datetime("2026-06-19T18:13:41.5Z")

    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"t1","timestamp":"2026-06-19T17:30:00Z"}\n',
        encoding="utf-8",
    )
    norm_out = tmp_path / "normalized.jsonl"
    summary_out = tmp_path / "summary.json"

    process_input_file(
        input_path=input_path,
        output=summary_out,
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
        benchmark_start=frac_start,
        benchmark_end=frac_end,
    )

    summary = json.loads(summary_out.read_text(encoding="utf-8"))
    bw = summary["benchmarkWindow"]
    assert bw["start"] == "2026-06-19T17:06:46.75Z"
    assert bw["end"] == "2026-06-19T18:13:41.5Z"
    assert bw["boundary"] == "inclusive"


def test_fractional_benchmark_boundaries_preserved_in_normalized_records(tmp_path):
    frac_start = parse_aware_datetime("2026-06-19T17:06:46.75Z")
    frac_end = parse_aware_datetime("2026-06-19T18:13:41.5Z")

    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"t1","timestamp":"2026-06-19T17:30:00Z"}\n',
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
        benchmark_start=frac_start,
        benchmark_end=frac_end,
    )

    records = [
        json.loads(l)
        for l in norm_out.read_text(encoding="utf-8").splitlines()
        if l.strip()
    ]
    assert len(records) == 1
    assert records[0]["benchmarkStart"] == "2026-06-19T17:06:46.75Z"
    assert records[0]["benchmarkEnd"] == "2026-06-19T18:13:41.5Z"


# ---------------------------------------------------------------------------
# 31. Filtering uses inclusive full-precision boundary
# ---------------------------------------------------------------------------


def test_filtering_inclusive_at_fractional_start_boundary(tmp_path):
    # Record timestamp exactly matches the fractional start boundary — must be included.
    frac_start = parse_aware_datetime("2026-06-19T17:06:46.75Z")
    frac_end = parse_aware_datetime("2026-06-19T18:13:41.5Z")

    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"exact","timestamp":"2026-06-19T17:06:46.75Z"}\n'
        '{"traceId":"just-before","timestamp":"2026-06-19T17:06:46.749Z"}\n',
        encoding="utf-8",
    )
    norm_out = tmp_path / "normalized.jsonl"
    summary_out = tmp_path / "summary.json"

    process_input_file(
        input_path=input_path,
        output=summary_out,
        markdown_output=None,
        output_root=None,
        source_name=None,
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=norm_out,
        benchmark_start=frac_start,
        benchmark_end=frac_end,
    )

    records = [
        json.loads(l)
        for l in norm_out.read_text(encoding="utf-8").splitlines()
        if l.strip()
    ]
    summary = json.loads(summary_out.read_text(encoding="utf-8"))

    assert len(records) == 1
    assert records[0]["traceId"] == "exact"
    assert summary["benchmarkIncludedRecords"] == 1
    assert summary["benchmarkExcludedRecords"] == 1


# ---------------------------------------------------------------------------
# 32. Fractional benchmark boundaries survive into the lineage manifest
# ---------------------------------------------------------------------------


def test_fractional_benchmark_boundaries_in_manifest(tmp_path):
    frac_start = parse_aware_datetime("2026-06-19T17:06:46.75Z")
    frac_end = parse_aware_datetime("2026-06-19T18:13:41.5Z")

    input_path = tmp_path / "events.jsonl"
    input_path.write_text(
        '{"traceId":"in","timestamp":"2026-06-19T17:30:00Z"}\n'
        '{"traceId":"out","timestamp":"2026-06-19T16:00:00Z"}\n'
        '{"traceId":"no-ts"}\n',
        encoding="utf-8",
    )
    out_root = tmp_path / "out"

    process_input_file(
        input_path=input_path,
        output=tmp_path / "summary.json",
        markdown_output=None,
        output_root=out_root,
        source_name="frac-manifest-test",
        group_by=None,
        sample_limit=10,
        max_bytes_per_file=None,
        only_failures=False,
        adapter="starkgrid",
        normalized_output=None,
        benchmark_start=frac_start,
        benchmark_end=frac_end,
    )

    run_dirs = list((out_root / "frac-manifest-test" / "runs").iterdir())
    assert len(run_dirs) == 1
    manifest = json.loads((run_dirs[0] / "manifest.json").read_text(encoding="utf-8"))

    bw = manifest["benchmarkWindow"]
    assert bw["start"] == "2026-06-19T17:06:46.75Z"
    assert bw["end"] == "2026-06-19T18:13:41.5Z"
    assert bw["boundary"] == "inclusive"

    assert manifest["benchmarkIncludedRecords"] == 1
    assert manifest["benchmarkExcludedRecords"] == 1
    assert manifest["benchmarkMissingTimestampRecords"] == 1
    assert manifest["benchmarkInvalidTimestampRecords"] == 0
