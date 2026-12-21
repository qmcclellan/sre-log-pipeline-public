import json

import pytest

from src.sre_log_pipeline.jsonl_summary import summarize_jsonl, write_summary


def test_summarize_jsonl_groups_records(tmp_path):
    input_path = tmp_path / "dlq.jsonl"

    records = [
        {
            "traceId": "trace-1",
            "module": "Hermes",
            "error": {"reason": "missing template"},
        },
        {
            "traceId": "trace-2",
            "module": "Hermes",
            "error": {"reason": "missing template"},
        },
        {
            "traceId": "trace-3",
            "module": "Argus",
            "error": {"reason": "timeout"},
        },
    ]

    input_path.write_text(
        "\n".join(json.dumps(record) for record in records) + "\n",
        encoding="utf-8",
    )

    summary = summarize_jsonl(input_path)

    assert summary["totalRecords"] == 3
    assert summary["includedRecords"] == 3
    assert summary["filteredRecords"] == 0
    assert summary["onlyFailures"] is False
    assert summary["invalidRecords"] == 0
    assert summary["groups"]["module"]["Hermes"] == 2
    assert summary["groups"]["module"]["Argus"] == 1
    assert summary["groups"]["error.reason"]["missing template"] == 2
    assert summary["groups"]["error.reason"]["timeout"] == 1
    assert summary["traceSamples"] == ["trace-1", "trace-2", "trace-3"]
    assert summary["scanMode"] == "full"
    assert summary["originalBytes"] == input_path.stat().st_size
    assert summary["scannedBytes"] == input_path.stat().st_size
    assert summary["maxBytesPerFile"] is None
    assert summary["truncated"] is False


def test_summarize_jsonl_counts_invalid_records(tmp_path):
    input_path = tmp_path / "bad.jsonl"
    input_path.write_text(
        '{"module": "Hermes"}\nnot-json\n',
        encoding="utf-8",
    )

    summary = summarize_jsonl(input_path)

    assert summary["totalRecords"] == 1
    assert summary["invalidRecords"] == 1
    assert summary["groups"]["module"]["Hermes"] == 1
    assert summary["groups"]["error.reason"]["unknown"] == 1


def test_write_summary(tmp_path):
    output_path = tmp_path / "summary" / "summary.json"
    summary = {
        "totalRecords": 1,
        "invalidRecords": 0,
        "groups": {"module": {"Hermes": 1}},
        "traceSamples": ["trace-1"],
    }

    write_summary(summary, output_path)

    loaded = json.loads(output_path.read_text(encoding="utf-8"))

    assert loaded["totalRecords"] == 1
    assert loaded["groups"]["module"]["Hermes"] == 1


def test_summarize_jsonl_respects_sample_limit(tmp_path):
    input_path = tmp_path / "many.jsonl"
    input_path.write_text(
        "\n".join(
            [
                '{"traceId":"trace-1","module":"Hermes","error":{"reason":"missing template"}}',
                '{"traceId":"trace-2","module":"Hermes","error":{"reason":"missing template"}}',
                '{"traceId":"trace-3","module":"Hermes","error":{"reason":"missing template"}}',
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    summary = summarize_jsonl(input_path, sample_limit=2)

    assert summary["traceSamples"] == ["trace-1", "trace-2"]


def test_summarize_jsonl_tail_scan_large_file(tmp_path):
    input_path = tmp_path / "large.jsonl"
    input_path.write_text(
        "\n".join(
            [
                '{"traceId":"trace-old","module":"Hermes","error":{"reason":"old"}}',
                '{"traceId":"trace-new","module":"Argus","error":{"reason":"timeout"}}',
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    max_bytes = len('{"traceId":"trace-new","module":"Argus","error":{"reason":"timeout"}}\n') + 5
    summary = summarize_jsonl(input_path, max_bytes_per_file=max_bytes)

    assert summary["scanMode"] == "tail"
    assert summary["truncated"] is True
    assert summary["maxBytesPerFile"] == max_bytes
    assert summary["originalBytes"] == input_path.stat().st_size
    assert summary["scannedBytes"] <= max_bytes
    assert summary["totalRecords"] == 1
    assert summary["traceSamples"] == ["trace-new"]
    assert summary["groups"]["module"] == {"Argus": 1}


def test_summarize_jsonl_tail_scan_discards_partial_first_line(tmp_path):
    input_path = tmp_path / "large.jsonl"
    input_path.write_text(
        "\n".join(
            [
                '{"traceId":"trace-partial","module":"Hermes","error":{"reason":"old"}}',
                '{"traceId":"trace-kept","module":"Mnemosyne","error":{"reason":"late failure"}}',
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    summary = summarize_jsonl(input_path, max_bytes_per_file=90)

    assert summary["scanMode"] == "tail"
    assert summary["truncated"] is True
    assert summary["totalRecords"] == 1
    assert summary["traceSamples"] == ["trace-kept"]
    assert "Hermes" not in summary["groups"]["module"]


def test_summarize_jsonl_rejects_non_positive_max_bytes(tmp_path):
    input_path = tmp_path / "sample.jsonl"
    input_path.write_text("{}\n", encoding="utf-8")

    with pytest.raises(ValueError, match="max_bytes_per_file"):
        summarize_jsonl(input_path, max_bytes_per_file=0)


def test_summarize_jsonl_only_failures_filters_non_failure_records(tmp_path):
    input_path = tmp_path / "mixed.jsonl"
    input_path.write_text(
        "\n".join(
            [
                '{"traceId":"trace-ok","module":"Worker","status":"ok"}',
                '{"traceId":"trace-error","module":"Worker","error":{"reason":"timeout"}}',
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    summary = summarize_jsonl(input_path, only_failures=True)

    assert summary["onlyFailures"] is True
    assert summary["totalRecords"] == 2
    assert summary["includedRecords"] == 1
    assert summary["filteredRecords"] == 1
    assert summary["traceSamples"] == ["trace-error"]
    assert summary["groups"]["error.reason"] == {"timeout": 1}


def test_summarize_jsonl_only_failures_matches_common_failure_fields(tmp_path):
    input_path = tmp_path / "failures.jsonl"
    input_path.write_text(
        "\n".join(
            [
                '{"traceId":"failure-action","module":"Worker","failureAction":"retry"}',
                '{"traceId":"failure-code","module":"Worker","failureCode":"E_TIMEOUT"}',
                '{"traceId":"error-reason","module":"Worker","error":{"reason":"timeout"}}',
                '{"traceId":"level-error","module":"Worker","level":"ERROR"}',
                '{"traceId":"status-failed","module":"Worker","status":"failed"}',
                '{"traceId":"status-ok","module":"Worker","status":"ok"}',
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    summary = summarize_jsonl(input_path, only_failures=True, sample_limit=10)

    assert summary["totalRecords"] == 6
    assert summary["includedRecords"] == 5
    assert summary["filteredRecords"] == 1
    assert summary["traceSamples"] == [
        "failure-action",
        "failure-code",
        "error-reason",
        "level-error",
        "status-failed",
    ]


def test_summarize_jsonl_only_failures_works_with_tail_scan(tmp_path):
    input_path = tmp_path / "tail-failures.jsonl"
    input_path.write_text(
        "\n".join(
            [
                '{"traceId":"old-failure","module":"Worker","level":"ERROR"}',
                '{"traceId":"tail-ok","module":"Worker","status":"ok"}',
                '{"traceId":"tail-failure","module":"Worker","status":"failed"}',
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    summary = summarize_jsonl(input_path, max_bytes_per_file=120, only_failures=True)

    assert summary["scanMode"] == "tail"
    assert summary["onlyFailures"] is True
    assert summary["includedRecords"] == 1
    assert summary["filteredRecords"] == 1
    assert summary["traceSamples"] == ["tail-failure"]
