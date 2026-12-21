"""Tests for IncidentAccumulator and incident-evidence.json distillation."""
import json
from pathlib import Path
from unittest.mock import patch
import sys

import pytest

from src.sre_log_pipeline.adapters.incident import (
    INCIDENT_SCHEMA_VERSION,
    MAX_EVIDENCE_REFS,
    IncidentAccumulator,
)
from src.sre_log_pipeline.main import process_input_file

FIXTURES = Path(__file__).parent / "fixtures"


# ---------------------------------------------------------------------------
# Unit tests: IncidentAccumulator
# ---------------------------------------------------------------------------


def _failure(
    service: str = "argus",
    stage: str = "ARGUS_EXTRACT",
    failure_code: str = "ATLAS_IO_FAILURE",
    failure_action: str = "DLQ",
    trace_id: str = "t1",
    source_path: str = "a.xlsx",
    source_type: str = "XLSX",
    timestamp: str = "2026-06-19T17:10:00Z",
    **extra,
) -> dict:
    return {
        "service": service,
        "stage": stage,
        "failureCode": failure_code,
        "failureAction": failure_action,
        "traceId": trace_id,
        "sourcePath": source_path,
        "sourceType": source_type,
        "timestamp": timestamp,
        **extra,
    }


def _non_failure(**extra) -> dict:
    """Record without failureCode or failureAction — gauge-only."""
    return {
        "service": "argus",
        "stage": "ARGUS_EXTRACT",
        "sourceType": "XLSX",
        "timestamp": "2026-06-19T17:10:00Z",
        **extra,
    }


class TestIncidentCollapse:
    def test_two_identical_records_collapse_to_one_incident(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure())
        acc.ingest(_failure())
        assert acc.incident_count() == 1
        artifact = acc.build_artifact()
        assert artifact["incidents"][0]["occurrences"] == 2

    def test_different_failure_code_produces_separate_incident(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(failure_code="ATLAS_IO_FAILURE"))
        acc.ingest(_failure(failure_code="ATLAS_EXTRACTION_FAILED"))
        assert acc.incident_count() == 2

    def test_different_trace_id_produces_separate_incident(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(trace_id="t1"))
        acc.ingest(_failure(trace_id="t2"))
        assert acc.incident_count() == 2

    def test_different_source_path_produces_separate_incident(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(source_path="a.xlsx"))
        acc.ingest(_failure(source_path="b.xlsx"))
        assert acc.incident_count() == 2

    def test_non_failure_record_not_counted_as_incident(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure())
        assert acc.incident_count() == 0

    def test_empty_accumulator_produces_empty_incidents_list(self) -> None:
        acc = IncidentAccumulator()
        artifact = acc.build_artifact()
        assert artifact["incidents"] == []
        assert artifact["schemaVersion"] == INCIDENT_SCHEMA_VERSION

    def test_timestamp_first_last_tracking(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(timestamp="2026-06-19T17:10:00Z"))
        acc.ingest(_failure(timestamp="2026-06-19T17:11:00Z"))
        inc = acc.build_artifact()["incidents"][0]
        assert inc["firstTimestamp"] == "2026-06-19T17:10:00Z"
        assert inc["lastTimestamp"] == "2026-06-19T17:11:00Z"


class TestGaugeSuppression:
    def test_last_non_null_lag_wins(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure(finalKafkaLag=5))
        acc.ingest(_non_failure(finalKafkaLag=3))
        metrics = acc.build_artifact()["metrics"]
        assert metrics["finalKafkaLag"] == 3

    def test_zero_lag_preserved(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure(finalKafkaLag=5))
        acc.ingest(_non_failure(finalKafkaLag=0))
        assert acc.build_artifact()["metrics"]["finalKafkaLag"] == 0

    def test_null_lag_not_overwrite_existing(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure(finalKafkaLag=7))
        acc.ingest(_non_failure())  # no finalKafkaLag
        assert acc.build_artifact()["metrics"]["finalKafkaLag"] == 7

    def test_lag_none_when_never_seen(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure())
        assert acc.build_artifact()["metrics"]["finalKafkaLag"] is None

    def test_last_non_null_collision_count_wins(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure(manifestCollisionCount=1))
        acc.ingest(_non_failure(manifestCollisionCount=0))
        assert acc.build_artifact()["metrics"]["manifestCollisionCount"] == 0


class TestMutationEvidence:
    def test_any_true_mutation_wins(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure(inputMutationDetected=True))
        acc.ingest(_non_failure(inputMutationDetected=False))
        assert acc.build_artifact()["inputMutation"]["detected"] is True

    def test_false_after_true_stays_true(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure(inputMutationDetected=False))
        acc.ingest(_non_failure(inputMutationDetected=True))
        acc.ingest(_non_failure(inputMutationDetected=False))
        assert acc.build_artifact()["inputMutation"]["detected"] is True

    def test_all_false_stays_false(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure(inputMutationDetected=False))
        assert acc.build_artifact()["inputMutation"]["detected"] is False

    def test_input_mutation_section_absent_when_no_evidence(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure())
        assert "inputMutation" not in acc.build_artifact()

    def test_changed_input_count_last_non_null_wins(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure(changedInputCount=3))
        acc.ingest(_non_failure(changedInputCount=0))
        assert acc.build_artifact()["inputMutation"]["changedInputCount"] == 0


class TestEvidenceReferences:
    def test_evidence_references_bounded_to_max(self) -> None:
        acc = IncidentAccumulator()
        for i in range(MAX_EVIDENCE_REFS + 3):
            acc.ingest(_failure(sourceFile=f"file_{i}.xlsx", sourceLine=i))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert len(refs) == MAX_EVIDENCE_REFS

    def test_evidence_references_contain_source_file_and_line(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(sourceFile="order.xlsx", sourceLine=42))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert refs[0] == {"sourceFile": "order.xlsx", "sourceLine": 42}


class TestArtifactShape:
    def test_schema_version_present(self) -> None:
        acc = IncidentAccumulator()
        assert acc.build_artifact()["schemaVersion"] == INCIDENT_SCHEMA_VERSION

    def test_run_id_from_first_record(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure(runId="run-001"))
        acc.ingest(_non_failure(runId="run-002"))
        assert acc.build_artifact()["runId"] == "run-001"

    def test_dig_plate_id_from_first_record(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_non_failure(digPlateId="DIG-AAA"))
        acc.ingest(_non_failure(digPlateId="DIG-BBB"))
        assert acc.build_artifact()["digPlateId"] == "DIG-AAA"

    def test_run_id_absent_when_never_seen(self) -> None:
        acc = IncidentAccumulator()
        artifact = acc.build_artifact()
        assert "runId" not in artifact

    def test_benchmark_window_included_when_provided(self) -> None:
        acc = IncidentAccumulator()
        window = {"start": "2026-06-19T17:00:00Z", "end": "2026-06-19T18:00:00Z", "boundary": "inclusive"}
        artifact = acc.build_artifact(benchmark_window=window)
        assert artifact["benchmarkWindow"] == window

    def test_benchmark_window_absent_when_none(self) -> None:
        acc = IncidentAccumulator()
        assert "benchmarkWindow" not in acc.build_artifact()

    def test_record_counts_included_when_provided(self) -> None:
        acc = IncidentAccumulator()
        counts = {"included": 3, "excluded": 1, "missingTimestamp": 0, "invalidTimestamp": 0}
        artifact = acc.build_artifact(record_counts=counts)
        assert artifact["recordCounts"] == counts

    def test_incidents_sorted_deterministically(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(failure_code="Z_CODE", trace_id="t2"))
        acc.ingest(_failure(failure_code="A_CODE", trace_id="t1"))
        incidents = acc.build_artifact()["incidents"]
        codes = [i["failureCode"] for i in incidents]
        assert codes == sorted(codes)


# ---------------------------------------------------------------------------
# Integration tests: process_input_file end-to-end
# ---------------------------------------------------------------------------


class TestIncidentDistillationEndToEnd:
    def test_incident_evidence_written_in_lineage_mode(self, tmp_path: Path) -> None:
        process_input_file(
            input_path=FIXTURES / "starkgrid_incidents.jsonl",
            output=tmp_path / "summary.json",
            markdown_output=None,
            output_root=tmp_path / "out",
            source_name="incidents-test",
            group_by=None,
            sample_limit=10,
            max_bytes_per_file=None,
            only_failures=False,
            adapter="starkgrid",
        )
        latest_incident = tmp_path / "out" / "incidents-test" / "latest" / "incident-evidence.json"
        assert latest_incident.exists(), "latest/incident-evidence.json not written"
        artifact = json.loads(latest_incident.read_text())
        assert artifact["schemaVersion"] == INCIDENT_SCHEMA_VERSION

    def test_incident_evidence_not_written_without_lineage_mode(self, tmp_path: Path) -> None:
        norm_out = tmp_path / "normalized.jsonl"
        process_input_file(
            input_path=FIXTURES / "starkgrid_incidents.jsonl",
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
        # No lineage → no incident artifact anywhere
        incident_files = list(tmp_path.rglob("incident-evidence.json"))
        assert incident_files == []

    def test_incident_collapse_in_fixture(self, tmp_path: Path) -> None:
        process_input_file(
            input_path=FIXTURES / "starkgrid_incidents.jsonl",
            output=tmp_path / "summary.json",
            markdown_output=None,
            output_root=tmp_path / "out",
            source_name="incidents-test",
            group_by=None,
            sample_limit=10,
            max_bytes_per_file=None,
            only_failures=False,
            adapter="starkgrid",
        )
        artifact = json.loads(
            (tmp_path / "out" / "incidents-test" / "latest" / "incident-evidence.json").read_text()
        )
        # Fixture has: 2 records with same ATLAS_IO_FAILURE sig → 1 incident
        #              1 record with ATLAS_EXTRACTION_FAILED → 1 incident
        #              1 non-failure record → no incident
        assert len(artifact["incidents"]) == 2
        by_code = {i["failureCode"]: i for i in artifact["incidents"]}
        assert by_code["ATLAS_IO_FAILURE"]["occurrences"] == 2
        assert by_code["ATLAS_EXTRACTION_FAILED"]["occurrences"] == 1

    def test_gauge_suppression_in_fixture(self, tmp_path: Path) -> None:
        process_input_file(
            input_path=FIXTURES / "starkgrid_incidents.jsonl",
            output=tmp_path / "summary.json",
            markdown_output=None,
            output_root=tmp_path / "out",
            source_name="incidents-test",
            group_by=None,
            sample_limit=10,
            max_bytes_per_file=None,
            only_failures=False,
            adapter="starkgrid",
        )
        artifact = json.loads(
            (tmp_path / "out" / "incidents-test" / "latest" / "incident-evidence.json").read_text()
        )
        # Last non-null finalKafkaLag in fixture is 2 (4th record)
        assert artifact["metrics"]["finalKafkaLag"] == 2

    def test_mutation_any_true_in_fixture(self, tmp_path: Path) -> None:
        process_input_file(
            input_path=FIXTURES / "starkgrid_incidents.jsonl",
            output=tmp_path / "summary.json",
            markdown_output=None,
            output_root=tmp_path / "out",
            source_name="incidents-test",
            group_by=None,
            sample_limit=10,
            max_bytes_per_file=None,
            only_failures=False,
            adapter="starkgrid",
        )
        artifact = json.loads(
            (tmp_path / "out" / "incidents-test" / "latest" / "incident-evidence.json").read_text()
        )
        # First record has inputMutationDetected=true; later records are false
        assert artifact["inputMutation"]["detected"] is True

    def test_incident_artifact_deterministic(self, tmp_path: Path) -> None:
        """Two runs on the same fixture produce byte-identical artifacts."""
        def run(out_root: Path) -> str:
            process_input_file(
                input_path=FIXTURES / "starkgrid_incidents.jsonl",
                output=out_root / "summary.json",
                markdown_output=None,
                output_root=out_root / "out",
                source_name="incidents-test",
                group_by=None,
                sample_limit=10,
                max_bytes_per_file=None,
                only_failures=False,
                adapter="starkgrid",
            )
            return (out_root / "out" / "incidents-test" / "latest" / "incident-evidence.json").read_text()

        a = run(tmp_path / "a")
        b = run(tmp_path / "b")
        assert a == b

    def test_incident_run_and_latest_are_identical(self, tmp_path: Path) -> None:
        process_input_file(
            input_path=FIXTURES / "starkgrid_incidents.jsonl",
            output=tmp_path / "summary.json",
            markdown_output=None,
            output_root=tmp_path / "out",
            source_name="incidents-test",
            group_by=None,
            sample_limit=10,
            max_bytes_per_file=None,
            only_failures=False,
            adapter="starkgrid",
        )
        out = tmp_path / "out" / "incidents-test"
        latest = (out / "latest" / "incident-evidence.json").read_text()
        run_files = list((out / "runs").rglob("incident-evidence.json"))
        assert len(run_files) == 1
        assert run_files[0].read_text() == latest

    def test_manifest_references_incident_evidence(self, tmp_path: Path) -> None:
        process_input_file(
            input_path=FIXTURES / "starkgrid_incidents.jsonl",
            output=tmp_path / "summary.json",
            markdown_output=None,
            output_root=tmp_path / "out",
            source_name="incidents-test",
            group_by=None,
            sample_limit=10,
            max_bytes_per_file=None,
            only_failures=False,
            adapter="starkgrid",
        )
        run_dirs = list((tmp_path / "out" / "incidents-test" / "runs").iterdir())
        assert len(run_dirs) == 1
        manifest = json.loads((run_dirs[0] / "manifest.json").read_text())
        assert manifest["incidentEvidenceFile"] == "incident-evidence.json"
        assert manifest["incidentCount"] == 2
        assert manifest["incidentSchemaVersion"] == INCIDENT_SCHEMA_VERSION

    def test_incident_artifact_valid_json(self, tmp_path: Path) -> None:
        process_input_file(
            input_path=FIXTURES / "starkgrid_incidents.jsonl",
            output=tmp_path / "summary.json",
            markdown_output=None,
            output_root=tmp_path / "out",
            source_name="incidents-test",
            group_by=None,
            sample_limit=10,
            max_bytes_per_file=None,
            only_failures=False,
            adapter="starkgrid",
        )
        text = (tmp_path / "out" / "incidents-test" / "latest" / "incident-evidence.json").read_text()
        # Must parse without error
        artifact = json.loads(text)
        assert isinstance(artifact, dict)


# ---------------------------------------------------------------------------
# Fix 1: Chronological timestamp tracking (not stream order)
# ---------------------------------------------------------------------------


class TestChronologicalTimestamps:
    def test_out_of_order_timestamps_use_chronological_bounds(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(timestamp="2026-06-19T17:11:00Z"))  # later arrives first
        acc.ingest(_failure(timestamp="2026-06-19T17:10:00Z"))  # earlier arrives second
        inc = acc.build_artifact()["incidents"][0]
        assert inc["firstTimestamp"] == "2026-06-19T17:10:00Z"
        assert inc["lastTimestamp"] == "2026-06-19T17:11:00Z"

    def test_equivalent_non_utc_offsets_compare_correctly(self) -> None:
        acc = IncidentAccumulator()
        # -04:00 → 2026-06-19T21:10:00Z UTC
        acc.ingest(_failure(timestamp="2026-06-19T17:10:00-04:00"))
        # 20:00 UTC — earlier in UTC despite higher wall-clock hour
        acc.ingest(_failure(timestamp="2026-06-19T20:00:00Z"))
        inc = acc.build_artifact()["incidents"][0]
        assert inc["firstTimestamp"] == "2026-06-19T20:00:00Z"
        assert inc["lastTimestamp"] == "2026-06-19T21:10:00Z"

    def test_malformed_timestamps_ignored_valid_ones_used(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(timestamp="not-a-date"))
        acc.ingest(_failure(timestamp="2026-06-19T17:10:00Z"))
        acc.ingest(_failure(timestamp="2026-06-19T18:00:00"))  # naive — no timezone
        inc = acc.build_artifact()["incidents"][0]
        assert inc["firstTimestamp"] == "2026-06-19T17:10:00Z"
        assert inc["lastTimestamp"] == "2026-06-19T17:10:00Z"

    def test_all_invalid_timestamps_produce_null_bounds(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(timestamp="bad"))
        acc.ingest(_failure(timestamp="2026-06-19T17:00:00"))  # naive
        inc = acc.build_artifact()["incidents"][0]
        assert inc["firstTimestamp"] is None
        assert inc["lastTimestamp"] is None

    def test_missing_timestamp_produces_null_bounds(self) -> None:
        acc = IncidentAccumulator()
        # Omit timestamp entirely
        rec = {k: v for k, v in _failure().items() if k != "timestamp"}
        acc.ingest(rec)
        inc = acc.build_artifact()["incidents"][0]
        assert inc["firstTimestamp"] is None
        assert inc["lastTimestamp"] is None

    def test_timestamps_output_in_canonical_utc(self) -> None:
        acc = IncidentAccumulator()
        # -04:00 offset → 17:00 UTC
        acc.ingest(_failure(timestamp="2026-06-19T13:00:00-04:00"))
        inc = acc.build_artifact()["incidents"][0]
        assert inc["firstTimestamp"] == "2026-06-19T17:00:00Z"
        assert inc["lastTimestamp"] == "2026-06-19T17:00:00Z"

    def test_in_order_timestamps_still_correct(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(timestamp="2026-06-19T17:10:00Z"))
        acc.ingest(_failure(timestamp="2026-06-19T17:11:00Z"))
        inc = acc.build_artifact()["incidents"][0]
        assert inc["firstTimestamp"] == "2026-06-19T17:10:00Z"
        assert inc["lastTimestamp"] == "2026-06-19T17:11:00Z"


# ---------------------------------------------------------------------------
# Fix 2: Source-file path sanitization
# ---------------------------------------------------------------------------


class TestSourceFileSanitization:
    def test_absolute_source_file_becomes_basename(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(sourceFile="/data/file.xlsx", sourceLine=1))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert refs[0]["sourceFile"] == "file.xlsx"

    def test_relative_source_file_preserved(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(sourceFile="order-guides/file.xlsx", sourceLine=1))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert refs[0]["sourceFile"] == "order-guides/file.xlsx"

    def test_basename_only_source_file_preserved(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(sourceFile="file.xlsx", sourceLine=1))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert refs[0]["sourceFile"] == "file.xlsx"

    def test_source_file_sanitization_no_filesystem_access(self) -> None:
        # Path must not exist — pure string operation should still succeed.
        acc = IncidentAccumulator()
        acc.ingest(_failure(sourceFile="/nonexistent/deep/path/evidence.xlsx", sourceLine=1))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert refs[0]["sourceFile"] == "evidence.xlsx"

    def test_multiple_absolute_paths_produce_same_basename(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(sourceFile="/a/b/c/file.xlsx", sourceLine=1))
        acc.ingest(_failure(sourceFile="/x/y/z/file.xlsx", sourceLine=2))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert refs[0]["sourceFile"] == "file.xlsx"
        assert refs[1]["sourceFile"] == "file.xlsx"

    def test_null_source_file_stays_null(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(sourceFile=None, sourceLine=1))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert refs[0]["sourceFile"] is None

    def test_normalized_jsonl_source_file_not_modified(self, tmp_path: Path) -> None:
        """Sanitization applies only to incident artifact, not normalized JSONL."""
        norm_out = tmp_path / "normalized.jsonl"
        process_input_file(
            input_path=FIXTURES / "starkgrid_incidents.jsonl",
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
        lines = [json.loads(l) for l in norm_out.read_text().splitlines()]
        # normalize_record sets sourceFile to the absolute input path — must be preserved.
        for line in lines:
            assert Path(line["sourceFile"]).is_absolute()


# ---------------------------------------------------------------------------
# Fix 3: Skip unusable evidence references
# ---------------------------------------------------------------------------


class TestEvidenceReferenceOmission:
    def test_null_source_file_and_line_not_added(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(sourceFile=None, sourceLine=None))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert refs == []

    def test_null_refs_dont_consume_max_evidence_slots(self) -> None:
        acc = IncidentAccumulator()
        for _ in range(MAX_EVIDENCE_REFS + 2):
            acc.ingest(_failure(sourceFile=None, sourceLine=None))
        acc.ingest(_failure(sourceFile="real.xlsx", sourceLine=99))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert len(refs) == 1
        assert refs[0]["sourceFile"] == "real.xlsx"
        assert refs[0]["sourceLine"] == 99

    def test_ref_with_only_source_file_preserved(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(sourceFile="data.xlsx", sourceLine=None))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert refs == [{"sourceFile": "data.xlsx", "sourceLine": None}]

    def test_ref_with_only_source_line_preserved(self) -> None:
        acc = IncidentAccumulator()
        acc.ingest(_failure(sourceFile=None, sourceLine=42))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert refs == [{"sourceFile": None, "sourceLine": 42}]

    def test_max_evidence_refs_still_enforced_with_useful_refs(self) -> None:
        acc = IncidentAccumulator()
        for i in range(MAX_EVIDENCE_REFS + 3):
            acc.ingest(_failure(sourceFile=f"file_{i}.xlsx", sourceLine=i))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert len(refs) == MAX_EVIDENCE_REFS

    def test_mixed_null_and_useful_refs_bounded_correctly(self) -> None:
        acc = IncidentAccumulator()
        # 2 null refs (skipped), then MAX_EVIDENCE_REFS useful refs
        acc.ingest(_failure(sourceFile=None, sourceLine=None))
        acc.ingest(_failure(sourceFile=None, sourceLine=None))
        for i in range(MAX_EVIDENCE_REFS):
            acc.ingest(_failure(sourceFile=f"file_{i}.xlsx", sourceLine=i))
        # One more useful ref — should be dropped by the bound
        acc.ingest(_failure(sourceFile="extra.xlsx", sourceLine=99))
        refs = acc.build_artifact()["incidents"][0]["evidenceReferences"]
        assert len(refs) == MAX_EVIDENCE_REFS
        assert all(r["sourceFile"] != "extra.xlsx" for r in refs)


# ---------------------------------------------------------------------------
# Fix 4: Incident artifact written before manifest
# ---------------------------------------------------------------------------


class TestLineageWriteOrder:
    def test_manifest_not_written_when_incident_artifact_write_fails(
        self, tmp_path: Path
    ) -> None:
        real_write_text = Path.write_text

        def _fail_incident_write(
            self: Path, data: str, encoding: str = "utf-8"
        ) -> None:
            if "incident-evidence" in str(self):
                raise OSError("simulated write failure")
            return real_write_text(self, data, encoding=encoding)

        with patch.object(Path, "write_text", _fail_incident_write):
            with pytest.raises(OSError, match="simulated write failure"):
                process_input_file(
                    input_path=FIXTURES / "starkgrid_incidents.jsonl",
                    output=tmp_path / "summary.json",
                    markdown_output=None,
                    output_root=tmp_path / "out",
                    source_name="incidents-test",
                    group_by=None,
                    sample_limit=10,
                    max_bytes_per_file=None,
                    only_failures=False,
                    adapter="starkgrid",
                )

        manifest_files = list((tmp_path / "out").rglob("manifest.json"))
        assert manifest_files == [], (
            "manifest.json must not exist when incident artifact write fails"
        )
