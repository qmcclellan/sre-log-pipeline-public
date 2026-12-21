"""
MCP-ready incident evidence distillation for StarkGrid normalized records.

Consumes a stream of normalized records (dicts produced by normalize_record)
and accumulates bounded state suitable for serialisation as incident-evidence.json.

Schema version
--------------
INCIDENT_SCHEMA_VERSION = "1.0"

Increment the minor version for additive changes.  Increment the major version
for breaking changes to the top-level shape.

Memory model
------------
- One dict entry per unique incident signature.  The signature is narrow and
  deterministic: (service, stage, failureCode, failureAction, traceId,
  sourcePath, sourceType).  Records that share all seven fields collapse into
  one entry with an incrementing occurrences counter.
- Gauge metrics (finalKafkaLag, manifestCollisionCount) are stored as scalars;
  the rule is "last in-stream non-null value wins."
- Evidence references are bounded to MAX_EVIDENCE_REFS per incident.  References
  where both sourceFile and sourceLine are None are silently skipped without
  consuming a slot.  Excess references beyond the limit are silently dropped.
- Mutation state is two scalars (detected, changedInputCount).
- No full normalized-record list is accumulated.

Timestamp tracking
------------------
firstTimestamp and lastTimestamp reflect the chronologically earliest and
latest valid timezone-aware timestamps for each collapsed incident.  Input
order is not assumed to be chronological.  Timestamps are parsed with
parse_aware_datetime; malformed, naive, empty, or missing values are ignored
without raising.  Output is serialised as UTC using format_utc_datetime.

Gauge rule
----------
finalKafkaLag and manifestCollisionCount: last non-null value wins.
Zero is preserved.  Null is preserved if no non-null value was ever seen.

Mutation rule
-------------
inputMutationDetected: any-True wins (if any record reports True, the artifact
reports True).  Boolean False is preserved if no True was ever seen.
changedInputCount: last non-null value wins.  Zero is preserved.

The inputMutation section is omitted entirely if no record supplied either
field, to avoid asserting mutation where evidence is absent.

Source-file sanitization
------------------------
evidenceReferences.sourceFile is sanitized before storage: absolute paths are
replaced with their basename only.  Relative paths are preserved as-is.  No
filesystem access is performed.  This prevents host path leakage in the
MCP-ready artifact while leaving the normalized JSONL output unchanged.
"""

from pathlib import Path
from typing import Any

from src.sre_log_pipeline.timestamp import format_utc_datetime, parse_aware_datetime

INCIDENT_SCHEMA_VERSION = "1.0"

# Maximum evidence references stored per collapsed incident.
MAX_EVIDENCE_REFS = 5


def _sig(normalized: dict[str, Any]) -> tuple:
    return (
        normalized.get("service"),
        normalized.get("stage"),
        normalized.get("failureCode"),
        normalized.get("failureAction"),
        normalized.get("traceId"),
        normalized.get("sourcePath"),
        normalized.get("sourceType"),
    )


def _sanitize_source_file(source_file: str | None) -> str | None:
    """Return basename when source_file is absolute; preserve relative paths as-is.

    Prevents host filesystem path leakage in MCP-ready evidence artifacts.
    Pure string operation — does not access the filesystem.
    """
    if source_file is None:
        return None
    p = Path(source_file)
    if p.is_absolute():
        return p.name
    return source_file


class IncidentAccumulator:
    """Builds bounded incident evidence state from a stream of normalized records.

    Call ingest() for each normalized record that has passed all filtering
    (only-failures, benchmark window).  Call build_artifact() once when the
    stream is exhausted.
    """

    def __init__(self) -> None:
        # Keyed by signature tuple; values are the public incident dicts.
        self._incidents: dict[tuple, dict[str, Any]] = {}
        # Per-incident chronological timestamp bounds: [first_dt | None, last_dt | None].
        self._incident_ts: dict[tuple, list] = {}

        # Gauge scalars — last non-null wins.
        self._final_kafka_lag: int | float | None = None
        self._final_collision_count: int | float | None = None

        # Mutation evidence.
        self._mutation_detected: bool | None = None
        self._changed_input_count: int | float | None = None

        # Run-level identifiers from the first non-null values seen.
        self._run_id: str | None = None
        self._dig_plate_id: str | None = None

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    def ingest(self, normalized: dict[str, Any]) -> None:
        """Incorporate one post-filter normalized record into accumulator state."""

        # Gauge metrics: last non-null wins.
        lag = normalized.get("finalKafkaLag")
        if lag is not None:
            self._final_kafka_lag = lag

        collision = normalized.get("manifestCollisionCount")
        if collision is not None:
            self._final_collision_count = collision

        # Mutation: any-True wins; preserve False if no True seen.
        mut = normalized.get("inputMutationDetected")
        if isinstance(mut, bool):
            if self._mutation_detected is not True:
                self._mutation_detected = mut

        changed = normalized.get("changedInputCount")
        if changed is not None:
            self._changed_input_count = changed

        # Run-level identifiers: first non-null wins (stable across duplicates).
        if self._run_id is None:
            rid = normalized.get("runId")
            if rid is not None:
                self._run_id = rid

        if self._dig_plate_id is None:
            dpid = normalized.get("digPlateId")
            if dpid is not None:
                self._dig_plate_id = dpid

        # Only records with at least one failure field become incident entries.
        failure_code = normalized.get("failureCode")
        failure_action = normalized.get("failureAction")
        if failure_code is None and failure_action is None:
            return

        sig = _sig(normalized)

        if sig not in self._incidents:
            self._incidents[sig] = {
                "service": normalized.get("service"),
                "stage": normalized.get("stage"),
                "failureCode": failure_code,
                "failureAction": failure_action,
                "traceId": normalized.get("traceId"),
                "sourcePath": normalized.get("sourcePath"),
                "sourceType": normalized.get("sourceType"),
                "occurrences": 0,
                "evidenceReferences": [],
            }
            self._incident_ts[sig] = [None, None]  # [first_dt, last_dt]

        entry = self._incidents[sig]
        entry["occurrences"] += 1

        # Chronological timestamp tracking: parse and compare timezone-aware datetimes.
        ts_str = normalized.get("timestamp")
        if isinstance(ts_str, str) and ts_str:
            try:
                ts_dt = parse_aware_datetime(ts_str)
            except ValueError:
                ts_dt = None
            if ts_dt is not None:
                ts_bounds = self._incident_ts[sig]
                if ts_bounds[0] is None or ts_dt < ts_bounds[0]:
                    ts_bounds[0] = ts_dt
                if ts_bounds[1] is None or ts_dt > ts_bounds[1]:
                    ts_bounds[1] = ts_dt

        # Sanitize source file and skip useless references (both fields absent).
        source_file = _sanitize_source_file(normalized.get("sourceFile"))
        source_line = normalized.get("sourceLine")
        if source_file is None and source_line is None:
            return
        if len(entry["evidenceReferences"]) < MAX_EVIDENCE_REFS:
            entry["evidenceReferences"].append(
                {
                    "sourceFile": source_file,
                    "sourceLine": source_line,
                }
            )

    def incident_count(self) -> int:
        """Number of unique collapsed incident signatures accumulated so far."""
        return len(self._incidents)

    def build_artifact(
        self,
        *,
        benchmark_window: dict[str, Any] | None = None,
        record_counts: dict[str, int] | None = None,
    ) -> dict[str, Any]:
        """Return the complete MCP-ready incident evidence artifact dict.

        benchmark_window: the summary's benchmarkWindow dict, or None.
        record_counts: keys included/excluded/missingTimestamp/invalidTimestamp,
            or None when no benchmark window was active.
        """
        # Sort incidents by all signature fields for deterministic output.
        sorted_items = sorted(
            self._incidents.items(),
            key=lambda kv: (
                kv[1]["service"] or "",
                kv[1]["stage"] or "",
                kv[1]["failureCode"] or "",
                kv[1]["failureAction"] or "",
                kv[1]["traceId"] or "",
                kv[1]["sourcePath"] or "",
                kv[1]["sourceType"] or "",
            ),
        )

        # Format per-incident chronological timestamps into UTC strings.
        sorted_incidents = []
        for sig, inc in sorted_items:
            first_dt, last_dt = self._incident_ts[sig]
            inc_out = dict(inc)
            inc_out["firstTimestamp"] = format_utc_datetime(first_dt) if first_dt is not None else None
            inc_out["lastTimestamp"] = format_utc_datetime(last_dt) if last_dt is not None else None
            sorted_incidents.append(inc_out)

        artifact: dict[str, Any] = {"schemaVersion": INCIDENT_SCHEMA_VERSION}

        if self._run_id is not None:
            artifact["runId"] = self._run_id
        if self._dig_plate_id is not None:
            artifact["digPlateId"] = self._dig_plate_id

        if benchmark_window is not None:
            artifact["benchmarkWindow"] = benchmark_window

        artifact["incidents"] = sorted_incidents

        artifact["metrics"] = {
            "finalKafkaLag": self._final_kafka_lag,
            "manifestCollisionCount": self._final_collision_count,
        }

        # Include inputMutation only when evidence is present.
        if self._mutation_detected is not None or self._changed_input_count is not None:
            artifact["inputMutation"] = {
                "detected": self._mutation_detected,
                "changedInputCount": self._changed_input_count,
            }

        if record_counts is not None:
            artifact["recordCounts"] = record_counts

        return artifact
