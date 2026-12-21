from typing import Any


def _as_str(value: Any) -> str | None:
    if value is None:
        return None
    return str(value)


def _as_numeric(value: Any) -> int | float | None:
    # bool is a subclass of int in Python; reject it for numeric fields
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return value
    return None


def _as_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    return None


def normalize_record(
    record: dict[str, Any],
    *,
    source_file: str | None = None,
    source_line: int | None = None,
) -> dict[str, Any]:
    """Map one parsed JSONL record to the StarkGrid normalized evidence schema.

    Missing fields are None. Types are preserved for numeric and boolean fields.
    Identifiers and paths are coerced to str. sourceFile and sourceLine come
    from pipeline parameters, not the record itself.
    """
    return {
        "runId": _as_str(record.get("runId")),
        "digPlateId": _as_str(record.get("digPlateId")),
        "traceId": _as_str(record.get("traceId")),
        "service": _as_str(record.get("service")),
        "stage": _as_str(record.get("stage")),
        "failureCode": _as_str(record.get("failureCode")),
        "failureAction": _as_str(record.get("failureAction")),
        "sourceType": _as_str(record.get("sourceType")),
        "sourceFile": source_file,
        "sourcePath": _as_str(record.get("sourcePath")),
        "sourceLine": source_line,
        "timestamp": _as_str(record.get("timestamp")),
        "benchmarkStart": _as_str(record.get("benchmarkStart")),
        "benchmarkEnd": _as_str(record.get("benchmarkEnd")),
        "finalKafkaLag": _as_numeric(record.get("finalKafkaLag")),
        "inputMutationDetected": _as_bool(record.get("inputMutationDetected")),
        "changedInputCount": _as_numeric(record.get("changedInputCount")),
        "manifestCollisionCount": _as_numeric(record.get("manifestCollisionCount")),
    }
