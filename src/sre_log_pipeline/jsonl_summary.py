import json
from collections import Counter
from pathlib import Path
from typing import Any, Callable, Iterable


def get_nested_value(record: dict[str, Any], dotted_key: str) -> str:
    current: Any = record

    for part in dotted_key.split("."):
        if not isinstance(current, dict) or part not in current:
            return "unknown"
        current = current[part]

    if current is None:
        return "unknown"

    return str(current)


def has_value(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, (list, dict, tuple, set)):
        return bool(value)
    return True


def is_failure_record(record: dict[str, Any]) -> bool:
    if has_value(record.get("failureAction")):
        return True
    if has_value(record.get("failureCode")):
        return True
    if has_value(record.get("error")):
        return True
    if get_nested_value(record, "error.reason") != "unknown":
        return True
    if str(record.get("level", "")).upper() == "ERROR":
        return True
    if str(record.get("status", "")).lower() == "failed":
        return True
    return False


def build_scan_metadata(
    input_path: Path,
    max_bytes_per_file: int | None = None,
) -> dict[str, Any]:
    if max_bytes_per_file is not None and max_bytes_per_file <= 0:
        raise ValueError("max_bytes_per_file must be greater than zero")

    original_bytes = input_path.stat().st_size
    truncated = max_bytes_per_file is not None and original_bytes > max_bytes_per_file

    return {
        "scanMode": "tail" if truncated else "full",
        "originalBytes": original_bytes,
        "scannedBytes": min(original_bytes, max_bytes_per_file) if truncated else original_bytes,
        "maxBytesPerFile": max_bytes_per_file,
        "truncated": truncated,
    }


def iter_tail_lines(input_path: Path, max_bytes_per_file: int) -> tuple[Iterable[str], int]:
    original_bytes = input_path.stat().st_size
    start_offset = max(original_bytes - max_bytes_per_file, 0)

    with input_path.open("rb") as file:
        file.seek(start_offset)
        data = file.read(max_bytes_per_file)

    if start_offset > 0:
        newline_index = data.find(b"\n")
        if newline_index >= 0:
            data = data[newline_index + 1:]
        else:
            data = b""

    return data.decode("utf-8", errors="replace").splitlines(), len(data)


def summarize_jsonl(
    input_path: Path,
    group_fields: list[str] | None = None,
    sample_limit: int = 10,
    max_bytes_per_file: int | None = None,
    only_failures: bool = False,
    record_callback: Callable[[dict[str, Any], int | None], None] | None = None,
) -> dict[str, Any]:
    group_fields = group_fields or ["module", "error.reason"]
    scan_metadata = build_scan_metadata(input_path, max_bytes_per_file)

    total_records = 0
    invalid_records = 0
    included_records = 0
    filtered_records = 0
    groups: dict[str, Counter[str]] = {
        field: Counter() for field in group_fields
    }
    trace_samples: list[str] = []

    def process_lines(lines: Iterable[str], base_line: int | None = None) -> None:
        nonlocal total_records, invalid_records, included_records, filtered_records
        line_number = base_line

        for raw_line in lines:
            if line_number is not None:
                current_line: int | None = line_number
                line_number += 1
            else:
                current_line = None

            line = raw_line.strip()
            if not line:
                continue

            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                invalid_records += 1
                continue

            total_records += 1

            if only_failures and not is_failure_record(record):
                filtered_records += 1
                continue

            included_records += 1

            for field in group_fields:
                groups[field][get_nested_value(record, field)] += 1

            trace_id = (
                record.get("traceId")
                or record.get("trace_id")
                or record.get("trace")
            )
            if trace_id and len(trace_samples) < sample_limit:
                trace_samples.append(str(trace_id))

            if record_callback is not None:
                record_callback(record, current_line)

    if scan_metadata["scanMode"] == "tail" and max_bytes_per_file is not None:
        lines, scanned_bytes = iter_tail_lines(input_path, max_bytes_per_file)
        scan_metadata["scannedBytes"] = scanned_bytes
        process_lines(lines, base_line=None)
    else:
        with input_path.open("r", encoding="utf-8") as file:
            process_lines(file, base_line=1)

    return {
        "inputPath": str(input_path),
        "totalRecords": total_records,
        "includedRecords": included_records,
        "filteredRecords": filtered_records,
        "onlyFailures": only_failures,
        "invalidRecords": invalid_records,
        "groups": {
            field: dict(counter.most_common())
            for field, counter in groups.items()
        },
        "traceSamples": trace_samples,
        **scan_metadata,
    }


def write_summary(summary: dict[str, Any], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
