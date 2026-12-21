import argparse
import json
import shutil
from datetime import datetime
from pathlib import Path
from typing import Any

from src.sre_log_pipeline.batch import find_input_files
from src.sre_log_pipeline.jsonl_summary import summarize_jsonl, write_summary
from src.sre_log_pipeline.markdown_report import write_markdown_summary
from src.sre_log_pipeline.storage import build_manifest, resolve_lineage_paths, write_manifest
from src.sre_log_pipeline.timestamp import format_utc_datetime, parse_aware_datetime


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sre-log-pipeline",
        description="Summarize JSONL operational evidence files.",
    )
    parser.add_argument(
        "--input",
        required=False,
        help="Path to JSONL input file.",
    )
    parser.add_argument(
        "--input-dir",
        required=False,
        default=None,
        help="Directory of JSONL files to summarize in batch mode.",
    )
    parser.add_argument(
        "--glob",
        required=False,
        default="*.jsonl",
        help="Glob pattern used with --input-dir.",
    )
    parser.add_argument(
        "--output",
        required=False,
        default="/tmp/sre-log-summary.json",
        help="Path to write summary JSON.",
    )
    parser.add_argument(
        "--group-by",
        action="append",
        default=None,
        help="Field to group by. Can be repeated. Supports dotted keys like error.reason.",
    )
    parser.add_argument(
        "--sample-limit",
        type=int,
        default=10,
        help="Maximum number of trace samples to keep.",
    )
    parser.add_argument(
        "--max-bytes-per-file",
        type=int,
        default=None,
        help="Maximum bytes to scan per file. Large files are scanned from the tail.",
    )
    parser.add_argument(
        "--only-failures",
        action="store_true",
        help="Only include records with common failure or error indicators.",
    )
    parser.add_argument(
        "--output-root",
        required=False,
        default=None,
        help="Directory where source-named summary folders should be written.",
    )
    parser.add_argument(
        "--source-name",
        required=False,
        default=None,
        help="Name of the source/project being summarized. Used as the output folder name.",
    )
    parser.add_argument(
        "--markdown-output",
        required=False,
        default=None,
        help="Optional path to write a human-readable Markdown summary.",
    )
    parser.add_argument(
        "--adapter",
        required=False,
        default=None,
        choices=["starkgrid"],
        help="Evidence adapter for normalized JSONL output. Supported: starkgrid.",
    )
    parser.add_argument(
        "--normalized-output",
        required=False,
        default=None,
        help="Path for normalized adapter JSONL output in direct mode (requires --adapter).",
    )
    parser.add_argument(
        "--benchmark-start",
        required=False,
        default=None,
        metavar="ISO8601",
        help=(
            "Inclusive start of the benchmark window. Timezone-aware ISO-8601 timestamp. "
            "Must be supplied with --benchmark-end. Requires --adapter starkgrid."
        ),
    )
    parser.add_argument(
        "--benchmark-end",
        required=False,
        default=None,
        metavar="ISO8601",
        help=(
            "Inclusive end of the benchmark window. Timezone-aware ISO-8601 timestamp. "
            "Must be supplied with --benchmark-start. Requires --adapter starkgrid."
        ),
    )
    return parser


def process_input_file(
    input_path: Path,
    output: Path,
    markdown_output: Path | None,
    output_root: Path | None,
    source_name: str | None,
    group_by: list[str] | None,
    sample_limit: int,
    max_bytes_per_file: int | None,
    only_failures: bool,
    adapter: str | None = None,
    normalized_output: Path | None = None,
    benchmark_start: datetime | None = None,
    benchmark_end: datetime | None = None,
) -> None:
    if max_bytes_per_file is not None and max_bytes_per_file <= 0:
        raise ValueError("max_bytes_per_file must be greater than zero")

    # Resolve lineage paths early so normalized destinations are known before streaming starts
    if output_root:
        paths = resolve_lineage_paths(
            input_path=input_path,
            output_root=output_root,
            source_name=source_name,
        )
    else:
        paths = None

    norm_run_path: Path | None = None
    norm_latest_path: Path | None = None

    if adapter == "starkgrid":
        if paths:
            norm_run_path = paths["normalized_run"]
            norm_latest_path = paths["normalized_latest"]
        elif normalized_output:
            norm_run_path = normalized_output
        else:
            raise SystemExit(
                "--adapter starkgrid requires --output-root (lineage mode) "
                "or --normalized-output (direct mode)"
            )

    normalized_count: int | None = None
    incident_artifact: dict[str, Any] | None = None
    _incident_count: int | None = None
    _incident_schema_version: str | None = None

    if norm_run_path is not None:
        from src.sre_log_pipeline.adapters.starkgrid import normalize_record
        from src.sre_log_pipeline.timestamp import classify_timestamp
        from src.sre_log_pipeline.adapters.incident import (
            IncidentAccumulator,
            INCIDENT_SCHEMA_VERSION,
        )
        _incident_schema_version = INCIDENT_SCHEMA_VERSION

        # Pre-compute formatted window strings if benchmark filtering is active.
        # benchmark_start and benchmark_end are always both set or both None (CLI invariant).
        bench_start_str: str | None = None
        bench_end_str: str | None = None
        if benchmark_start is not None:
            assert benchmark_end is not None
            bench_start_str = format_utc_datetime(benchmark_start)
            bench_end_str = format_utc_datetime(benchmark_end)

        norm_run_path.parent.mkdir(parents=True, exist_ok=True)
        _count = 0
        bench_included = 0
        bench_excluded = 0
        bench_missing = 0
        bench_invalid = 0
        _accumulator = IncidentAccumulator()

        with norm_run_path.open("w", encoding="utf-8") as norm_file:
            def _record_callback(record: dict[str, Any], source_line: int | None) -> None:
                nonlocal _count, bench_included, bench_excluded, bench_missing, bench_invalid
                normalized = normalize_record(
                    record,
                    source_file=str(input_path),
                    source_line=source_line,
                )

                if bench_start_str is not None:
                    # CLI window is authoritative — override any input benchmark fields.
                    normalized["benchmarkStart"] = bench_start_str
                    normalized["benchmarkEnd"] = bench_end_str
                    assert benchmark_start is not None
                    assert benchmark_end is not None
                    classification = classify_timestamp(
                        normalized["timestamp"],
                        benchmark_start,
                        benchmark_end,
                    )
                    if classification == "included":
                        bench_included += 1
                        norm_file.write(json.dumps(normalized) + "\n")
                        _count += 1
                        _accumulator.ingest(normalized)
                    elif classification == "excluded":
                        bench_excluded += 1
                    elif classification == "missing":
                        bench_missing += 1
                    else:
                        bench_invalid += 1
                else:
                    norm_file.write(json.dumps(normalized) + "\n")
                    _count += 1
                    _accumulator.ingest(normalized)

            summary = summarize_jsonl(
                input_path=input_path,
                group_fields=group_by,
                sample_limit=sample_limit,
                max_bytes_per_file=max_bytes_per_file,
                only_failures=only_failures,
                record_callback=_record_callback,
            )

        normalized_count = _count

        if bench_start_str is not None:
            summary["benchmarkWindow"] = {
                "start": bench_start_str,
                "end": bench_end_str,
                "boundary": "inclusive",
            }
            summary["benchmarkIncludedRecords"] = bench_included
            summary["benchmarkExcludedRecords"] = bench_excluded
            summary["benchmarkMissingTimestampRecords"] = bench_missing
            summary["benchmarkInvalidTimestampRecords"] = bench_invalid

        # Build incident artifact after benchmarkWindow is finalized in summary.
        _record_counts: dict[str, int] | None = None
        if bench_start_str is not None:
            _record_counts = {
                "included": bench_included,
                "excluded": bench_excluded,
                "missingTimestamp": bench_missing,
                "invalidTimestamp": bench_invalid,
            }
        incident_artifact = _accumulator.build_artifact(
            benchmark_window=summary.get("benchmarkWindow"),
            record_counts=_record_counts,
        )
        _incident_count = _accumulator.incident_count()

        if norm_latest_path is not None:
            norm_latest_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(norm_run_path, norm_latest_path)

        print(f"Normalized JSONL written: {norm_run_path}")
        if norm_latest_path:
            print(f"Latest normalized JSONL: {norm_latest_path}")
    else:
        summary = summarize_jsonl(
            input_path=input_path,
            group_fields=group_by,
            sample_limit=sample_limit,
            max_bytes_per_file=max_bytes_per_file,
            only_failures=only_failures,
        )

    if paths:
        write_summary(summary, paths["run_json"])
        write_summary(summary, paths["latest_json"])
        write_markdown_summary(summary, paths["run_markdown"])
        write_markdown_summary(summary, paths["latest_markdown"])

        if incident_artifact is not None:
            _inc_run = paths["incident_run"]
            _inc_run.parent.mkdir(parents=True, exist_ok=True)
            _inc_run.write_text(
                json.dumps(incident_artifact, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            _inc_latest = paths["incident_latest"]
            _inc_latest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(_inc_run, _inc_latest)
            print(f"Incident evidence written: {_inc_run}")

        manifest = build_manifest(
            summary=summary,
            source_name=source_name,
            source_slug=str(paths["source_slug"]),
            run_id=str(paths["run_id"]),
            adapter=adapter,
            normalized_records=normalized_count,
            incident_count=_incident_count,
            incident_schema_version=_incident_schema_version,
        )
        write_manifest(manifest, paths["manifest"])

        print(f"Run summary written: {paths['run_json']}")
        print(f"Latest summary written: {paths['latest_json']}")
        print(f"Manifest written: {paths['manifest']}")
    else:
        write_summary(summary, output)

        if markdown_output:
            write_markdown_summary(summary, markdown_output)
            print(f"Markdown summary written: {markdown_output}")

        print(f"Summary written: {output}")

    print(f"Total records: {summary['totalRecords']}")
    print(f"Invalid records: {summary['invalidRecords']}")


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    # Validate benchmark window flags before touching the filesystem.
    has_start = args.benchmark_start is not None
    has_end = args.benchmark_end is not None

    if has_start != has_end:
        parser.error("--benchmark-start and --benchmark-end must be supplied together")

    benchmark_start: datetime | None = None
    benchmark_end: datetime | None = None

    if has_start:
        if args.adapter != "starkgrid":
            parser.error("--benchmark-start/--benchmark-end require --adapter starkgrid")

        try:
            benchmark_start = parse_aware_datetime(args.benchmark_start)
        except ValueError as exc:
            parser.error(f"--benchmark-start: {exc}")

        try:
            benchmark_end = parse_aware_datetime(args.benchmark_end)
        except ValueError as exc:
            parser.error(f"--benchmark-end: {exc}")

        # Both are now non-None (parser.error exits on failure above)
        assert benchmark_start is not None
        assert benchmark_end is not None
        if benchmark_start > benchmark_end:
            parser.error("--benchmark-start must be less than or equal to --benchmark-end")

    if args.input_dir:
        if not args.output_root:
            raise SystemExit("--input-dir requires --output-root")
        if args.normalized_output:
            raise SystemExit(
                "--normalized-output is not supported with --input-dir; "
                "batch mode writes per-source normalized.jsonl files under --output-root"
            )

        input_dir = Path(args.input_dir).expanduser().resolve()
        input_files = find_input_files(input_dir, args.glob)

        print(f"Batch input directory: {input_dir}")
        print(f"Matched files: {len(input_files)}")

        for input_file in input_files:
            process_input_file(
                input_path=input_file,
                output=Path(args.output).expanduser().resolve(),
                markdown_output=Path(args.markdown_output).expanduser().resolve() if args.markdown_output else None,
                output_root=Path(args.output_root).expanduser().resolve(),
                source_name=None,
                group_by=args.group_by,
                sample_limit=args.sample_limit,
                max_bytes_per_file=args.max_bytes_per_file,
                only_failures=args.only_failures,
                adapter=args.adapter,
                normalized_output=None,
                benchmark_start=benchmark_start,
                benchmark_end=benchmark_end,
            )

        return

    if not args.input:
        print("sre-log-pipeline is running.")
        return

    input_path = Path(args.input).expanduser().resolve()
    process_input_file(
        input_path=input_path,
        output=Path(args.output).expanduser().resolve(),
        markdown_output=Path(args.markdown_output).expanduser().resolve() if args.markdown_output else None,
        output_root=Path(args.output_root).expanduser().resolve() if args.output_root else None,
        source_name=args.source_name,
        group_by=args.group_by,
        sample_limit=args.sample_limit,
        max_bytes_per_file=args.max_bytes_per_file,
        only_failures=args.only_failures,
        adapter=args.adapter,
        normalized_output=Path(args.normalized_output).expanduser().resolve() if args.normalized_output else None,
        benchmark_start=benchmark_start,
        benchmark_end=benchmark_end,
    )


if __name__ == "__main__":
    main()
