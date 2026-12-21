from pathlib import Path
from typing import Any


def render_markdown_summary(summary: dict[str, Any]) -> str:
    lines: list[str] = []

    lines.append("# SRE Log Pipeline Summary")
    lines.append("")
    lines.append(f"- Input path: `{summary['inputPath']}`")
    lines.append(f"- Total records: {summary['totalRecords']}")
    lines.append(f"- Invalid records: {summary['invalidRecords']}")
    lines.append("")

    groups = summary.get("groups", {})
    for group_name, values in groups.items():
        lines.append(f"## Group: `{group_name}`")
        lines.append("")
        if not values:
            lines.append("_No values found._")
            lines.append("")
            continue

        lines.append("| Value | Count |")
        lines.append("|---|---:|")
        for value, count in values.items():
            lines.append(f"| {value} | {count} |")
        lines.append("")

    trace_samples = summary.get("traceSamples", [])
    lines.append("## Trace Samples")
    lines.append("")
    if trace_samples:
        for trace_id in trace_samples:
            lines.append(f"- `{trace_id}`")
    else:
        lines.append("_No trace samples found._")

    lines.append("")
    return "\n".join(lines)


def write_markdown_summary(summary: dict[str, Any], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(render_markdown_summary(summary), encoding="utf-8")
