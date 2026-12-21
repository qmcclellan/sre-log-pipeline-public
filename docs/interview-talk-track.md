# sre-log-pipeline Interview Talk Track

## What It Does

A small SRE-style log ingestion pipeline.

## Stack

- Python
- pytest
- Git

## Demo

    python -m pytest
    python3 -m src.sre_log_pipeline.main

## Lineage and Operator Value

I extended `sre-log-pipeline` beyond basic parsing so it can produce lineage-friendly evidence folders.

The tool now writes both:

- `latest/` summaries for current operator visibility
- `runs/<timestamp>/` summaries for historical lineage

This matters because large raw DLQ or evidence files can be difficult to inspect directly in a browser or dashboard. Instead, the tool reduces large JSONL evidence into small machine-readable and human-readable artifacts.

Example structure:

    evidence-summaries/starkgrid-dlq/
      latest/
        summary.json
        summary.md
      runs/
        20260609T200453Z/
          summary.json
          summary.md
          manifest.json

This demonstrates:

- practical observability thinking
- file-based evidence processing
- lineage-aware storage
- operator-focused reporting
- future StarkGrid ingestion compatibility

The goal is not to replace Prometheus. Prometheus handles time-series metrics. This tool handles file-based evidence, DLQ summaries, trace samples, and human-readable incident context.

## Batch Mode

I added batch mode so the tool can summarize multiple JSONL evidence files from a directory.

Example:

    python -m src.sre_log_pipeline.main \
      --input-dir /tmp/starkgrid-evidence-batch \
      --glob "*.jsonl" \
      --output-root /tmp/sre-batch-summaries \
      --sample-limit 25

Each input file is treated as its own evidence source and gets its own output folder.

This is important for StarkGrid-style operations because different modules or systems may produce separate evidence files. Batch mode lets the operator summarize many sources at once while preserving separate lineage.

Example:

    control-dlq.jsonl       -> summaries/control-dlq/
    worker-argus.jsonl     -> summaries/worker-argus/
    hecate-decisions.jsonl -> summaries/hecate-decisions/

This supports a practical workflow:

- collect raw evidence files
- summarize them in batch
- write small reports to NFS or a shared evidence directory
- ingest the small reports into StarkGrid later
- keep source-level lineage through timestamped run folders
