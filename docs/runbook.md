# sre-log-pipeline Runbook

## StarkGrid Adapter Smoke Test

Run with adapter in lineage mode:

    rm -rf /tmp/sre-adapter-smoke

    python -m src.sre_log_pipeline.main \
      --input /tmp/starkgrid-dlq-sample.jsonl \
      --output-root /tmp/sre-adapter-smoke \
      --source-name "StarkGrid DLQ" \
      --adapter starkgrid \
      --sample-limit 5

Verify files:

    find /tmp/sre-adapter-smoke -type f | sort

Expected additional file alongside standard outputs:

    /tmp/sre-adapter-smoke/starkgrid-dlq/latest/normalized.jsonl
    /tmp/sre-adapter-smoke/starkgrid-dlq/runs/<timestamp>/normalized.jsonl

Check normalized content:

    cat /tmp/sre-adapter-smoke/starkgrid-dlq/runs/*/normalized.jsonl

Check manifest includes adapter metadata:

    cat /tmp/sre-adapter-smoke/starkgrid-dlq/runs/*/manifest.json

Expected manifest fields:

    "adapter": "starkgrid"
    "normalizedJsonl": "normalized.jsonl"
    "normalizedRecords": <count>

Run with adapter in direct mode:

    python -m src.sre_log_pipeline.main \
      --input /tmp/starkgrid-dlq-sample.jsonl \
      --output /tmp/summary.json \
      --adapter starkgrid \
      --normalized-output /tmp/normalized.jsonl

Verify no normalized file is produced without adapter:

    python -m src.sre_log_pipeline.main \
      --input /tmp/starkgrid-dlq-sample.jsonl \
      --output-root /tmp/sre-no-adapter-smoke \
      --source-name "StarkGrid DLQ"

    find /tmp/sre-no-adapter-smoke -name "normalized.jsonl" | wc -l
    # Expected: 0

Notes:
- Full scans preserve one-based sourceLine in normalized records.
- Tail scans set sourceLine to null.
- Malformed and blank lines produce no normalized records.
- --only-failures also limits normalized output to included records.
- Benchmark-window filtering is active when --benchmark-start and --benchmark-end are supplied.

## Benchmark-Window Filtering Smoke Test

Run with an explicit benchmark window (inclusive at both ends):

    rm -rf /tmp/sre-bench-smoke

    python -m src.sre_log_pipeline.main \
      --input /tmp/starkgrid-dlq-sample.jsonl \
      --output-root /tmp/sre-bench-smoke \
      --source-name "StarkGrid DLQ" \
      --adapter starkgrid \
      --benchmark-start "2026-06-19T17:06:46Z" \
      --benchmark-end   "2026-06-19T18:13:41Z"

Verify benchmark counters in the summary:

    cat /tmp/sre-bench-smoke/starkgrid-dlq/runs/*/summary.json | python3 -m json.tool

Expected additional fields in summary.json:

    "benchmarkWindow": { "start": "...", "end": "...", "boundary": "inclusive" }
    "benchmarkIncludedRecords": <count>
    "benchmarkExcludedRecords": <count>
    "benchmarkMissingTimestampRecords": <count>
    "benchmarkInvalidTimestampRecords": <count>

Verify only in-window records appear in normalized output:

    cat /tmp/sre-bench-smoke/starkgrid-dlq/runs/*/normalized.jsonl

Verify that start-before-end and both-flags-required rules are enforced:

    python -m src.sre_log_pipeline.main \
      --input /tmp/starkgrid-dlq-sample.jsonl \
      --output-root /tmp/sre-bench-smoke \
      --adapter starkgrid \
      --benchmark-start "2026-06-19T18:13:41Z" \
      --benchmark-end   "2026-06-19T17:06:46Z"
    # Expected: error exit (start > end)

    python -m src.sre_log_pipeline.main \
      --input /tmp/starkgrid-dlq-sample.jsonl \
      --output-root /tmp/sre-bench-smoke \
      --adapter starkgrid \
      --benchmark-start "2026-06-19T17:06:46Z"
    # Expected: error exit (end not supplied)

    python -m src.sre_log_pipeline.main \
      --input /tmp/starkgrid-dlq-sample.jsonl \
      --output-root /tmp/sre-bench-smoke \
      --adapter starkgrid \
      --benchmark-start "2026-06-19T17:06:46" \
      --benchmark-end   "2026-06-19T18:13:41"
    # Expected: error exit (naive timestamps — no timezone suffix)

Verify no-window behavior preserves existing summary shape:

    python -m src.sre_log_pipeline.main \
      --input /tmp/starkgrid-dlq-sample.jsonl \
      --output-root /tmp/sre-no-bench-smoke \
      --source-name "StarkGrid DLQ" \
      --adapter starkgrid

    cat /tmp/sre-no-bench-smoke/starkgrid-dlq/runs/*/summary.json | python3 -m json.tool
    # Expected: no benchmarkWindow or benchmarkIncludedRecords fields



## Incident Distillation Smoke Test

Run with adapter in lineage mode to produce incident-evidence.json:

    rm -rf /tmp/sre-incident-smoke

    python -m src.sre_log_pipeline.main \
      --input /tmp/starkgrid-dlq-sample.jsonl \
      --output-root /tmp/sre-incident-smoke \
      --source-name "StarkGrid DLQ" \
      --adapter starkgrid

Verify incident artifact files:

    find /tmp/sre-incident-smoke -name "incident-evidence.json" | sort

Expected:

    /tmp/sre-incident-smoke/starkgrid-dlq/latest/incident-evidence.json
    /tmp/sre-incident-smoke/starkgrid-dlq/runs/<timestamp>/incident-evidence.json

Inspect artifact:

    cat /tmp/sre-incident-smoke/starkgrid-dlq/latest/incident-evidence.json | python3 -m json.tool

Expected top-level keys: schemaVersion, incidents, metrics.
Optional keys when present: runId, digPlateId, benchmarkWindow, inputMutation, recordCounts.

Check manifest references incident artifact:

    cat /tmp/sre-incident-smoke/starkgrid-dlq/runs/*/manifest.json | python3 -m json.tool

Expected manifest fields:

    "incidentEvidenceFile": "incident-evidence.json"
    "incidentCount": <count>
    "incidentSchemaVersion": "1.0"

Verify no incident artifact in direct mode:

    python -m src.sre_log_pipeline.main \
      --input /tmp/starkgrid-dlq-sample.jsonl \
      --output /tmp/direct-summary.json \
      --adapter starkgrid \
      --normalized-output /tmp/direct-normalized.jsonl

    find /tmp -name "incident-evidence.json" | wc -l
    # Expected: 0

Notes:
- incident-evidence.json is only written in lineage mode (--output-root).
- Incidents are collapsed by (service, stage, failureCode, failureAction, traceId, sourcePath, sourceType).
- Evidence references per incident are capped at 5.
- finalKafkaLag and manifestCollisionCount use last-non-null semantics.
- inputMutationDetected uses any-True semantics.
- run/ and latest/ copies are byte-identical.


## Setup

    python3 -m venv .venv
    source .venv/bin/activate
    python -m pip install --upgrade pip
    python -m pip install pytest

## Test

    python -m pytest

## Run

    python3 -m src.sre_log_pipeline.main

## Lineage Output Smoke Test

Run:

    rm -rf /tmp/sre-summaries

    python -m src.sre_log_pipeline.main \
      --input /tmp/starkgrid-dlq-sample.jsonl \
      --output-root /tmp/sre-summaries \
      --source-name "StarkGrid DLQ" \
      --sample-limit 2

Verify:

    find /tmp/sre-summaries -type f | sort

Expected files:

    /tmp/sre-summaries/starkgrid-dlq/latest/summary.json
    /tmp/sre-summaries/starkgrid-dlq/latest/summary.md
    /tmp/sre-summaries/starkgrid-dlq/runs/<timestamp>/summary.json
    /tmp/sre-summaries/starkgrid-dlq/runs/<timestamp>/summary.md
    /tmp/sre-summaries/starkgrid-dlq/runs/<timestamp>/manifest.json

Check the human report:

    cat /tmp/sre-summaries/starkgrid-dlq/latest/summary.md

Check the lineage manifest:

    cat /tmp/sre-summaries/starkgrid-dlq/runs/*/manifest.json

Expected behavior:

- `latest/` is overwritten with the newest summary.
- `runs/<timestamp>/` keeps immutable historical summaries.
- `manifest.json` records source name, source slug, run ID, input path, record counts, and tool name.

## Batch Input Directory Smoke Test

Create sample inputs:

    rm -rf /tmp/starkgrid-evidence-batch /tmp/sre-batch-summaries
    mkdir -p /tmp/starkgrid-evidence-batch

    cat > /tmp/starkgrid-evidence-batch/control-dlq.jsonl <<'JSONL'
    {"traceId":"control-001","module":"Hermes","error":{"reason":"missing template"}}
    {"traceId":"control-002","module":"Hermes","error":{"reason":"missing template"}}
    JSONL

    cat > /tmp/starkgrid-evidence-batch/worker-argus.jsonl <<'JSONL'
    {"traceId":"worker-001","module":"Argus","error":{"reason":"ocr timeout"}}
    {"traceId":"worker-002","module":"Argus","error":{"reason":"ocr timeout"}}
    {"traceId":"worker-003","module":"Argus","error":{"reason":"bad image"}}
    JSONL

Run batch mode:

    python -m src.sre_log_pipeline.main \
      --input-dir /tmp/starkgrid-evidence-batch \
      --glob "*.jsonl" \
      --output-root /tmp/sre-batch-summaries \
      --sample-limit 2

Verify:

    find /tmp/sre-batch-summaries -type f | sort

Expected source folders:

    /tmp/sre-batch-summaries/control-dlq/
    /tmp/sre-batch-summaries/worker-argus/

Each source folder should contain:

    latest/summary.json
    latest/summary.md
    runs/<timestamp>/summary.json
    runs/<timestamp>/summary.md
    runs/<timestamp>/manifest.json

Check reports:

    cat /tmp/sre-batch-summaries/control-dlq/latest/summary.md
    cat /tmp/sre-batch-summaries/worker-argus/latest/summary.md
