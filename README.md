# sre-log-pipeline

[![tests](https://github.com/qmcclellan/sre-log-pipeline-public/actions/workflows/test.yml/badge.svg)](https://github.com/qmcclellan/sre-log-pipeline-public/actions/workflows/test.yml)

Python SRE log evidence distiller: JSONL summaries, Markdown reports, invalid-record counts, trace samples, manifests, batch mode, bounded scans for large files, and timestamped run folders.

`sre-log-pipeline` turns operational JSONL logs into small, structured operator evidence that is easier to inspect, archive, and share during troubleshooting or incident review.

## Why this matters for SRE/DevOps

Large operational logs are useful, but they are often awkward during an incident. Opening a giant JSONL export in a browser or editor can be slow, noisy, and hard to share.

This tool creates a small evidence bundle from those logs:

- `summary.json` for machines and downstream tooling
- `summary.md` for humans and incident notes
- invalid-record counts so broken log lines are visible
- trace samples for follow-up investigation
- grouped counts for common fields like `module` or `error.reason`
- optional lineage folders with `latest/` and `runs/<timestamp>/`

It is intentionally CLI-first and dependency-light.

## Run

```bash
python -m src.sre_log_pipeline.main \
  --input /tmp/service-events.jsonl \
  --output /tmp/sre-log-summary.json
```

## Test

```bash
python -m pytest
```

## Example input

```jsonl
{"traceId":"trace-1","module":"api","status":"ok"}
{"traceId":"trace-2","module":"worker","error":{"reason":"timeout"}}
not-json
{"traceId":"trace-3","module":"worker","level":"ERROR"}
```

## Example output

```json
{
  "totalRecords": 3,
  "includedRecords": 3,
  "filteredRecords": 0,
  "invalidRecords": 1,
  "onlyFailures": false,
  "groups": {
    "module": {
      "worker": 2,
      "api": 1
    },
    "error.reason": {
      "unknown": 2,
      "timeout": 1
    }
  },
  "traceSamples": ["trace-1", "trace-2", "trace-3"],
  "scanMode": "full",
  "truncated": false
}
```

## Grouping fields

By default, the tool groups records by:

- `module`
- `error.reason`

You can override or add grouping fields with repeated `--group-by` options. Dotted keys are supported.

```bash
python -m src.sre_log_pipeline.main \
  --input /tmp/service-events.jsonl \
  --output /tmp/summary.json \
  --group-by service \
  --group-by error.reason \
  --group-by status
```

## Failure-focused summaries

Use `--only-failures` to include only records with common failure or error indicators.

```bash
python -m src.sre_log_pipeline.main \
  --input /tmp/service-events.jsonl \
  --output /tmp/failures-summary.json \
  --only-failures
```

Failure indicators include:

- `failureAction`
- `failureCode`
- `error`
- `error.reason`
- `level=ERROR`
- `status=failed`

The summary keeps both totals:

- `totalRecords`: valid JSON records scanned
- `includedRecords`: records included after filtering
- `filteredRecords`: valid records skipped by `--only-failures`

## Using with large logs

Use `--max-bytes-per-file` to scan only the tail of very large files.

```bash
python -m src.sre_log_pipeline.main \
  --input /tmp/large-service-events.jsonl \
  --output /tmp/large-summary.json \
  --max-bytes-per-file 4194304
```

When the input file is larger than the byte limit, the tool scans from the tail and records scan metadata:

```json
{
  "scanMode": "tail",
  "originalBytes": 900000000,
  "scannedBytes": 4194304,
  "maxBytesPerFile": 4194304,
  "truncated": true
}
```

This is useful when recent failures matter more than reading the entire historical file.

## Lineage summary output

`sre-log-pipeline` can write summaries into a lineage-friendly folder structure.

```bash
python -m src.sre_log_pipeline.main \
  --input /tmp/service-events.jsonl \
  --output-root /tmp/sre-summaries \
  --source-name "Service Events" \
  --sample-limit 25
```

This writes:

```text
/tmp/sre-summaries/service-events/latest/summary.json
/tmp/sre-summaries/service-events/latest/summary.md
/tmp/sre-summaries/service-events/runs/<timestamp>/summary.json
/tmp/sre-summaries/service-events/runs/<timestamp>/summary.md
/tmp/sre-summaries/service-events/runs/<timestamp>/manifest.json
```

The `latest/` folder is for the current operator view.

The `runs/<timestamp>/` folder is for lineage, historical comparison, and archived troubleshooting evidence.

## Batch input directory mode

`sre-log-pipeline` can summarize multiple JSONL files from one input directory.

```bash
python -m src.sre_log_pipeline.main \
  --input-dir /tmp/evidence-batch \
  --glob "*.jsonl" \
  --output-root /tmp/sre-batch-summaries \
  --sample-limit 25
```

Each input file becomes its own source folder.

Example input:

```text
/tmp/evidence-batch/api-events.jsonl
/tmp/evidence-batch/worker-events.jsonl
```

Example output:

```text
/tmp/sre-batch-summaries/api-events/latest/summary.md
/tmp/sre-batch-summaries/api-events/runs/<timestamp>/manifest.json
/tmp/sre-batch-summaries/worker-events/latest/summary.md
/tmp/sre-batch-summaries/worker-events/runs/<timestamp>/manifest.json
```

## Optional evidence adapter: StarkGrid

Use `--adapter starkgrid` to produce a normalized `normalized.jsonl` alongside the
standard summary. Each accepted record is streamed directly to the output file — no
unbounded accumulation in memory.

**Lineage mode** (recommended):

```bash
python -m src.sre_log_pipeline.main \
  --input /tmp/service-events.jsonl \
  --output-root /tmp/sre-summaries \
  --source-name "StarkGrid DLQ" \
  --adapter starkgrid
```

Produces:

```text
/tmp/sre-summaries/starkgrid-dlq/latest/normalized.jsonl
/tmp/sre-summaries/starkgrid-dlq/runs/<timestamp>/normalized.jsonl
```

**Direct mode**:

```bash
python -m src.sre_log_pipeline.main \
  --input /tmp/service-events.jsonl \
  --output /tmp/summary.json \
  --adapter starkgrid \
  --normalized-output /tmp/normalized.jsonl
```

Normalized fields per record: `runId`, `digPlateId`, `traceId`, `service`, `stage`,
`failureCode`, `failureAction`, `sourceType`, `sourceFile`, `sourcePath`,
`sourceLine`, `timestamp`, `benchmarkStart`, `benchmarkEnd`, `finalKafkaLag`,
`inputMutationDetected`, `changedInputCount`, `manifestCollisionCount`.

Missing fields are `null`. Numeric and boolean types are preserved. `sourceFile` and
`sourceLine` are supplied by the pipeline, not the record. Full scans carry one-based
`sourceLine`; tail scans set `sourceLine` to `null`.

`--only-failures` also limits the normalized output to included records.

### Benchmark-window filtering

Use `--benchmark-start` and `--benchmark-end` to restrict normalized evidence to a
specific operator-defined time interval. This prevents later events from long-lived
container or application logs from being attributed to an earlier benchmark run.

```bash
python -m src.sre_log_pipeline.main \
  --input /tmp/service-events.jsonl \
  --output-root /tmp/sre-summaries \
  --source-name "StarkGrid DLQ" \
  --adapter starkgrid \
  --benchmark-start "2026-06-19T17:06:46Z" \
  --benchmark-end   "2026-06-19T18:13:41Z"
```

Rules:

- Both flags must be supplied together.
- Both require `--adapter starkgrid`.
- Both values must be timezone-aware ISO-8601 timestamps (`Z` or `+HH:MM` suffix).
  Naive timestamps without timezone information are rejected.
- `--benchmark-start` must be less than or equal to `--benchmark-end`.
- The interval is **inclusive** at both ends: an event exactly at start or exactly
  at end is included.
- The CLI-provided interval applies to every input file in the current invocation,
  including batch mode.
- The CLI window overrides any `benchmarkStart`/`benchmarkEnd` fields copied from
  input records.
- Events with missing, malformed, or timezone-naive timestamps are excluded from
  normalized output and counted separately in the summary.
- Benchmark filtering controls normalized adapter evidence only. The aggregate
  `includedRecords`/`totalRecords` summary semantics are otherwise unchanged.

When a benchmark window is active, `summary.json` gains four additive counters:

```json
{
  "benchmarkWindow": {
    "start": "2026-06-19T17:06:46Z",
    "end": "2026-06-19T18:13:41Z",
    "boundary": "inclusive"
  },
  "benchmarkIncludedRecords": 12,
  "benchmarkExcludedRecords": 4,
  "benchmarkMissingTimestampRecords": 1,
  "benchmarkInvalidTimestampRecords": 2
}
```

Without `--benchmark-start`/`--benchmark-end`, the summary and manifest shapes are
completely unchanged from the non-benchmark case.

### MCP-ready incident evidence

When `--adapter starkgrid` is combined with `--output-root` (lineage mode), the
pipeline also writes an `incident-evidence.json` artifact to each run folder and
`latest/`. This artifact collapses normalized records into unique incidents, applies
gauge suppression, and produces a compact, versioned JSON file suitable for a
read-only MCP evidence server.

```text
/tmp/sre-summaries/starkgrid-dlq/latest/incident-evidence.json
/tmp/sre-summaries/starkgrid-dlq/runs/<timestamp>/incident-evidence.json
```

**Incident collapse**: Records sharing the same `(service, stage, failureCode,
failureAction, traceId, sourcePath, sourceType)` collapse into one entry with an
`occurrences` counter and bounded `evidenceReferences` (up to 5 per incident).

**Gauge suppression**: `finalKafkaLag` and `manifestCollisionCount` are stored as
scalars — last non-null value wins. Zero is preserved.

**Mutation evidence**: `inputMutationDetected` uses any-True logic (once True is
seen, it stays True). `changedInputCount` uses last-non-null.

**Determinism**: Incidents are sorted by their 7-field signature key. JSON is
serialized with `sort_keys=True`. Two runs on the same input produce byte-identical
artifacts.

The `manifest.json` references the artifact:

```json
{
  "incidentEvidenceFile": "incident-evidence.json",
  "incidentCount": 2,
  "incidentSchemaVersion": "1.0"
}
```

`incident-evidence.json` is only written in lineage mode. Direct mode
(`--normalized-output`) produces no incident artifact.

The adapter is optional and explicit. Without `--adapter`, no normalized file is
produced and the standard summary outputs are unchanged.

## Optional sidecar use with StarkGrid/Athena

This project is standalone and CLI-first. It is not a StarkGrid module.

A private StarkGrid/Athena workflow can use `sre-log-pipeline` as a sidecar
distiller for large Observer, metrics, or evidence JSONL exports. The sidecar creates
smaller summaries that are easier for humans to inspect and easier for dashboards or
downstream tools to ingest.

The `--adapter starkgrid` flag activates structured normalized output suitable for
downstream StarkGrid ingestion.

## Project notes

Generated originally from [Forge](https://github.com/qmcclellan/forge)'s `python-worker` template.

The sample data in `tests/fixtures/` and the runbook is made up for tests and examples; it contains no real logs.
