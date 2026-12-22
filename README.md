# SRE Log Pipeline

[![tests](https://github.com/qmcclellan/sre-log-pipeline-public/actions/workflows/test.yml/badge.svg)](https://github.com/qmcclellan/sre-log-pipeline-public/actions/workflows/test.yml)

A small Python command-line tool that turns big, messy JSONL log files into a short evidence bundle you can actually read during an incident: a JSON summary for tools, a Markdown report for people, and a dated folder for each run so you can look back later.

Built by [Quentin McClellan](https://quentinmcclellan.com) as part of his SRE and DevOps portfolio.

## The problem it solves

When something breaks, the clues are often buried in a log export that is hundreds of megabytes long. Opening it in an editor is slow, broken lines get missed, and it is hard to hand to a teammate.

This tool reads the log once and gives back the parts that matter:

- **How many records** were read, and how many lines were broken (not valid JSON)
- **Counts by field**, such as which module or error reason shows up most
- **Sample trace IDs** to follow up on
- **Failures only**, if you ask for them
- **A bounded scan** of just the end of a very large file, when recent errors matter most
- **A run history**, with a `latest/` view and a `runs/<timestamp>/` folder per run

It has no third-party runtime dependencies. Only `pytest` is needed to run the tests.

## Quick start

Requires Python 3.10 or newer.

```bash
git clone https://github.com/qmcclellan/sre-log-pipeline-public.git
cd sre-log-pipeline-public

# Make a tiny sample log (one line is deliberately broken)
cat > /tmp/events.jsonl <<'LOG'
{"traceId":"trace-1","module":"api","status":"ok"}
{"traceId":"trace-2","module":"worker","error":{"reason":"timeout"}}
not-json
{"traceId":"trace-3","module":"worker","level":"ERROR"}
LOG

python -m src.sre_log_pipeline.main \
  --input /tmp/events.jsonl \
  --output-root /tmp/sre-summaries \
  --source-name "Service Events"
```

That writes:

```text
/tmp/sre-summaries/service-events/latest/summary.json
/tmp/sre-summaries/service-events/latest/summary.md
/tmp/sre-summaries/service-events/runs/<timestamp>/summary.json
/tmp/sre-summaries/service-events/runs/<timestamp>/summary.md
/tmp/sre-summaries/service-events/runs/<timestamp>/manifest.json
```

And `summary.md` reads like this (real output from the sample above):

```markdown
# SRE Log Pipeline Summary

- Input path: `/tmp/events.jsonl`
- Total records: 3
- Invalid records: 1

## Group: `module`

| Value | Count |
|---|---:|
| worker | 2 |
| api | 1 |

## Group: `error.reason`

| Value | Count |
|---|---:|
| unknown | 2 |
| timeout | 1 |

## Trace Samples

- `trace-1`
- `trace-2`
- `trace-3`
```

## How it works

```mermaid
flowchart LR
    A[JSONL log file<br/>or folder of files] --> B[Reader<br/>full scan or tail scan]
    B --> C{Valid JSON?}
    C -- no --> D[Count as invalid]
    C -- yes --> E[Optional failure filter]
    E --> F[Group counts<br/>+ trace samples]
    F --> G[summary.json]
    F --> H[summary.md]
    G & H --> I[latest/ and runs/timestamp/<br/>+ manifest.json]
    E -. optional adapter .-> J[normalized.jsonl<br/>+ incident-evidence.json]
```

| File | What it does |
|---|---|
| `src/sre_log_pipeline/main.py` | Command-line options and the run flow |
| `src/sre_log_pipeline/jsonl_summary.py` | Reads records, counts groups, applies the failure filter and tail scan |
| `src/sre_log_pipeline/markdown_report.py` | Writes the human-readable report |
| `src/sre_log_pipeline/storage.py` | Builds the `latest/` and `runs/<timestamp>/` folders and the manifest |
| `src/sre_log_pipeline/batch.py` | Finds input files for batch mode |
| `src/sre_log_pipeline/adapters/` | Optional adapter that normalizes records and collapses repeats into unique incidents |

## Common options

| Option | Use it to |
|---|---|
| `--input FILE` / `--output FILE` | Summarize one file into one JSON file |
| `--output-root DIR --source-name NAME` | Write the `latest/` and `runs/` folders |
| `--input-dir DIR --glob "*.jsonl"` | Summarize every matching file in a folder |
| `--group-by FIELD` | Count by another field (repeatable, dotted keys like `error.reason` work) |
| `--only-failures` | Keep only records that look like errors or failures |
| `--max-bytes-per-file N` | Read only the last N bytes of very large files |
| `--sample-limit N` | Keep up to N trace IDs |
| `--adapter starkgrid` | Also write normalized and incident-evidence files |

Full examples for every option, including the adapter and benchmark time windows, are in [docs/usage.md](docs/usage.md). Step-by-step checks are in [docs/runbook.md](docs/runbook.md).

## Tests and CI

```bash
python -m pip install pytest
python -m pytest
```

The suite has 176 tests at v0.2.0. GitHub Actions runs them on every push and pull request to `main` (see the badge above). A `Jenkinsfile` and `Dockerfile` are included for running the same tests and building an image in a self-hosted pipeline.

The incident-evidence output is deterministic: two runs on the same input produce byte-identical files, which the tests check.

## Where it fits

This project stands on its own. It also serves as an optional "sidecar" for StarkGrid, a private document-intelligence platform the author is building, where it shrinks large monitoring and evidence exports into summaries that people and dashboards can read. The `--adapter starkgrid` option exists for that use.

It started from the `python-worker` template in [Forge](https://github.com/qmcclellan/forge), the author's project scaffolding tool.

All sample data in `tests/fixtures/` and the docs is made up for tests and examples. It contains no real logs.

## Skills shown

Command-line tool design in Python, streaming file processing with bounded memory, structured logging and incident evidence, test-driven development with pytest, CI with GitHub Actions and Jenkins, and Docker.

## More

- Portfolio and other projects: [quentinmcclellan.com](https://quentinmcclellan.com)
- Related public repos: [Forge](https://github.com/qmcclellan/forge), [Operator Evidence MCP](https://github.com/qmcclellan/operator-evidence-mcp-public), [StarkGrid Core results](https://github.com/qmcclellan/starkgrid-core-results)
