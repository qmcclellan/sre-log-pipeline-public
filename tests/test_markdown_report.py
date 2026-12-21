from src.sre_log_pipeline.markdown_report import render_markdown_summary


def test_render_markdown_summary():
    summary = {
        "inputPath": "/tmp/dlq.jsonl",
        "totalRecords": 3,
        "invalidRecords": 1,
        "groups": {
            "module": {
                "Hermes": 2,
                "Argus": 1,
            },
            "error.reason": {
                "missing template": 2,
                "timeout": 1,
            },
        },
        "traceSamples": ["trace-1", "trace-2"],
    }

    markdown = render_markdown_summary(summary)

    assert "# SRE Log Pipeline Summary" in markdown
    assert "- Total records: 3" in markdown
    assert "- Invalid records: 1" in markdown
    assert "## Group: `module`" in markdown
    assert "| Hermes | 2 |" in markdown
    assert "| missing template | 2 |" in markdown
    assert "- `trace-1`" in markdown
