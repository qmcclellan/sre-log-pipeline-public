from src.sre_log_pipeline.batch import find_input_files


def test_find_input_files(tmp_path):
    first = tmp_path / "a.jsonl"
    second = tmp_path / "b.jsonl"
    ignored = tmp_path / "notes.txt"

    first.write_text("{}", encoding="utf-8")
    second.write_text("{}", encoding="utf-8")
    ignored.write_text("ignore", encoding="utf-8")

    files = find_input_files(tmp_path, "*.jsonl")

    assert files == [first, second]
