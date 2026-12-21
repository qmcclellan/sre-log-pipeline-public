from pathlib import Path


def find_input_files(input_dir: Path, glob_pattern: str) -> list[Path]:
    return sorted(
        path
        for path in input_dir.glob(glob_pattern)
        if path.is_file()
    )
