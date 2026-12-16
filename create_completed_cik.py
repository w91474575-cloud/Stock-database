from pathlib import Path


STOCKS_DIR = Path(__file__).resolve().parent
FILES_DIR = STOCKS_DIR / "files"
CHECKPOINT_FILE = STOCKS_DIR / "completed_cik.txt"


def main() -> None:
    if not FILES_DIR.is_dir():
        raise FileNotFoundError(f"Files folder not found: {FILES_DIR}")

    completed = []
    for cik_dir in sorted(FILES_DIR.iterdir()):
        if not cik_dir.is_dir():
            continue
        if not cik_dir.name.isdigit() or int(cik_dir.name) == 0:
            if any(cik_dir.rglob("*.parquet")):
                raise ValueError(f"Parquet folder is not named with a numeric CIK: {cik_dir}")
            continue

        file_count = sum(1 for path in cik_dir.rglob("*.parquet") if path.is_file())
        if file_count:
            completed.append((str(int(cik_dir.name)), file_count))

    temporary_file = CHECKPOINT_FILE.with_suffix(".txt.tmp")
    with temporary_file.open("w", encoding="utf-8") as checkpoint:
        for cik, file_count in completed:
            checkpoint.write(f"{cik},{file_count}\n")
    temporary_file.replace(CHECKPOINT_FILE)

    print(f"Wrote {len(completed)} CIKs to {CHECKPOINT_FILE}.")


if __name__ == "__main__":
    main()
