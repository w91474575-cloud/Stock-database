import argparse
from collections import defaultdict
from pathlib import Path

import pandas as pd


STOCKS_DIR = Path(__file__).resolve().parent
FILES_DIR = STOCKS_DIR / "files"
CHECKPOINT_FILE = STOCKS_DIR / "completed_cik.txt"


def canonical_frame(path: Path) -> pd.DataFrame:
    frame = pd.read_parquet(path)
    if "ticker" in frame.columns:
        frame = frame.drop(columns=["ticker"])
    frame = frame.reindex(sorted(frame.columns), axis=1)

    row_hashes = pd.util.hash_pandas_object(frame, index=False, categorize=True)
    frame = frame.iloc[row_hashes.argsort(kind="stable")].reset_index(drop=True)
    return frame


def find_duplicate_files(
    files_dir: Path,
    cik_filter: str | None = None,
) -> list[tuple[Path, Path]]:
    duplicate_files = []

    for cik_dir in sorted(files_dir.iterdir()):
        if not cik_dir.is_dir() or not cik_dir.name.isdigit():
            continue
        if cik_filter is not None and int(cik_dir.name) != int(cik_filter):
            continue

        candidates = defaultdict(list)
        for path in cik_dir.rglob("*.parquet"):
            if "_" not in path.name:
                continue
            prefix, filing_key = path.name.split("_", 1)
            candidates[(path.parent, filing_key)].append((prefix, path))

        for copies in candidates.values():
            if len(copies) < 2:
                continue

            copies.sort(key=lambda item: (len(item[0]), item[0]))
            kept_frames = []
            for _, path in copies:
                frame = canonical_frame(path)
                duplicate_of = next(
                    (kept_path for kept_path, kept_frame in kept_frames
                     if frame.equals(kept_frame)),
                    None,
                )
                if duplicate_of is None:
                    kept_frames.append((path, frame))
                else:
                    duplicate_files.append((path, duplicate_of))

    return duplicate_files


def write_completed_cik(files_dir: Path, checkpoint_file: Path) -> int:
    completed = []
    for cik_dir in sorted(files_dir.iterdir()):
        if not cik_dir.is_dir() or not cik_dir.name.isdigit() or int(cik_dir.name) == 0:
            continue
        file_count = sum(1 for path in cik_dir.rglob("*.parquet") if path.is_file())
        if file_count:
            completed.append((str(int(cik_dir.name)), file_count))

    temporary_file = checkpoint_file.with_suffix(".txt.tmp")
    with temporary_file.open("w", encoding="utf-8") as checkpoint:
        for cik, file_count in completed:
            checkpoint.write(f"{cik},{file_count}\n")
    temporary_file.replace(checkpoint_file)
    return len(completed)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Find identical financial parquet files for the same CIK and filing period. "
            "Ticker labels are ignored when comparing legacy files."
        )
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Delete exact duplicates and refresh completed_cik.txt.",
    )
    parser.add_argument(
        "--cik",
        help="Limit the operation to one CIK folder.",
    )
    args = parser.parse_args()

    if not FILES_DIR.is_dir():
        raise FileNotFoundError(f"Files folder not found: {FILES_DIR}")
    if args.cik is not None and (not args.cik.isdigit() or int(args.cik) == 0):
        parser.error("--cik must be a positive numeric CIK")

    duplicates = find_duplicate_files(FILES_DIR, args.cik)
    for duplicate, kept in duplicates[:25]:
        prefix = "Deleting" if args.apply else "Would delete"
        print(f"{prefix}: {duplicate} (identical to {kept})")

    if not args.apply:
        print(
            f"Dry run complete: found {len(duplicates)} exact duplicate files"
            f"{' for CIK ' + args.cik if args.cik else ''}. "
            "Run with --apply to delete them and refresh completed_cik.txt."
        )
        return

    for duplicate, _ in duplicates:
        duplicate.unlink()

    cik_count = write_completed_cik(FILES_DIR, CHECKPOINT_FILE)
    print(
        f"Deleted {len(duplicates)} exact duplicate files and refreshed "
        f"{CHECKPOINT_FILE} with {cik_count} CIKs."
    )


if __name__ == "__main__":
    main()
