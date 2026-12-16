import argparse
from pathlib import Path


STOCKS_DIR = Path(__file__).resolve().parent
FILES_DIR = STOCKS_DIR / "files"
CHECKPOINT_FILE = STOCKS_DIR / "completed_cik.txt"


def build_plan(files_dir: Path, cik_filter: str | None = None) -> list[tuple[Path, Path]]:
    plan = []
    destinations: dict[Path, Path] = {}

    for cik_dir in sorted(files_dir.iterdir()):
        if not cik_dir.is_dir():
            continue
        parquet_files = list(cik_dir.rglob("*.parquet"))
        if not parquet_files:
            continue
        if not cik_dir.name.isdigit() or int(cik_dir.name) == 0 or len(cik_dir.name) > 10:
            raise ValueError(f"Parquet folder is not named with a valid numeric CIK: {cik_dir}")
        if cik_filter is not None and int(cik_dir.name) != int(cik_filter):
            continue

        padded_cik = str(int(cik_dir.name)).zfill(10)
        for source in parquet_files:
            if "_" not in source.name:
                raise ValueError(f"Cannot determine filing suffix from filename: {source}")

            _, filing_suffix = source.name.split("_", maxsplit=1)
            destination = source.with_name(f"{padded_cik}_{filing_suffix}")
            if source == destination:
                continue
            if destination.exists():
                raise FileExistsError(f"Migration destination already exists: {destination}")
            if destination in destinations:
                raise FileExistsError(
                    f"Multiple source files map to {destination}: "
                    f"{destinations[destination]} and {source}"
                )

            destinations[destination] = source
            plan.append((source, destination))

    return plan


def refresh_checkpoint(files_dir: Path, checkpoint_file: Path) -> int:
    completed = []
    for cik_dir in sorted(files_dir.iterdir()):
        if not cik_dir.is_dir():
            continue
        if not cik_dir.name.isdigit() or int(cik_dir.name) == 0:
            if any(path.is_file() for path in cik_dir.rglob("*.parquet")):
                raise ValueError(f"Parquet folder is not named with a numeric CIK: {cik_dir}")
            continue

        file_count = sum(
            1 for path in cik_dir.rglob("*.parquet") if path.is_file()
        )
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
        description="Rename Parquet files to use their containing folder's CIK."
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Perform the renames and rebuild completed_cik.txt.",
    )
    parser.add_argument("--cik", help="Limit the migration to one CIK folder.")
    args = parser.parse_args()

    if not FILES_DIR.is_dir():
        raise FileNotFoundError(f"Files folder not found: {FILES_DIR}")
    if args.cik is not None and (
        not args.cik.isdigit() or int(args.cik) == 0 or len(args.cik) > 10
    ):
        parser.error("--cik must be a positive numeric CIK with at most 10 digits")

    plan = build_plan(FILES_DIR, args.cik)
    if not args.apply:
        for source, destination in plan[:25]:
            print(f"Would rename: {source} -> {destination}")
        print(
            f"Dry run complete: {len(plan)} files to rename"
            f"{' for CIK ' + args.cik if args.cik else ''}. "
            "Run with --apply to perform the migration."
        )
        return

    for source, destination in plan:
        source.rename(destination)

    cik_count = refresh_checkpoint(FILES_DIR, CHECKPOINT_FILE)
    print(
        f"Renamed {len(plan)} files and refreshed {CHECKPOINT_FILE} "
        f"with {cik_count} CIKs."
    )


if __name__ == "__main__":
    main()
