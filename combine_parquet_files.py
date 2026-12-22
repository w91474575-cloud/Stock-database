import argparse
from pathlib import Path

import pandas as pd


STOCKS_DIR = Path(__file__).resolve().parent
DEFAULT_SOURCE_DIR = STOCKS_DIR / "parquet-full"
DEFAULT_OUTPUT_DIR = STOCKS_DIR / "parquet-combined"
BUCKET_COUNT = 256
SOURCE_METADATA_COLUMNS = {"source_filename", "source_filing_period"}


def normalize_cik(value: str) -> str:
    cik = str(value).strip()
    if not cik.isdigit() or len(cik) > 10 or int(cik) == 0:
        raise ValueError(f"Invalid CIK: {value!r}")
    return str(int(cik))


def output_path_for_cik(cik: str, output_dir: Path) -> Path:
    normalized_cik = normalize_cik(cik)
    bucket = int(normalized_cik) % BUCKET_COUNT
    return output_dir / f"{bucket:02x}" / f"{normalized_cik.zfill(10)}.parquet"


def _paths_overlap(first: Path, second: Path) -> bool:
    return first == second or first in second.parents or second in first.parents


def _get_cik_sources(cik_dir: Path) -> tuple[list[Path], int]:
    entries = [cik_dir, *cik_dir.rglob("*")]
    sources = sorted(
        path
        for path in entries
        if path.is_file() and path.suffix.casefold() == ".parquet"
    )
    latest_change = max(path.stat().st_mtime_ns for path in entries)
    return sources, latest_change


def _source_period(source: Path) -> str:
    parts = source.stem.split("_", maxsplit=1)
    if len(parts) != 2 or not parts[1]:
        raise ValueError(f"Cannot determine filing period from filename: {source}")
    return parts[1]


def combine_cik(
    cik_dir: Path,
    output_dir: Path,
    force: bool = False,
) -> tuple[Path, bool]:
    cik = normalize_cik(cik_dir.name)
    sources, latest_source_change = _get_cik_sources(cik_dir)
    if not sources:
        raise ValueError(f"No Parquet files found for CIK {cik} in {cik_dir}")

    destination = output_path_for_cik(cik, output_dir)
    if (
        not force
        and destination.is_file()
        and destination.stat().st_mtime_ns >= latest_source_change
    ):
        return destination, False

    frames = []
    for source in sources:
        frame = pd.read_parquet(source)
        collisions = SOURCE_METADATA_COLUMNS.intersection(frame.columns)
        if collisions:
            raise ValueError(
                f"Source file already contains generated metadata column(s) "
                f"{sorted(collisions)}: {source}"
            )
        frame["source_filename"] = source.name
        frame["source_filing_period"] = _source_period(source)
        frames.append(frame)

    combined = pd.concat(frames, ignore_index=True, sort=False)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_output = destination.with_name(f".{destination.name}.tmp")
    try:
        combined.to_parquet(temporary_output, index=False)
        temporary_output.replace(destination)
    finally:
        temporary_output.unlink(missing_ok=True)

    return destination, True


def discover_cik_directories(
    source_dir: Path,
    cik_filter: str | None = None,
) -> list[Path]:
    if not source_dir.is_dir():
        raise FileNotFoundError(f"Source directory not found: {source_dir}")

    normalized_filter = normalize_cik(cik_filter) if cik_filter is not None else None
    directories = []
    seen_ciks = set()

    for cik_dir in sorted(source_dir.iterdir()):
        if not cik_dir.is_dir():
            continue
        if (
            not cik_dir.name.isdigit()
            or len(cik_dir.name) > 10
            or int(cik_dir.name) == 0
        ):
            if any(cik_dir.rglob("*.parquet")):
                raise ValueError(f"Parquet folder is not named with a valid CIK: {cik_dir}")
            continue

        cik = normalize_cik(cik_dir.name)
        if normalized_filter is not None and cik != normalized_filter:
            continue
        if cik in seen_ciks:
            raise ValueError(f"Multiple source folders represent CIK {cik}")
        seen_ciks.add(cik)

        sources, _ = _get_cik_sources(cik_dir)
        if sources:
            directories.append(cik_dir)

    if normalized_filter is not None and not directories:
        raise FileNotFoundError(
            f"No Parquet files found for CIK {normalized_filter} in {source_dir}"
        )
    return directories


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Combine each CIK's quarterly Parquet files into one sharded Parquet file."
        )
    )
    parser.add_argument(
        "--source-dir",
        type=Path,
        default=DEFAULT_SOURCE_DIR,
        help=f"Input CIK folders (default: {DEFAULT_SOURCE_DIR})",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Combined output directory (default: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument("--cik", help="Combine only this CIK.")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Rebuild output even when it is newer than its source files.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show the planned output paths without writing files.",
    )
    args = parser.parse_args()

    source_dir = args.source_dir.resolve()
    output_dir = args.output_dir.resolve()
    if _paths_overlap(source_dir, output_dir):
        parser.error("--source-dir and --output-dir must be separate, non-overlapping trees")
    if args.cik is not None:
        try:
            normalize_cik(args.cik)
        except ValueError as err:
            parser.error(str(err))

    cik_directories = discover_cik_directories(source_dir, args.cik)
    planned = [
        (cik_dir, output_path_for_cik(cik_dir.name, output_dir))
        for cik_dir in cik_directories
    ]

    if args.dry_run:
        for _, destination in planned[:25]:
            print(f"Would write: {destination}")
        print(
            f"Dry run complete: {len(planned)} CIKs found. "
            "Run without --dry-run to combine their files."
        )
        return

    written = 0
    skipped = 0
    for cik_dir, _ in planned:
        destination, was_written = combine_cik(cik_dir, output_dir, force=args.force)
        if was_written:
            written += 1
            print(f"Combined CIK {normalize_cik(cik_dir.name)} -> {destination}")
        else:
            skipped += 1
            print(f"Up to date: {destination}")

    print(f"Finished: {written} combined, {skipped} up to date.")


if __name__ == "__main__":
    main()
