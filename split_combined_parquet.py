import argparse
from pathlib import Path

import pandas as pd


STOCKS_DIR = Path(__file__).resolve().parent
DEFAULT_INPUT_DIR = STOCKS_DIR / "parquet-combined"
DEFAULT_OUTPUT_DIR = STOCKS_DIR / "parquet-reconstructed"
DEFAULT_COMPARE_DIR = STOCKS_DIR / "parquet-full"
SOURCE_FILENAME_COLUMN = "source_filename"
SOURCE_PERIOD_COLUMN = "source_filing_period"
SOURCE_METADATA_COLUMNS = [SOURCE_FILENAME_COLUMN, SOURCE_PERIOD_COLUMN]


def normalize_cik(value: str) -> str:
    cik = str(value).strip()
    if not cik.isdigit() or len(cik) > 10 or int(cik) == 0:
        raise ValueError(f"Invalid CIK: {value!r}")
    return str(int(cik))


def paths_overlap(first: Path, second: Path) -> bool:
    return first == second or first in second.parents or second in first.parents


def discover_combined_files(
    input_dir: Path,
    cik_filter: str | None = None,
) -> list[tuple[str, Path]]:
    if not input_dir.is_dir():
        raise FileNotFoundError(f"Combined input directory not found: {input_dir}")

    normalized_filter = normalize_cik(cik_filter) if cik_filter is not None else None
    combined_files = []
    seen_ciks = set()
    for path in sorted(input_dir.rglob("*.parquet")):
        if not path.is_file():
            continue
        try:
            cik = normalize_cik(path.stem)
        except ValueError as err:
            raise ValueError(f"Combined filename must be a numeric CIK: {path}") from err
        if normalized_filter is not None and cik != normalized_filter:
            continue
        if cik in seen_ciks:
            raise ValueError(f"Multiple combined files found for CIK {cik}")
        seen_ciks.add(cik)
        combined_files.append((cik, path))

    if normalized_filter is not None and not combined_files:
        raise FileNotFoundError(
            f"No combined Parquet file found for CIK {normalized_filter} in {input_dir}"
        )
    return combined_files


def _validate_source_filename(filename: object, cik: str, path: Path) -> str:
    if not isinstance(filename, str) or not filename:
        raise ValueError(f"Invalid {SOURCE_FILENAME_COLUMN} value in {path}: {filename!r}")
    source_name = Path(filename)
    if source_name.name != filename or source_name.suffix.casefold() != ".parquet":
        raise ValueError(f"Unsafe or invalid source filename in {path}: {filename!r}")
    prefix, separator, _ = source_name.stem.partition("_")
    if not separator or normalize_cik(prefix) != cik:
        raise ValueError(f"Source filename does not belong to CIK {cik}: {filename!r}")
    return filename


def _mismatch_details(expected: pd.DataFrame, actual: pd.DataFrame) -> str:
    if expected.columns.tolist() != actual.columns.tolist():
        return (
            f"columns differ (expected {len(expected.columns)}, "
            f"reconstructed {len(actual.columns)})"
        )
    if len(expected) != len(actual):
        return f"row counts differ (expected {len(expected)}, reconstructed {len(actual)})"
    differing_dtypes = [
        column
        for column in expected.columns
        if str(expected[column].dtype) != str(actual[column].dtype)
    ]
    if differing_dtypes:
        return f"dtypes differ for {differing_dtypes[:5]}"
    return "row values or row order differ"


def split_combined_file(
    combined_path: Path,
    cik: str,
    output_dir: Path,
    compare_dir: Path | None = None,
) -> tuple[int, int, list[str]]:
    combined = pd.read_parquet(combined_path)
    missing_columns = set(SOURCE_METADATA_COLUMNS).difference(combined.columns)
    if missing_columns:
        raise ValueError(
            f"Combined file is missing required source metadata "
            f"{sorted(missing_columns)}: {combined_path}"
        )
    if combined[SOURCE_FILENAME_COLUMN].isna().any():
        raise ValueError(f"Missing source filenames in {combined_path}")
    if combined[SOURCE_PERIOD_COLUMN].isna().any():
        raise ValueError(f"Missing source filing periods in {combined_path}")

    written_count = 0
    matched_count = 0
    mismatches = []
    for filename, rows in combined.groupby(SOURCE_FILENAME_COLUMN, sort=False):
        source_filename = _validate_source_filename(filename, cik, combined_path)
        expected_period = Path(source_filename).stem.split("_", maxsplit=1)[1]
        periods = rows[SOURCE_PERIOD_COLUMN].astype("string").unique().tolist()
        if periods != [expected_period]:
            raise ValueError(
                f"Source period metadata does not match {source_filename} "
                f"in {combined_path}: {periods}"
            )

        reconstructed = rows.drop(columns=SOURCE_METADATA_COLUMNS)
        destination = output_dir / cik / source_filename
        destination.parent.mkdir(parents=True, exist_ok=True)
        temporary_output = destination.with_name(f".{destination.name}.tmp")
        try:
            reconstructed.to_parquet(temporary_output, index=False)
            temporary_output.replace(destination)
        finally:
            temporary_output.unlink(missing_ok=True)
        written_count += 1

        if compare_dir is None:
            continue
        reference_path = compare_dir / cik / source_filename
        if not reference_path.is_file():
            mismatches.append(f"{cik}/{source_filename}: reference file not found")
            continue

        expected = pd.read_parquet(reference_path)
        actual = pd.read_parquet(destination)
        if expected.equals(actual):
            matched_count += 1
        else:
            mismatches.append(
                f"{cik}/{source_filename}: {_mismatch_details(expected, actual)}"
            )

    return written_count, matched_count, mismatches


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Split combined CIK Parquet files into their original filing-period files."
        )
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=DEFAULT_INPUT_DIR,
        help=f"Combined files (default: {DEFAULT_INPUT_DIR})",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Reconstructed files (default: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument(
        "--compare-dir",
        type=Path,
        default=DEFAULT_COMPARE_DIR,
        help=f"Original files to compare with (default: {DEFAULT_COMPARE_DIR})",
    )
    parser.add_argument(
        "--no-compare",
        action="store_true",
        help="Reconstruct files without comparing them to an original tree.",
    )
    parser.add_argument("--cik", help="Process only this CIK.")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List combined files without writing reconstructed files.",
    )
    args = parser.parse_args()

    input_dir = args.input_dir.resolve()
    output_dir = args.output_dir.resolve()
    protected_source_dir = DEFAULT_COMPARE_DIR.resolve()
    requested_compare_dir = args.compare_dir.resolve()
    compare_dir = None if args.no_compare else requested_compare_dir
    if paths_overlap(input_dir, output_dir):
        parser.error("--input-dir and --output-dir must be separate, non-overlapping trees")
    if paths_overlap(protected_source_dir, output_dir):
        parser.error(f"--output-dir must not overlap {protected_source_dir}")
    if compare_dir is not None:
        if not compare_dir.is_dir():
            parser.error(f"Comparison directory not found: {compare_dir}")
        if paths_overlap(compare_dir, output_dir):
            parser.error("--output-dir and --compare-dir must be separate, non-overlapping trees")
    if args.cik is not None:
        try:
            normalize_cik(args.cik)
        except ValueError as err:
            parser.error(str(err))

    combined_files = discover_combined_files(input_dir, args.cik)
    if args.dry_run:
        for cik, combined_path in combined_files[:25]:
            print(f"Would split CIK {cik}: {combined_path}")
        print(f"Dry run complete: {len(combined_files)} combined files found.")
        return

    total_written = 0
    total_matched = 0
    all_mismatches = []
    for cik, combined_path in combined_files:
        written, matched, mismatches = split_combined_file(
            combined_path,
            cik,
            output_dir,
            compare_dir,
        )
        total_written += written
        total_matched += matched
        all_mismatches.extend(mismatches)
        print(
            f"CIK {cik}: reconstructed {written} files, "
            f"{matched} matched originals, {len(mismatches)} mismatches."
        )

    print(
        f"Finished: {len(combined_files)} CIKs, {total_written} files reconstructed, "
        f"{total_matched} exact matches, {len(all_mismatches)} mismatches."
    )
    for mismatch in all_mismatches[:50]:
        print(f"Mismatch: {mismatch}")
    if len(all_mismatches) > 50:
        print(f"... and {len(all_mismatches) - 50} more mismatches.")
    if all_mismatches:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
