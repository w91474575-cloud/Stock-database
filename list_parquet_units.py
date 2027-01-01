import argparse
from pathlib import Path

import pyarrow.parquet as pq


STOCKS_DIR = Path(__file__).resolve().parent
DEFAULT_INPUT_DIR = STOCKS_DIR / "parquet-combined"
DEFAULT_OUTPUT_FILE = STOCKS_DIR / "units.txt"
BATCH_SIZE = 65_536


def collect_units(input_dir: Path) -> tuple[set[str], int, int]:
    if not input_dir.is_dir():
        raise FileNotFoundError(f"Parquet input directory not found: {input_dir}")

    parquet_files = sorted(input_dir.rglob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No Parquet files found in {input_dir}")

    units: set[str] = set()
    files_with_unit = 0
    files_without_unit = 0
    for parquet_path in parquet_files:
        parquet_file = pq.ParquetFile(parquet_path)
        if "unit" not in parquet_file.schema_arrow.names:
            files_without_unit += 1
            continue

        files_with_unit += 1
        for batch in parquet_file.iter_batches(
            columns=["unit"],
            batch_size=BATCH_SIZE,
        ):
            for value in batch.column(0).to_pylist():
                if value is not None:
                    unit = str(value).strip()
                    if unit:
                        units.add(unit)

    return units, files_with_unit, files_without_unit


def write_units(units: set[str], output_file: Path) -> None:
    output_file.parent.mkdir(parents=True, exist_ok=True)
    temporary_file = output_file.with_name(f".{output_file.name}.tmp")
    try:
        with temporary_file.open("w", encoding="utf-8", newline="\n") as file:
            for unit in sorted(units, key=lambda value: (value.casefold(), value)):
                file.write(f"{unit}\n")
        temporary_file.replace(output_file)
    finally:
        temporary_file.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="List unique units found in Parquet files."
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=DEFAULT_INPUT_DIR,
        help=f"Directory to scan recursively (default: {DEFAULT_INPUT_DIR})",
    )
    parser.add_argument(
        "--output-file",
        type=Path,
        default=DEFAULT_OUTPUT_FILE,
        help=f"File to write the sorted units to (default: {DEFAULT_OUTPUT_FILE})",
    )
    args = parser.parse_args()

    units, files_with_unit, files_without_unit = collect_units(args.input_dir)
    write_units(units, args.output_file)
    print(
        f"Wrote {len(units)} unique units to {args.output_file} "
        f"from {files_with_unit} Parquet files "
        f"({files_without_unit} files had no unit column)."
    )


if __name__ == "__main__":
    main()
