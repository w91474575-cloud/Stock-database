import argparse
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


STOCKS_DIR = Path(__file__).resolve().parent
DEFAULT_INPUT_DIR = STOCKS_DIR / "parquet-combined"
DEFAULT_OUTPUT_FILE = STOCKS_DIR / "units.txt"
BATCH_SIZE = 65_536


def collect_file_units(parquet_path: Path) -> tuple[set[str], bool]:
    parquet_file = pq.ParquetFile(parquet_path)
    schema = parquet_file.schema_arrow

    if "unit" in schema.names:
        units: set[str] = set()
        for batch in parquet_file.iter_batches(
            columns=["unit"],
            batch_size=BATCH_SIZE,
        ):
            for value in batch.column(0).to_pylist():
                if value is not None:
                    unit = str(value).strip()
                    if unit:
                        units.add(unit)
        return units, True

    fact_columns = [
        field.name
        for field in schema
        if field.name != "input"
        and (pa.types.is_list(field.type) or pa.types.is_large_list(field.type))
        and pa.types.is_struct(field.type.value_type)
        and "unit" in field.type.value_type.names
    ]
    if not fact_columns:
        return set(), False

    units = set()
    for batch in parquet_file.iter_batches(
        columns=fact_columns,
        batch_size=256,
    ):
        for column_index in range(batch.num_columns):
            for row in batch.column(column_index).to_pylist():
                if row is None:
                    continue
                for fact in row:
                    value = fact.get("unit")
                    if value is not None:
                        unit = str(value).strip()
                        if unit:
                            units.add(unit)
    return units, True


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
        file_units, has_unit = collect_file_units(parquet_path)
        if has_unit:
            files_with_unit += 1
            units.update(file_units)
        else:
            files_without_unit += 1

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
        nargs="+",
        default=[DEFAULT_INPUT_DIR],
        help=(
            "One or more directories to scan recursively "
            "(default: %(default)s). Pivoted input directories are supported."
        ),
    )
    parser.add_argument(
        "--output-file",
        type=Path,
        default=DEFAULT_OUTPUT_FILE,
        help=f"File to write the sorted units to (default: {DEFAULT_OUTPUT_FILE})",
    )
    args = parser.parse_args()

    units: set[str] = set()
    files_with_unit = 0
    files_without_unit = 0
    for input_dir in args.input_dir:
        directory_units, directory_files_with_unit, directory_files_without_unit = (
            collect_units(input_dir)
        )
        units.update(directory_units)
        files_with_unit += directory_files_with_unit
        files_without_unit += directory_files_without_unit

    write_units(units, args.output_file)
    print(
        f"Wrote {len(units)} unique units to {args.output_file} "
        f"from {files_with_unit} Parquet files "
        f"({files_without_unit} files had no unit column)."
    )


if __name__ == "__main__":
    main()
