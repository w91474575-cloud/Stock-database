import argparse
import calendar
import csv
import re
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as arrow_csv
import pyarrow.parquet as pq


STOCKS_DIR = Path(__file__).resolve().parent
DEFAULT_INPUT_FILE = STOCKS_DIR / "exchange-rates.csv"
DEFAULT_OUTPUT_FILE = STOCKS_DIR / "exchange-rates-usd.csv"
DEFAULT_UNITS_FILE = STOCKS_DIR / "units.txt"
OUTPUT_FIELDS = ("currency", "date", "usd_multiplier")
REQUIRED_INPUT_FIELDS = (
    "FREQ:Frequency",
    "REF_AREA:Reference area",
    "CURRENCY:Currency",
    "COLLECTION:Collection",
    "TIME_PERIOD:Time period or range",
    "OBS_VALUE:Observation Value",
)
FREQUENCY_PRIORITY = {"A": 1, "Q": 2, "M": 3, "D": 4}
COLLECTION_PRIORITY = {"A": 1, "E": 2}
PREFERRED_REFERENCE_AREAS = {
    "AUD": "AU",
    "EUR": "XM",
    "USD": "US",
    "XAF": "CM",
    "XCD": "KN",
    "XOF": "SN",
}
CURRENCY_ALIASES = {"USN": "USD", "USS": "USD"}


def _code(value: str | None) -> str:
    return (value or "").split(":", 1)[0].strip().upper()


def _read_reference_areas(input_file: Path) -> dict[str, str]:
    reference_areas: dict[str, set[str]] = {}
    with input_file.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if reader.fieldnames is None:
            raise ValueError(f"Input file has no CSV header: {input_file}")
        missing_fields = set(REQUIRED_INPUT_FIELDS) - set(reader.fieldnames)
        if missing_fields:
            raise ValueError(
                "Input CSV is missing required columns: "
                + ", ".join(sorted(missing_fields))
            )

        for row in reader:
            if None in row:
                raise ValueError(
                    f"Unexpected number of columns near CSV line {reader.line_num}."
                )
            currency = _code(row["CURRENCY:Currency"])
            area = _code(row["REF_AREA:Reference area"])
            if not currency or not area:
                continue
            if len(currency) != 3 or not currency.isascii() or not currency.isalpha():
                raise ValueError(
                    f"Invalid three-letter currency code {currency!r} "
                    f"near CSV line {reader.line_num}."
                )
            reference_areas.setdefault(currency, set()).add(area)

    selected: dict[str, str] = {}
    for currency, areas in reference_areas.items():
        preferred_area = PREFERRED_REFERENCE_AREAS.get(currency)
        if preferred_area is not None:
            if preferred_area not in areas:
                raise ValueError(
                    f"Preferred reference area {preferred_area} is missing "
                    f"for {currency}; available areas: {', '.join(sorted(areas))}."
                )
            selected[currency] = preferred_area
        elif len(areas) == 1:
            selected[currency] = next(iter(areas))
        else:
            raise ValueError(
                f"Multiple reference areas found for {currency}: "
                f"{', '.join(sorted(areas))}. Add a canonical area to "
                "PREFERRED_REFERENCE_AREAS."
            )
    return selected


def _period_end_date(frequency: str, period: str, line_number: int) -> date:
    try:
        if frequency == "D":
            result = date.fromisoformat(period)
            if result.isoformat() != period:
                raise ValueError
            return result
        if frequency == "M":
            match = re.fullmatch(r"(\d{4})-(\d{2})", period)
            if match is None:
                raise ValueError
            year, month = map(int, match.groups())
            return date(year, month, calendar.monthrange(year, month)[1])
        if frequency == "Q":
            match = re.fullmatch(r"(\d{4})-Q([1-4])", period)
            if match is None:
                raise ValueError
            year, quarter = map(int, match.groups())
            month = quarter * 3
            return date(year, month, calendar.monthrange(year, month)[1])
        if frequency == "A":
            if re.fullmatch(r"\d{4}", period) is None:
                raise ValueError
            return date(int(period), 12, 31)
    except ValueError as error:
        raise ValueError(
            f"Invalid {frequency!r} time period {period!r} "
            f"near CSV line {line_number}."
        ) from error

    raise ValueError(
        f"Unsupported frequency {frequency!r} near CSV line {line_number}."
    )


def write_parquet(csv_file: Path, parquet_file: Path) -> int:
    if csv_file.resolve() == parquet_file.resolve():
        raise ValueError("CSV and Parquet output files must be different.")
    if not csv_file.is_file():
        raise FileNotFoundError(f"CSV output file not found: {csv_file}")

    parquet_file.parent.mkdir(parents=True, exist_ok=True)
    temporary_file = parquet_file.with_name(f".{parquet_file.name}.tmp")
    try:
        table = arrow_csv.read_csv(
            csv_file,
            convert_options=arrow_csv.ConvertOptions(
                column_types={
                    "currency": pa.string(),
                    "date": pa.date32(),
                    "usd_multiplier": pa.float64(),
                }
            ),
        )
        pq.write_table(table, temporary_file, compression="zstd")
        temporary_file.replace(parquet_file)
    finally:
        temporary_file.unlink(missing_ok=True)
    return table.num_rows


def simplify_exchange_rates(
    input_file: Path,
    output_file: Path,
) -> tuple[int, int, int, set[str]]:
    if input_file.resolve() == output_file.resolve():
        raise ValueError("Input and output files must be different.")
    if not input_file.is_file():
        raise FileNotFoundError(f"Exchange-rate input file not found: {input_file}")

    selected_areas = _read_reference_areas(input_file)
    rates: dict[tuple[str, date], tuple[tuple[int, int], Decimal]] = {}
    duplicates_removed = 0
    rows_skipped = 0

    with input_file.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if reader.fieldnames is None:
            raise ValueError(f"Input file has no CSV header: {input_file}")
        missing_fields = set(REQUIRED_INPUT_FIELDS) - set(reader.fieldnames)
        if missing_fields:
            raise ValueError(
                "Input CSV is missing required columns: "
                + ", ".join(sorted(missing_fields))
            )

        for row in reader:
            if None in row:
                raise ValueError(
                    f"Unexpected number of columns near CSV line {reader.line_num}."
                )

            currency = _code(row["CURRENCY:Currency"])
            reference_area = _code(row["REF_AREA:Reference area"])
            if not currency or not reference_area:
                rows_skipped += 1
                continue
            if selected_areas.get(currency) != reference_area:
                duplicates_removed += 1
                continue

            frequency = _code(row["FREQ:Frequency"])
            collection = _code(row["COLLECTION:Collection"])
            period = (row["TIME_PERIOD:Time period or range"] or "").strip()
            raw_rate = (row["OBS_VALUE:Observation Value"] or "").strip()
            if not period or not raw_rate:
                rows_skipped += 1
                continue
            if frequency not in FREQUENCY_PRIORITY:
                raise ValueError(
                    f"Unsupported frequency {frequency!r} "
                    f"near CSV line {reader.line_num}."
                )
            if collection not in COLLECTION_PRIORITY:
                raise ValueError(
                    f"Unsupported collection {collection!r} "
                    f"near CSV line {reader.line_num}."
                )

            try:
                source_rate = Decimal(raw_rate)
            except InvalidOperation as error:
                raise ValueError(
                    f"Invalid exchange rate {raw_rate!r} "
                    f"near CSV line {reader.line_num}."
                ) from error
            if not source_rate.is_finite():
                rows_skipped += 1
                continue
            if source_rate <= 0:
                raise ValueError(
                    f"Exchange rate must be positive, got {raw_rate!r} "
                    f"near CSV line {reader.line_num}."
                )

            rate_date = _period_end_date(frequency, period, reader.line_num)
            usd_multiplier = Decimal(1) / source_rate
            priority = (
                FREQUENCY_PRIORITY[frequency],
                COLLECTION_PRIORITY[collection],
            )
            key = (currency, rate_date)
            current = rates.get(key)
            if current is None:
                rates[key] = (priority, usd_multiplier)
            elif priority > current[0]:
                rates[key] = (priority, usd_multiplier)
                duplicates_removed += 1
            elif priority == current[0] and usd_multiplier != current[1]:
                raise ValueError(
                    f"Conflicting rates for {currency} on {rate_date.isoformat()} "
                    f"with the same frequency and collection near CSV line "
                    f"{reader.line_num}."
                )
            else:
                duplicates_removed += 1

    usd_rates = [
        (rate_date, multiplier)
        for (currency, rate_date), (_, multiplier) in rates.items()
        if currency == "USD"
    ]
    for alias in CURRENCY_ALIASES:
        for rate_date, multiplier in usd_rates:
            rates[(alias, rate_date)] = ((0, 0), multiplier)

    output_file.parent.mkdir(parents=True, exist_ok=True)
    temporary_file = output_file.with_name(f".{output_file.name}.tmp")
    try:
        with temporary_file.open("w", encoding="utf-8", newline="") as destination:
            writer = csv.DictWriter(destination, fieldnames=OUTPUT_FIELDS)
            writer.writeheader()
            for (currency, rate_date), (_, multiplier) in sorted(rates.items()):
                writer.writerow(
                    {
                        "currency": currency,
                        "date": rate_date.isoformat(),
                        "usd_multiplier": format(multiplier, "f"),
                    }
                )
        temporary_file.replace(output_file)
    finally:
        temporary_file.unlink(missing_ok=True)

    available_currencies = {currency for currency, _ in rates}
    return len(rates), duplicates_removed, rows_skipped, available_currencies


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Create sorted USD-conversion rates with one canonical rate per "
            "currency and date. Periods map to their end date."
        )
    )
    parser.add_argument(
        "--input-file",
        type=Path,
        default=DEFAULT_INPUT_FILE,
        help=f"Source CSV (default: {DEFAULT_INPUT_FILE})",
    )
    parser.add_argument(
        "--output-file",
        type=Path,
        default=DEFAULT_OUTPUT_FILE,
        help=f"Compact CSV to write (default: {DEFAULT_OUTPUT_FILE})",
    )
    parser.add_argument(
        "--parquet-file",
        type=Path,
        help="Parquet output file (default: the CSV output path with .parquet suffix)",
    )
    args = parser.parse_args()

    rows_written, duplicates_removed, rows_skipped, available_currencies = simplify_exchange_rates(
        args.input_file,
        args.output_file,
    )
    parquet_file = args.parquet_file or args.output_file.with_suffix(".parquet")
    parquet_rows_written = write_parquet(args.output_file, parquet_file)
    if parquet_rows_written != rows_written:
        raise ValueError(
            f"CSV has {rows_written} rows but Parquet has {parquet_rows_written}."
        )
    print(
        f"Wrote {rows_written} unique currency/date rates to {args.output_file}; "
        f"discarded {duplicates_removed} non-canonical or duplicate rows and "
        f"skipped {rows_skipped} rows with missing fields or non-finite rates."
    )
    print(f"Wrote {parquet_rows_written} rows to {parquet_file}.")
    if DEFAULT_UNITS_FILE.is_file():
        unit_currencies = {
            unit.strip().upper()
            for unit in DEFAULT_UNITS_FILE.read_text(encoding="utf-8").splitlines()
            if len(unit.strip()) == 3 and unit.strip().isalpha()
        }
        missing = sorted(unit_currencies - available_currencies)
        if missing:
            print(
                "No exchange-rate source was available for units.txt currencies: "
                + ", ".join(missing)
            )


if __name__ == "__main__":
    main()
