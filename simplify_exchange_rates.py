import argparse
import csv
from decimal import Decimal, InvalidOperation
from pathlib import Path


STOCKS_DIR = Path(__file__).resolve().parent
DEFAULT_INPUT_FILE = STOCKS_DIR / "exchange-rates.csv"
DEFAULT_OUTPUT_FILE = STOCKS_DIR / "exchange-rates-usd.csv"
OUTPUT_FIELDS = ("currency", "time_period", "usd_multiplier")
REQUIRED_INPUT_FIELDS = (
    "CURRENCY:Currency",
    "TIME_PERIOD:Time period or range",
    "OBS_VALUE:Observation Value",
)


def simplify_exchange_rates(
    input_file: Path,
    output_file: Path,
) -> tuple[int, int, int]:
    if input_file.resolve() == output_file.resolve():
        raise ValueError("Input and output files must be different.")
    if not input_file.is_file():
        raise FileNotFoundError(f"Exchange-rate input file not found: {input_file}")

    output_file.parent.mkdir(parents=True, exist_ok=True)
    temporary_file = output_file.with_name(f".{output_file.name}.tmp")
    seen: set[tuple[str, str, Decimal]] = set()
    rows_written = 0
    duplicates_removed = 0
    rows_skipped = 0

    try:
        with (
            input_file.open("r", encoding="utf-8-sig", newline="") as source,
            temporary_file.open("w", encoding="utf-8", newline="") as destination,
        ):
            reader = csv.DictReader(source)
            if reader.fieldnames is None:
                raise ValueError(f"Input file has no CSV header: {input_file}")
            missing_fields = set(REQUIRED_INPUT_FIELDS) - set(reader.fieldnames)
            if missing_fields:
                raise ValueError(
                    "Input CSV is missing required columns: "
                    + ", ".join(sorted(missing_fields))
                )

            writer = csv.DictWriter(destination, fieldnames=OUTPUT_FIELDS)
            writer.writeheader()

            for row in reader:
                if None in row:
                    raise ValueError(
                        f"Unexpected number of columns near CSV line {reader.line_num}."
                    )

                raw_currency = (row["CURRENCY:Currency"] or "").strip()
                time_period = (row["TIME_PERIOD:Time period or range"] or "").strip()
                raw_rate = (row["OBS_VALUE:Observation Value"] or "").strip()
                if not raw_currency or not time_period or not raw_rate:
                    rows_skipped += 1
                    continue

                currency = raw_currency.split(":", 1)[0].strip().upper()
                if len(currency) != 3 or not currency.isalpha() or not currency.isascii():
                    raise ValueError(
                        f"Invalid three-letter currency code {raw_currency!r} "
                        f"near CSV line {reader.line_num}."
                    )

                try:
                    rate = Decimal(raw_rate)
                except InvalidOperation as error:
                    raise ValueError(
                        f"Invalid exchange rate {raw_rate!r} "
                        f"near CSV line {reader.line_num}."
                    ) from error
                if not rate.is_finite():
                    rows_skipped += 1
                    continue

                key = (currency, time_period, rate)
                if key in seen:
                    duplicates_removed += 1
                    continue

                seen.add(key)
                writer.writerow(
                    {
                        "currency": currency,
                        "time_period": time_period,
                        "usd_multiplier": raw_rate,
                    }
                )
                rows_written += 1

        temporary_file.replace(output_file)
    finally:
        temporary_file.unlink(missing_ok=True)

    return rows_written, duplicates_removed, rows_skipped


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Create a compact exchange-rate CSV with currency codes, periods, "
            "and multipliers for converting to USD."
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
    args = parser.parse_args()

    rows_written, duplicates_removed, rows_skipped = simplify_exchange_rates(
        args.input_file,
        args.output_file,
    )
    print(
        f"Wrote {rows_written} unique exchange rates to {args.output_file}; "
        f"removed {duplicates_removed} duplicate rows and skipped "
        f"{rows_skipped} rows with missing fields or non-finite rates."
    )


if __name__ == "__main__":
    main()
