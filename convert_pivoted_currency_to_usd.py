import argparse
import logging
import math
import re
from bisect import bisect_left
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


STOCKS_DIR = Path(__file__).resolve().parent
DEFAULT_INPUT_DIR = STOCKS_DIR / "parquet-financial-inputs-pivoted"
DEFAULT_OUTPUT_DIR = STOCKS_DIR / "parquet-financial-inputs-usd"
DEFAULT_RATES_FILE = STOCKS_DIR / "macroeconomics" / "exchange-rates-usd.parquet"
DEFAULT_UNITS_FILE = STOCKS_DIR / "units.txt"
DEFAULT_LOG_FILE = STOCKS_DIR / "currency_conversion_errors.log"
CURRENCY_UNIT_PATTERN = re.compile(r"^([a-z]{3})(PerShare)?$", re.IGNORECASE)

RateSeries = dict[str, tuple[list[date], list[float]]]


def _paths_overlap(first: Path, second: Path) -> bool:
    return first == second or first in second.parents or second in first.parents


def _read_exchange_rates(rates_file: Path) -> RateSeries:
    if not rates_file.is_file():
        raise FileNotFoundError(f"Exchange-rate Parquet file not found: {rates_file}")

    parquet_file = pq.ParquetFile(rates_file)
    missing_columns = {"currency", "date", "usd_multiplier"} - set(
        parquet_file.schema_arrow.names
    )
    if missing_columns:
        raise ValueError(
            f"{rates_file} is missing required columns: "
            + ", ".join(sorted(missing_columns))
        )
    table = parquet_file.read(columns=["currency", "date", "usd_multiplier"])
    expected_types = {
        "currency": pa.string(),
        "date": pa.date32(),
        "usd_multiplier": pa.float64(),
    }
    for column, expected_type in expected_types.items():
        if table.schema.field(column).type != expected_type:
            raise ValueError(
                f"Expected {column!r} to have type {expected_type}, found "
                f"{table.schema.field(column).type} in {rates_file}."
            )

    unsorted_rates: dict[str, list[tuple[date, float]]] = {}
    seen: set[tuple[str, date]] = set()
    for row in table.to_pylist():
        currency = row["currency"]
        rate_date = row["date"]
        multiplier = row["usd_multiplier"]
        if not currency or rate_date is None or multiplier is None:
            raise ValueError(f"Null exchange-rate value found in {rates_file}.")
        currency = currency.upper()
        if not math.isfinite(multiplier) or multiplier <= 0:
            raise ValueError(
                f"Invalid USD multiplier {multiplier!r} for {currency} "
                f"on {rate_date} in {rates_file}."
            )
        key = (currency, rate_date)
        if key in seen:
            raise ValueError(
                f"Duplicate exchange rate for {currency} on {rate_date} "
                f"in {rates_file}."
            )
        seen.add(key)
        unsorted_rates.setdefault(currency, []).append((rate_date, multiplier))

    rates: RateSeries = {}
    for currency, observations in unsorted_rates.items():
        observations.sort(key=lambda observation: observation[0])
        rates[currency] = (
            [observation[0] for observation in observations],
            [observation[1] for observation in observations],
        )
    return rates


def _read_currency_units(units_file: Path) -> set[str]:
    if not units_file.is_file():
        raise FileNotFoundError(f"Units file not found: {units_file}")

    currencies = set()
    for line in units_file.read_text(encoding="utf-8-sig").splitlines():
        match = CURRENCY_UNIT_PATTERN.fullmatch(line.strip())
        if match is not None:
            currencies.add(match.group(1).upper())
    return currencies


def _rate_before_filing(
    currency: str,
    filing_date_value: str | None,
    rates: RateSeries,
    context: str,
) -> float:
    if not filing_date_value:
        raise ValueError(f"Missing filing_date for currency fact in {context}.")
    try:
        filing_date = date.fromisoformat(filing_date_value)
    except ValueError as error:
        raise ValueError(
            f"Invalid filing_date {filing_date_value!r} for currency fact in {context}."
        ) from error

    currency_rates = rates.get(currency)
    if currency_rates is None:
        raise ValueError(
            f"No exchange rates exist for {currency} used in {context}."
        )

    rate_dates, multipliers = currency_rates
    rate_index = bisect_left(rate_dates, filing_date) - 1
    if rate_index < 0:
        raise ValueError(
            f"No {currency} exchange rate dated before {filing_date} "
            f"for currency fact in {context}."
        )
    return multipliers[rate_index]


def _validate_fact_schema(schema: pa.Schema, source: Path) -> None:
    if "input" not in schema.names:
        raise ValueError(f"{source} is missing the required 'input' column.")

    for field in schema:
        if field.name == "input":
            continue
        if not (pa.types.is_list(field.type) or pa.types.is_large_list(field.type)):
            raise ValueError(
                f"Expected period column {field.name!r} in {source} to be a list."
            )
        fact_type = field.type.value_type
        if not pa.types.is_struct(fact_type):
            raise ValueError(
                f"Expected period column {field.name!r} in {source} to contain "
                "fact structs."
            )
        missing_fields = {"unit", "value", "filing_date"} - set(fact_type.names)
        if missing_fields:
            raise ValueError(
                f"Period column {field.name!r} in {source} is missing fact fields: "
                + ", ".join(sorted(missing_fields))
            )


def convert_file(
    source: Path,
    destination: Path,
    rates: RateSeries,
    currency_units: set[str],
    logger: logging.Logger,
) -> tuple[int, int, int]:
    parquet_file = pq.ParquetFile(source)
    schema = parquet_file.schema_arrow
    _validate_fact_schema(schema, source)

    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_output = destination.with_name(f".{destination.name}.tmp")
    converted_facts = 0
    currency_facts = 0
    skipped_facts = 0
    try:
        with pq.ParquetWriter(
            temporary_output,
            schema,
            compression="zstd",
        ) as writer:
            for row_group in range(parquet_file.num_row_groups):
                table = parquet_file.read_row_group(row_group)
                rows = table.to_pylist()
                for row_index, row in enumerate(rows):
                    for column in schema.names:
                        if column == "input":
                            continue
                        facts = row[column]
                        if facts is None:
                            continue
                        for fact_index, fact in enumerate(facts):
                            unit = fact.get("unit")
                            if not isinstance(unit, str):
                                continue
                            unit_match = CURRENCY_UNIT_PATTERN.fullmatch(unit)
                            if unit_match is None:
                                continue

                            currency = unit_match.group(1).upper()
                            if currency not in currency_units:
                                continue

                            suffix = "PerShare" if unit_match.group(2) else ""
                            context = (
                                f"{source}, input={row['input']!r}, "
                                f"period={column!r}, row={row_index}, "
                                f"fact={fact_index}"
                            )
                            value = fact.get("value")
                            converted_value = None
                            if value is not None:
                                try:
                                    multiplier = _rate_before_filing(
                                        currency,
                                        fact.get("filing_date"),
                                        rates,
                                        context,
                                    )
                                    if isinstance(value, bool) or not isinstance(
                                        value, (int, float)
                                    ):
                                        raise ValueError(
                                            f"Expected numeric value, found "
                                            f"{type(value).__name__}."
                                        )
                                    converted_value = float(value) * multiplier
                                    if not math.isfinite(converted_value):
                                        raise ValueError(
                                            "Conversion produced a non-finite value."
                                        )
                                except (TypeError, ValueError, OverflowError) as error:
                                    logger.error(
                                        "Skipping currency fact (%s): %s",
                                        context,
                                        error,
                                    )
                                    skipped_facts += 1
                                    continue

                                fact["value"] = converted_value
                                converted_facts += 1
                            fact["unit"] = f"usd{suffix}"
                            currency_facts += 1

                converted_table = pa.Table.from_pylist(rows, schema=schema)
                writer.write_table(converted_table)
        temporary_output.replace(destination)
    finally:
        temporary_output.unlink(missing_ok=True)
    return converted_facts, currency_facts, skipped_facts


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Convert currency-denominated facts in pivoted Parquet files to USD "
            "using the latest exchange rate strictly before each filing date."
        )
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=DEFAULT_INPUT_DIR,
        help=f"Pivoted Parquet directory (default: {DEFAULT_INPUT_DIR})",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Converted Parquet directory (default: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument(
        "--rates-file",
        type=Path,
        default=DEFAULT_RATES_FILE,
        help=f"Exchange-rate Parquet file (default: {DEFAULT_RATES_FILE})",
    )
    parser.add_argument(
        "--units-file",
        type=Path,
        default=DEFAULT_UNITS_FILE,
        help=f"Currency units list (default: {DEFAULT_UNITS_FILE})",
    )
    parser.add_argument(
        "--log-file",
        type=Path,
        default=DEFAULT_LOG_FILE,
        help=f"Error log (default: {DEFAULT_LOG_FILE})",
    )
    parser.add_argument("--cik", help="Convert only this CIK file.")
    args = parser.parse_args()

    input_dir = args.input_dir.resolve()
    output_dir = args.output_dir.resolve()
    if not input_dir.is_dir():
        parser.error(f"Input directory not found: {input_dir}")
    if _paths_overlap(input_dir, output_dir):
        parser.error("--input-dir and --output-dir must be separate, non-overlapping trees")
    if args.cik is not None and (
        not args.cik.isdigit() or int(args.cik) == 0 or len(args.cik) > 10
    ):
        parser.error("--cik must be a positive numeric CIK with at most 10 digits")
    cik = str(int(args.cik)) if args.cik is not None else None

    sources = sorted(input_dir.rglob("*.parquet"))
    if cik is not None:
        sources = [
            source
            for source in sources
            if source.stem.isdigit() and str(int(source.stem)) == cik
        ]
    if not sources:
        parser.error("No matching Parquet files found.")

    log_file = args.log_file.resolve()
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("currency_conversion")
    logger.setLevel(logging.ERROR)
    logger.handlers.clear()
    handler = logging.FileHandler(log_file, encoding="utf-8")
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    )
    logger.addHandler(handler)

    try:
        rates = _read_exchange_rates(args.rates_file.resolve())
        currency_units = _read_currency_units(args.units_file.resolve())
    except Exception:
        logger.exception("Unable to initialize currency conversion.")
        handler.close()
        logger.removeHandler(handler)
        parser.exit(1, f"Unable to initialize conversion; see {log_file}\n")

    missing_rate_currencies = sorted(currency_units - rates.keys())
    if missing_rate_currencies:
        print(
            "Currency units without exchange-rate data will fail if encountered: "
            + ", ".join(missing_rate_currencies)
        )

    output_dir.mkdir(parents=True, exist_ok=True)
    total_converted = 0
    total_currency_facts = 0
    total_skipped_facts = 0
    failed_files = 0
    for index, source in enumerate(sources, start=1):
        relative_path = source.relative_to(input_dir)
        destination = output_dir / relative_path
        try:
            converted, currency_facts, skipped_facts = convert_file(
                source,
                destination,
                rates,
                currency_units,
                logger,
            )
        except Exception:
            logger.exception(
                "Failed to convert file %s; continuing with the next file.",
                source,
            )
            failed_files += 1
            print(f"[{index}/{len(sources)}] {relative_path}: failed; see {log_file}")
            continue

        total_converted += converted
        total_currency_facts += currency_facts
        total_skipped_facts += skipped_facts
        print(
            f"[{index}/{len(sources)}] {relative_path}: "
            f"converted {converted} values across {currency_facts} "
            f"currency facts; skipped {skipped_facts} conversion(s)"
        )

    print(
        f"Finished: {len(sources)} Parquet file(s); converted "
        f"{total_converted} values across {total_currency_facts} currency facts. "
        f"skipped {total_skipped_facts} fact conversion(s); "
        f"{failed_files} file(s) failed. Output: {output_dir}. "
        f"Errors: {log_file}"
    )
    handler.close()
    logger.removeHandler(handler)


if __name__ == "__main__":
    main()
