import argparse
import csv
import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


STOCKS_DIR = Path(__file__).resolve().parent
DEFAULT_INPUT_DIR = STOCKS_DIR / "parquet-combined"
DEFAULT_OUTPUT_DIR = STOCKS_DIR / "parquet-financial-inputs"
BATCH_SIZE = 65_536
TEXT_COLUMNS = (
    "concept",
    "standard_concept",
    "label",
)
REQUIRED_COLUMNS = {"concept", "label", "unit"}


def normalize_text(value: object, *, concept: bool = False) -> str:
    if value is None:
        return ""
    text = str(value)
    if concept and "_" in text:
        text = text.split("_", maxsplit=1)[1]
    text = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", text)
    text = re.sub(r"[^A-Za-z0-9]+", " ", text)
    return " ".join(text.casefold().split())


@dataclass(frozen=True)
class InputSpec:
    name: str
    aliases: tuple[str, ...]


INPUT_SPECS = (
    InputSpec("Revenue / sales", ("revenue", "sales revenue", "sales")),
    InputSpec("Cost of revenue / COGS", ("cost of revenue", "cost of goods sold", "cost of sales")),
    InputSpec("Gross profit", ("gross profit",)),
    InputSpec("Operating expenses", ("operating expenses", "operating costs")),
    InputSpec("Research and development expense", ("research and development", "r&d expense")),
    InputSpec("Selling and marketing expense", ("selling and marketing", "sales and marketing")),
    InputSpec("General and administrative expense", ("general and administrative",)),
    InputSpec("SG&A expense", ("selling general and administrative", "sg&a")),
    InputSpec("Operating income / EBIT", ("operating income", "operating loss", "income from operations")),
    InputSpec("Depreciation and amortization", ("depreciation and amortization", "depreciation depletion and amortization")),
    InputSpec("Interest income", ("interest income",)),
    InputSpec("Interest expense", ("interest expense", "interest and debt expense")),
    InputSpec("Other non-operating income / expense", ("nonoperating income", "non operating income", "other nonoperating")),
    InputSpec("Income before taxes / EBT", ("income before income taxes", "income before taxes", "pretax income", "earnings before tax")),
    InputSpec("Income tax expense / benefit", ("income tax expense", "income tax benefit", "income taxes")),
    InputSpec("Net income / loss", ("net income", "net loss", "profit loss")),
    InputSpec("Net income attributable to parent / common", ("net income attributable to parent", "net income attributable to common", "net income available to common")),
    InputSpec("Basic earnings per share", ("earnings per share basic", "basic earnings per share", "income per share basic")),
    InputSpec("Diluted earnings per share", ("earnings per share diluted", "diluted earnings per share", "income per share diluted")),
    InputSpec("Weighted-average basic shares", ("weighted average shares outstanding basic", "weighted average number of shares outstanding basic")),
    InputSpec("Weighted-average diluted shares", ("weighted average shares outstanding diluted", "weighted average number of shares outstanding diluted")),
    InputSpec("Total assets", ("total assets", "assets")),
    InputSpec("Current assets", ("current assets",)),
    InputSpec("Current liabilities", ("current liabilities",)),
    InputSpec("Total liabilities", ("total liabilities", "liabilities")),
    InputSpec("Cash and cash equivalents", ("cash and cash equivalents", "cash equivalents", "cash")),
    InputSpec("Short-term investments", ("short term investments", "marketable securities", "short term securities")),
    InputSpec("Accounts receivable", ("accounts receivable", "trade receivables", "receivables net")),
    InputSpec("Inventory", ("inventory", "inventories")),
    InputSpec("Accounts payable", ("accounts payable", "trade payables")),
    InputSpec("Gross property, plant, and equipment", ("property plant and equipment gross", "gross property plant and equipment")),
    InputSpec("Net property, plant, and equipment", ("property plant and equipment net", "property plant and equipment", "fixed assets net")),
    InputSpec("Accumulated depreciation", ("accumulated depreciation",)),
    InputSpec("Goodwill", ("goodwill",)),
    InputSpec("Intangible assets", ("intangible assets", "intangible asset")),
    InputSpec("Deferred revenue / contract liabilities", ("deferred revenue", "contract liabilities", "unearned revenue")),
    InputSpec("Short-term / current debt", ("short term debt", "current debt", "current maturities of long term debt", "short term borrowings")),
    InputSpec("Long-term debt", ("long term debt", "long term borrowings", "long term notes payable")),
    InputSpec("Lease liabilities", ("lease liabilities", "operating lease liability", "finance lease liability")),
    InputSpec("Preferred equity / stock", ("preferred stock", "preferred shares", "preferred equity")),
    InputSpec("Noncontrolling / minority interest", ("noncontrolling interest", "non controlling interest", "minority interest")),
    InputSpec("Total stockholders' equity", ("stockholders equity", "shareholders equity", "total equity")),
    InputSpec("Common stockholders' equity", ("common stockholders equity", "common shareholders equity", "common equity")),
    InputSpec("Retained earnings", ("retained earnings", "accumulated deficit")),
    InputSpec("Common shares outstanding", ("common shares outstanding", "shares outstanding")),
    InputSpec("Treasury stock", ("treasury stock",)),
    InputSpec("Share issuance / repurchases", ("share repurchases", "stock repurchases", "proceeds from stock issuance", "proceeds from issuance of common stock", "issuance of common stock")),
    InputSpec("Dividends paid", ("dividends paid", "payments of dividends", "common stock dividends")),
    InputSpec("Other comprehensive income / AOCI", ("other comprehensive income", "accumulated other comprehensive income")),
    InputSpec("Operating cash flow", ("net cash provided by operating activities", "net cash used in operating activities", "cash flows from operating activities")),
    InputSpec("Capital expenditures", ("capital expenditures", "payments to acquire property plant and equipment", "payments for property plant and equipment", "purchase of property plant and equipment")),
    InputSpec("Stock-based compensation", ("share based compensation", "stock based compensation", "share-based compensation")),
    InputSpec("Acquisitions / business-combination cash", ("payments to acquire businesses", "acquisitions net of cash acquired", "business acquisitions")),
    InputSpec("Debt proceeds", ("proceeds from issuance of debt", "proceeds from borrowings", "proceeds from long term debt")),
    InputSpec("Debt repayments", ("repayments of debt", "repayments of borrowings", "repayments of long term debt")),
    InputSpec("Changes in operating assets and liabilities", ("changes in operating assets and liabilities", "increase decrease in operating assets", "changes in working capital")),
    InputSpec("Pension obligations / plan assets", ("projected benefit obligation", "pension plan assets", "defined benefit obligation")),
    InputSpec("Tax payable", ("income taxes payable", "taxes payable")),
    InputSpec("Restricted cash", ("restricted cash",)),
    InputSpec("Revenue / contract backlog", ("remaining performance obligations", "contract backlog", "backlog", "bookings")),
    InputSpec("Employee count", ("number of employees", "employees")),
    InputSpec("Bank lending / deposits", ("loans and leases receivable", "deposits", "earning assets")),
    InputSpec("Credit-loss provisions / charge-offs", ("provision for credit losses", "charge offs", "recoveries on loans")),
    InputSpec("Insurance premiums / claims", ("earned premiums", "insurance claims", "losses incurred", "underwriting expenses")),
    InputSpec("REIT property NOI / maintenance capex", ("net operating income", "recurring maintenance capital expenditures", "straight line rent")),
    InputSpec("Energy reserves / production", ("proved reserves", "oil production", "gas production")),
)

ALIAS_INPUTS: dict[str, set[str]] = defaultdict(set)
for spec in INPUT_SPECS:
    for alias in spec.aliases:
        ALIAS_INPUTS[normalize_text(alias)].add(spec.name)

ALIASES_BY_FIRST: dict[str, list[str]] = defaultdict(list)
for alias in sorted(ALIAS_INPUTS, key=lambda value: (-len(value), value)):
    ALIASES_BY_FIRST[alias[0]].append(alias)

COMBINED_ALIAS_PATTERN = re.compile(
    r"(?<!\w)(?:"
    + "|".join(re.escape(alias) for alias in sorted(ALIAS_INPUTS, key=len, reverse=True))
    + r")(?!\w)"
)


def matches_for_row(row: dict[str, object]) -> list[str]:
    fields = [
        normalize_text(row.get(column), concept=column in {"concept", "standard_concept"})
        for column in TEXT_COLUMNS
    ]
    matched: set[str] = set()
    for field in fields:
        start_at = 0
        while match := COMBINED_ALIAS_PATTERN.search(field, start_at):
            start = match.start()
            for alias in ALIASES_BY_FIRST[field[start]]:
                end = start + len(alias)
                if not field.startswith(alias, start):
                    continue
                if end < len(field) and (field[end].isalnum() or field[end] == "_"):
                    continue
                matched.update(ALIAS_INPUTS[alias])
            start_at = start + 1
    return sorted(matched)


def normalize_cik(value: str) -> str:
    cik = str(value).strip()
    if not cik.isdigit() or len(cik) > 10 or int(cik) == 0:
        raise ValueError(f"Invalid CIK: {value!r}")
    return str(int(cik))


def cik_from_path(path: Path) -> str:
    return normalize_cik(path.stem)


def _paths_overlap(first: Path, second: Path) -> bool:
    return first == second or first in second.parents or second in first.parents


def _input_matches(
    batch: pa.RecordBatch,
) -> tuple[list[list[str]], dict[str, list[object]]]:
    needed_columns = {*TEXT_COLUMNS, "unit", "statement"}
    columns = {
        name: batch.column(batch.schema.get_field_index(name)).to_pylist()
        for name in needed_columns
        if name in batch.schema.names
    }
    matches: list[list[str]] = []
    for row_index in range(batch.num_rows):
        row = {name: values[row_index] for name, values in columns.items()}
        matches.append(matches_for_row(row))
    return matches, columns


def extract_file(
    source: Path,
    output_dir: Path,
    summary_counts: Counter[str],
    summary_ciks: dict[str, set[str]],
    summary_concepts: dict[str, set[str]],
    summary_units: dict[str, set[str]],
    unmatched: Counter[tuple[str, str, str, str]],
    batch_size: int = BATCH_SIZE,
) -> tuple[int, int]:
    cik = cik_from_path(source)
    parquet_file = pq.ParquetFile(source)
    missing_columns = REQUIRED_COLUMNS - set(parquet_file.schema_arrow.names)
    if missing_columns:
        raise ValueError(f"{source} is missing required columns: {sorted(missing_columns)}")

    destination = output_dir / f"{int(cik) % 256:02x}" / f"{cik.zfill(10)}.parquet"
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary_output = destination.with_name(f".{destination.name}.tmp")
    writer: pq.ParquetWriter | None = None
    matched_rows = 0
    unmatched_rows = 0

    try:
        for batch in parquet_file.iter_batches(batch_size=batch_size):
            row_matches, columns = _input_matches(batch)
            selected_indices = [index for index, names in enumerate(row_matches) if names]
            matched_rows += len(selected_indices)
            unmatched_rows += batch.num_rows - len(selected_indices)

            for index, names in enumerate(row_matches):
                row = {
                    name: columns[name][index]
                    for name in TEXT_COLUMNS
                    if name in columns
                }
                if not names:
                    concept = str(row.get("concept") or "")
                    label = str(row.get("label") or "")
                    statement_values = columns.get("statement")
                    statement = (
                        str(statement_values[index] or "")
                        if statement_values is not None
                        else ""
                    )
                    unit = str(columns["unit"][index] or "")
                    unmatched[(concept, label, statement, unit)] += 1
                    continue
                concept = str(row.get("concept") or "")
                unit = str(columns["unit"][index] or "")
                for name in names:
                    summary_counts[name] += 1
                    summary_ciks[name].add(cik)
                    if concept:
                        summary_concepts[name].add(concept)
                    if unit:
                        summary_units[name].add(unit)

            if writer is None:
                output_schema = parquet_file.schema_arrow.append(
                    pa.field("matched_inputs", pa.list_(pa.string()))
                ).append(pa.field("match_count", pa.int16()))
                writer = pq.ParquetWriter(
                    temporary_output,
                    output_schema,
                    compression="zstd",
                )
            if selected_indices:
                selected = batch.take(pa.array(selected_indices, type=pa.int64()))
                table = pa.Table.from_batches([selected])
                table = table.append_column(
                    "matched_inputs",
                    pa.array(
                        [row_matches[index] for index in selected_indices],
                        type=pa.list_(pa.string()),
                    ),
                )
                table = table.append_column(
                    "match_count",
                    pa.array(
                        [len(row_matches[index]) for index in selected_indices],
                        type=pa.int16(),
                    ),
                )
                writer.write_table(table)

        if writer is not None:
            writer.close()
            writer = None
            temporary_output.replace(destination)
        else:
            temporary_output.unlink(missing_ok=True)
    finally:
        if writer is not None:
            writer.close()
        temporary_output.unlink(missing_ok=True)

    return matched_rows, unmatched_rows


def write_reports(
    output_dir: Path,
    summary_counts: Counter[str],
    summary_ciks: dict[str, set[str]],
    summary_concepts: dict[str, set[str]],
    summary_units: dict[str, set[str]],
    unmatched: Counter[tuple[str, str, str, str]],
) -> None:
    summary_path = output_dir / "input_summary.csv"
    temporary_summary = summary_path.with_name(f".{summary_path.name}.tmp")
    with temporary_summary.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(("input_name", "matched_fact_rows", "unique_ciks", "unique_concepts", "units"))
        for spec in INPUT_SPECS:
            writer.writerow(
                (
                    spec.name,
                    summary_counts[spec.name],
                    len(summary_ciks[spec.name]),
                    len(summary_concepts[spec.name]),
                    "|".join(sorted(summary_units[spec.name])),
                )
            )
    temporary_summary.replace(summary_path)

    unmatched_path = output_dir / "unmatched_concepts.csv"
    temporary_unmatched = unmatched_path.with_name(f".{unmatched_path.name}.tmp")
    with temporary_unmatched.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(("concept", "label", "statement", "unit", "fact_rows"))
        for (concept, label, statement, unit), count in sorted(unmatched.items()):
            writer.writerow((concept, label, statement, unit, count))
    temporary_unmatched.replace(unmatched_path)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Extract statement facts in parquet-combined that match raw inputs "
            "listed in required_financial_inputs.txt."
        )
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=DEFAULT_INPUT_DIR,
        help=f"Combined input directory (default: {DEFAULT_INPUT_DIR})",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Output directory (default: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument("--cik", help="Extract only this CIK.")
    args = parser.parse_args()

    input_dir = args.input_dir.resolve()
    output_dir = args.output_dir.resolve()
    if not input_dir.is_dir():
        parser.error(f"Input directory not found: {input_dir}")
    if _paths_overlap(input_dir, output_dir):
        parser.error("--input-dir and --output-dir must be separate, non-overlapping trees")
    try:
        normalized_filter = normalize_cik(args.cik) if args.cik is not None else None
    except ValueError as err:
        parser.error(str(err))

    sources = sorted(input_dir.rglob("*.parquet"))
    if normalized_filter is not None:
        sources = [path for path in sources if path.stem.lstrip("0") == normalized_filter]
    if not sources:
        parser.error("No matching Parquet files found")

    output_dir.mkdir(parents=True, exist_ok=True)
    counts: Counter[str] = Counter()
    ciks: dict[str, set[str]] = defaultdict(set)
    concepts: dict[str, set[str]] = defaultdict(set)
    units: dict[str, set[str]] = defaultdict(set)
    unmatched: Counter[tuple[str, str, str, str]] = Counter()
    total_matched = 0
    total_unmatched = 0

    for index, source in enumerate(sources, start=1):
        matched, not_matched = extract_file(
            source,
            output_dir,
            counts,
            ciks,
            concepts,
            units,
            unmatched,
        )
        total_matched += matched
        total_unmatched += not_matched
        print(
            f"[{index}/{len(sources)}] {source.name}: "
            f"{matched} matched, {not_matched} unmatched"
        )

    write_reports(output_dir, counts, ciks, concepts, units, unmatched)
    print(
        f"Finished: {len(sources)} CIK file(s), {total_matched} matched fact rows, "
        f"{total_unmatched} unmatched fact rows. Output: {output_dir}"
    )


if __name__ == "__main__":
    main()
