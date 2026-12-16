from pathlib import Path


STOCKS_DIR = Path(__file__).resolve().parent
INDEX_DIR = STOCKS_DIR / "cik-list"
OUTPUT_FILE = STOCKS_DIR / "ciks.txt"
HEADER = "CIK|Company Name|Form Type|Date Filed|Filename"
FINANCIAL_FORMS = {"10-K", "10-Q"}


def main() -> None:
    index_files = sorted(INDEX_DIR.glob("*-master.idx"))
    if not index_files:
        raise FileNotFoundError(f"No master index files found in {INDEX_DIR}")

    ciks = set()
    financial_filing_rows = 0

    for index_file in index_files:
        found_header = False
        with index_file.open(encoding="latin-1") as source:
            for line_number, line in enumerate(source, start=1):
                row = line.strip()
                if not found_header:
                    if row == HEADER:
                        found_header = True
                    continue
                if not row or row.startswith("-"):
                    continue

                fields = row.split("|", maxsplit=4)
                if len(fields) != 5:
                    raise ValueError(
                        f"Unexpected row in {index_file} at line {line_number}: {row!r}"
                    )

                raw_cik = fields[0].strip()
                if not raw_cik.isdigit() or int(raw_cik) == 0:
                    raise ValueError(
                        f"Invalid CIK in {index_file} at line {line_number}: {raw_cik!r}"
                    )
                if fields[2].strip() in FINANCIAL_FORMS:
                    ciks.add(str(int(raw_cik)))
                    financial_filing_rows += 1

        if not found_header:
            raise ValueError(f"Master index header not found in {index_file}")

    sorted_ciks = sorted(ciks, key=int)
    temporary_file = OUTPUT_FILE.with_suffix(".txt.tmp")
    with temporary_file.open("w", encoding="utf-8") as output:
        output.writelines(f"{cik}\n" for cik in sorted_ciks)
    temporary_file.replace(OUTPUT_FILE)

    print(
        f"Found {financial_filing_rows:,} 10-K/10-Q filings in {len(index_files)} "
        f"index files; wrote {len(sorted_ciks):,} unique CIKs to {OUTPUT_FILE}."
    )


if __name__ == "__main__":
    main()
