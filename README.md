# SEC Financial Statements Database

This project builds an open-source database of company financial-statement data
from SEC EDGAR filings. Data is organized by SEC Central Index Key (CIK), so
multiple ticker symbols for the same filing company share one company folder.

The CIK universe is generated from SEC quarterly master index files covering
2009 through 2026. It includes unique CIKs with at least one `10-K` or `10-Q`
filing in those indexes; it is not a list of only currently active companies or
only common-stock issuers. The extractor downloads non-amended `10-K` and
`10-Q` filings filed since January 1, 2009.

## Database layout

```text
Stocks/
├── files/
│   └── <unpadded CIK>/
│       ├── <10-digit CIK>_FY_<year>.parquet
│       └── <10-digit CIK>_q<quarter>_<year>.parquet
├── ciks.txt
└── completed_cik.txt
```

- `files/` contains the Parquet financial data. Folder names use unpadded CIKs;
  filenames and newly extracted Parquet `cik` values use 10-digit, zero-padded
  CIKs. Migrated legacy Parquet files retain their original contents and may
  have unpadded CIK values or a historical `ticker` column.
- `ciks.txt` contains one unique, unpadded CIK per line. It is generated from
  the SEC index files.
- `completed_cik.txt` is a checkpoint. Each line contains a CIK and the number
  of Parquet files currently recorded for it, separated by a comma. The
  extractor uses it to skip CIKs whose files are already complete.

Financial values are stored in reported units. Parquet rows include statement,
filing, period, concept, and value fields; available metadata can vary by filing.
`reader.py` exports a compact core-financials CSV with one row per reporting
period. It keeps annual, quarterly, and year-to-date income and cash-flow
values distinguishable; balance-sheet values are aligned to the corresponding
period end within the same filing, so quarter-end balance sheets are not
mistaken for annual periods. FY-tagged comparison facts from 10-Q filings are
excluded. Raw Parquet values remain in reported units, and dimensional/segment
rows are excluded. The export also derives gross profit when missing, working
capital, current ratio, free cash flow, and common profit/cash-flow margins.

New extractions retain each statement row's XBRL unit. The reader converts USD
values unchanged and converts CAD monetary values to USD using the Federal
Reserve's daily `DEXCAUS` series from FRED, which reports Canadian dollars per
U.S. dollar. It divides CAD amounts by the average daily rate for
income-statement and cash-flow periods, and by the latest available rate on or
before the period end for balance-sheet amounts. The reader uses fiscal-period
boundaries when available and standard quarter/year durations as a fallback.
Shares and ratios are not converted. Derived financials are calculated after
conversion. The output includes a `currency` column; it is `UNKNOWN` when the
source Parquet files have no usable currency metadata. The
`fx_rate_flow_cad_per_usd`, `fx_rate_ytd_cad_per_usd`, and
`fx_rate_balance_sheet_cad_per_usd` columns expose the CAD-per-USD rate applied
to each kind of value; they are blank where no CAD conversion was needed.
Older Parquet files do not gain units automatically; specify their known
reporting currency when exporting one company, for example:

```bash
python Stocks/reader.py --cik 16875 --currency CAD
```

`--currency` accepts `USD` or `CAD` and applies only to monetary facts with
missing unit metadata. It cannot be combined with `--all`, because legacy
companies may use different currencies. Currency codes other than USD and CAD
are kept in reported units, identified in the `currency` column, and warned
about rather than being silently treated as USD.

Generate the default company's CSV, or choose another CIK:

```bash
python Stocks/reader.py
python Stocks/reader.py --cik 1750
python Stocks/reader.py --all
python Stocks/reader.py --all --workers 8
```

The resulting file is written to `Stocks/readable/<10-digit CIK>_core_financials.csv`.
Use `--output-dir <path>` to choose another output directory. Year-to-date
metrics use `_ytd` suffixes and are cumulative through that quarter; subtract
the preceding quarter's YTD value to get a standalone quarter cash-flow amount.
Margin/current-ratio values are ratios (for example, `0.25` means 25%).
`--all` reads CIKs from `completed_cik.txt`, exports those with a matching
folder and Parquet files under `files/`, and reports skipped entries.
`--workers` controls concurrent company exports in all-stocks mode; it defaults
to 8 and can be lowered if disk or memory use is too high.

## Generate the CIK list

Place SEC quarterly master index files named `*-master.idx` in `cik-list/`,
then run from the directory containing the `Stocks` folder:

```bash
python Stocks/create_ciks.py
```

The script selects rows for `10-K` and `10-Q`, normalizes CIKs, removes
duplicates across quarters, sorts the results numerically, and writes
`ciks.txt`.

## Download filings

Install the required Python packages in your environment:

```bash
python -m pip install edgartools pandas pyarrow httpx truststore
```

Set `USER_IDENTITY` in `extractor.py` to an identifying name and email address,
as required for responsible SEC EDGAR access. From the directory containing
`Stocks`, run:

```bash
python Stocks/extractor.py
```

The extractor reads `ciks.txt`, requests company filings by CIK, and writes
Parquet files under `files/<CIK>/`. It limits concurrent SEC requests and
implements retries and cooldowns for rate limiting. If a run is interrupted,
run it again; the checkpoint supports resuming.

Existing ticker-prefixed files can be standardized after deduplication. The
migration renames files from their containing CIK folder and preserves their
Parquet contents. Preview the planned changes first:

```bash
python Stocks/rename_parquet_files_to_cik.py
```

Apply the migration and rebuild the checkpoint counts:

```bash
python Stocks/rename_parquet_files_to_cik.py --apply
```

Add `--cik <CIK>` to preview or migrate one company folder. The migration stops
before renaming if it encounters invalid source filenames or destination
collisions; resolve those files before rerunning it.

## Maintain the database

Rebuild the completion checkpoint from the files currently on disk:

```bash
python Stocks/create_completed_cik.py
```

Find exact duplicate financial Parquet files without deleting anything:

```bash
python Stocks/deduplicate_financial_files.py
```

The deduplication script compares files for the same CIK and filing period,
ignoring a legacy `ticker` column when present. It only removes files whose
financial data matches exactly. Review the preview before applying deletions:

```bash
python Stocks/deduplicate_financial_files.py --cik 1685040
python Stocks/deduplicate_financial_files.py --cik 1685040 --apply
```

Omit `--cik` to scan all CIK folders. Applying changes refreshes
`completed_cik.txt`.

## Git and data files

The Parquet files in `files/`, `ciks.txt`, and `completed_cik.txt` are not
ignored by `.gitignore`; they are part of the database and may be versioned
with the project. The downloaded SEC index files in `cik-list/`, generated
readable exports in `readable/`, and log files are ignored. The index files can
be regenerated or downloaded separately rather than committed with the derived
database.

## Data source

The financial data is derived from filings submitted to the U.S. Securities and
Exchange Commission's EDGAR system. Refer to the SEC's terms and fair-access
guidance when accessing or redistributing SEC data. This project is not
investment advice, and its extracted financial statements should be checked
against the original filings for critical uses.
