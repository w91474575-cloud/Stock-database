"""Re-extract existing SEC filings to add row-level XBRL unit metadata."""

import argparse
from concurrent.futures import ProcessPoolExecutor, as_completed
import multiprocessing as mp
import os
from pathlib import Path
import traceback
import uuid

import pyarrow.parquet as pq
from edgar import Company, set_identity

if __package__:
    from . import extractor
else:
    import extractor


STOCKS_DIR = Path(__file__).resolve().parent
FILES_DIR = STOCKS_DIR / "files"


def _normalize_cik(value):
    cik = str(value).strip()
    if not cik.isdigit() or int(cik) == 0:
        raise ValueError(f"Invalid CIK: {value!r}")
    return str(int(cik))


def _get_accession(path):
    schema = pq.read_schema(path)
    if "accession_number" not in schema.names:
        raise ValueError(f"{path} has no accession_number column")
    values = (
        pq.read_table(path, columns=["accession_number"])
        .column("accession_number")
        .unique()
        .to_pylist()
    )
    accessions = {str(value) for value in values if value is not None}
    if len(accessions) != 1:
        raise ValueError(
            f"Expected one accession number in {path}, found {len(accessions)}"
        )
    return accessions.pop()


def find_files_needing_units(cik=None, max_files=None):
    target_ciks = [_normalize_cik(cik)] if cik is not None else None
    directories = (
        [FILES_DIR / value for value in target_ciks]
        if target_ciks is not None
        else sorted(
            path for path in FILES_DIR.iterdir()
            if path.is_dir() and path.name.isdigit()
        )
    )

    files_by_cik = {}
    selected_count = 0
    for cik_dir in directories:
        if not cik_dir.is_dir():
            if target_ciks is not None:
                raise FileNotFoundError(f"CIK directory not found: {cik_dir}")
            continue
        cik_value = _normalize_cik(cik_dir.name)
        for path in sorted(cik_dir.glob("*.parquet")):
            if "unit" in pq.read_schema(path).names:
                continue
            accession = _get_accession(path)
            cik_files = files_by_cik.setdefault(cik_value, {})
            if accession in cik_files:
                raise ValueError(
                    f"Duplicate accession number {accession} for CIK {cik_value}"
                )
            cik_files[accession] = path
            selected_count += 1
            if max_files is not None and selected_count >= max_files:
                return files_by_cik
    return files_by_cik


def _validate_staged_file(path, expected_accession):
    schema = pq.read_schema(path)
    if "unit" not in schema.names:
        raise ValueError("Re-extracted Parquet file has no unit column")
    table = pq.read_table(path, columns=["accession_number", "unit"])
    accessions = {
        str(value)
        for value in table.column("accession_number").unique().to_pylist()
        if value is not None
    }
    if accessions != {expected_accession}:
        raise ValueError(
            f"Re-extracted accession mismatch: expected {expected_accession}, "
            f"found {sorted(accessions)}"
        )
    if table.column("unit").null_count == table.num_rows:
        raise ValueError("Re-extracted filing contains no unit values")


def _backfill_cik(task):
    cik, files = task
    padded_cik = cik.zfill(10)
    updated = 0
    errors = []

    try:
        extractor._wait_for_rate_slot()
        company = Company(padded_cik)
        if not company or not getattr(company, "cik", None):
            raise ValueError(f"CIK {padded_cik} not found on SEC EDGAR")

        found = set()
        filings = company.get_filings(
            form=["10-K", "10-Q"],
            filing_date="2009-01-01:",
            amendments=False,
        )
        for filing in filings:
            accession = str(filing.accession_number)
            path = files.get(accession)
            if path is None:
                continue
            found.add(accession)

            staged_path = path.with_name(
                f".{path.name}.{uuid.uuid4().hex}.staged"
            )
            try:
                for attempt in range(3):
                    try:
                        rows = extractor.process_filing(
                            filing, cik, str(staged_path)
                        )
                        if rows == 0:
                            raise ValueError(
                                f"SEC extraction returned no rows for {accession}"
                            )
                        _validate_staged_file(staged_path, accession)
                        os.replace(staged_path, path)
                        updated += 1
                        print(f"Updated {path}", flush=True)
                        break
                    except Exception as error:
                        if (
                            extractor._is_rate_limit_exception(error)
                            and attempt < 2
                        ):
                            extractor._trigger_global_block(
                                attempt=attempt,
                                reason=(
                                    f"Rate limit while backfilling "
                                    f"{padded_cik} {accession}"
                                ),
                            )
                            extractor._wait_for_rate_slot()
                            continue
                        raise
            finally:
                for temporary_path in (
                    staged_path,
                    Path(f"{staged_path}.tmp"),
                ):
                    if temporary_path.exists():
                        temporary_path.unlink()

        missing = set(files) - found
        if missing:
            errors.extend(
                f"CIK {padded_cik}: filing {accession} was not returned by SEC"
                for accession in sorted(missing)
            )
    except Exception as error:
        errors.append(
            f"CIK {padded_cik}: {error}\n{traceback.format_exc()}"
        )

    return cik, updated, errors


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Re-fetch existing filings from SEC EDGAR and add row-level XBRL "
            "unit metadata to Parquet files that lack it."
        )
    )
    parser.add_argument("--cik", help="Limit the migration to one CIK.")
    parser.add_argument(
        "--max-files",
        type=int,
        help="Limit the number of files selected, useful for a staged run.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=extractor.MAX_WORKERS,
        help=f"Concurrent CIK workers (default: {extractor.MAX_WORKERS}).",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Re-fetch filings and replace files after validating the staged data.",
    )
    args = parser.parse_args()
    if args.max_files is not None and args.max_files < 1:
        parser.error("--max-files must be at least 1")
    if args.workers < 1:
        parser.error("--workers must be at least 1")

    files_by_cik = find_files_needing_units(args.cik, args.max_files)
    file_count = sum(len(files) for files in files_by_cik.values())
    print(
        f"Found {file_count} Parquet file(s) without a unit column "
        f"across {len(files_by_cik)} CIK(s)."
    )
    if not files_by_cik:
        return 0
    if not args.apply:
        print("Dry run only. Re-run with --apply to backfill these files.")
        return 0

    extractor.ERROR_LOG_FILE = str(STOCKS_DIR / "errors.log")
    set_identity(extractor.USER_IDENTITY)

    rate_lock = mp.Lock()
    rate_slots = mp.Array(
        "d", [0.0] * extractor.GLOBAL_MAX_REQ_PER_SEC, lock=False
    )
    blocked_until = mp.Value("d", 0.0, lock=False)
    print_lock = mp.Lock()
    extractor.init_worker(rate_lock, rate_slots, blocked_until, print_lock)
    with rate_lock:
        extractor._stagger_slots(extractor.time.monotonic())

    tasks = sorted(files_by_cik.items())
    failures = []
    updated = 0
    with ProcessPoolExecutor(
        max_workers=args.workers,
        initializer=extractor.init_worker,
        initargs=(rate_lock, rate_slots, blocked_until, print_lock),
    ) as executor:
        futures = {
            executor.submit(_backfill_cik, task): task[0] for task in tasks
        }
        try:
            for future in as_completed(futures):
                cik, cik_updated, errors = future.result()
                updated += cik_updated
                failures.extend(errors)
                print(
                    f"Finished CIK {cik.zfill(10)}: "
                    f"{cik_updated} file(s) updated.",
                    flush=True,
                )
        except KeyboardInterrupt:
            print(
                "\nStopped by user. Successfully updated files are retained; "
                "re-run the command to resume."
            )
            executor.shutdown(wait=False, cancel_futures=True)
            return 130

    extractor.log_errors(failures)
    print(
        f"Finished: {updated}/{file_count} file(s) updated; "
        f"{len(failures)} error(s)."
    )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
