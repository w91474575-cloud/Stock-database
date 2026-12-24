import asyncio
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import multiprocessing as mp
import os
import random
import time
import traceback

import httpx
import pandas as pd
from edgar import Company, set_identity, httpclient

# 1. Configuration
# Turn off disk caching on the underlying httpxthrottlecache manager
httpclient.HTTP_MGR.cache_mode = "Disabled"
httpclient.HTTP_MGR.close()  # Forces the client to recreate with caching disabled

USER_IDENTITY = "nhtfc3478@gmail.com"  # Replace with your name and email
MAX_WORKERS = 7
GLOBAL_MAX_REQ_PER_SEC = 8  # Shared across all 4 workers (safe buffer under SEC's 10/sec limit)

CIKS_FILE = "Stocks/ciks.txt"
BASE_OUTPUT_DIR = "Stocks/parquet-full"
CHECKPOINT_FILE = "Stocks/completed_cik.txt"
ERROR_LOG_FILE = "Stocks/errors.log"

# Escalating cooldowns (seconds) if SEC blocks without a Retry-After header
# (SEC temporary rate-limit bans typically last 10s for bursts or up to 10m for sustained excess)
BLOCK_BACKOFF_SCHEDULE = [15.0, 30.0, 60.0, 180.0, 610.0]
MAX_HTTP_RETRIES = 8
MAX_CIK_RETRIES = 3

os.makedirs(BASE_OUTPUT_DIR, exist_ok=True)

KNOWN_META_COLS = {
    "concept", "label", "standard_concept", "level", "abstract",
    "dimension", "is_breakdown", "dimension_axis", "dimension_member",
    "dimension_member_label", "dimension_label", "balance", "weight",
    "preferred_sign", "parent_concept", "parent_abstract_concept", "unit",
}

# Worker-level shared synchronization primitives (populated via init_worker)
_RATE_LOCK = None
_RATE_SLOTS = None
_BLOCKED_UNTIL = None
_PRINT_LOCK = None


def safe_print(*args, **kwargs):
    kwargs.setdefault("flush", True)
    if _PRINT_LOCK is not None:
        with _PRINT_LOCK:
            print(*args, **kwargs)
    else:
        print(*args, **kwargs)


def _stagger_slots(start_time):
    """Space rate slots evenly starting at start_time so workers never fire a simultaneous burst."""
    if _RATE_SLOTS is None:
        return
    n = len(_RATE_SLOTS)
    spacing = 1.05 / n
    for i in range(n):
        _RATE_SLOTS[i] = start_time - 1.05 + (i * spacing)


def _parse_retry_after(header_value):
    """Parse HTTP Retry-After header (seconds or HTTP-date) into a float duration."""
    if not header_value:
        return None
    val = str(header_value).strip()
    if val.isdigit():
        return float(val)
    try:
        retry_dt = parsedate_to_datetime(val)
        if retry_dt.tzinfo is None:
            retry_dt = retry_dt.replace(tzinfo=timezone.utc)
        delta = (retry_dt - datetime.now(timezone.utc)).total_seconds()
        return max(1.0, delta)
    except Exception:
        return None


def _is_rate_limit_exception(err):
    msg = str(err).lower()
    return any(
        token in msg
        for token in ("429", "too many requests", "rate limit", "rate threshold", "503", "service unavailable")
    )


def _is_blocked_response(response):
    if response.status_code in (429, 503):
        return True
    if response.status_code == 403:
        try:
            response.read()
            body = response.text.lower()
            if "rate threshold" in body or "too many requests" in body or "automated tool" in body:
                return True
        except Exception:
            pass
    return False


def _trigger_global_block(retry_after_header=None, attempt=0, reason="HTTP 429"):
    """Pause ALL worker processes globally until the SEC block period expires."""
    if _RATE_LOCK is None or _BLOCKED_UNTIL is None:
        time.sleep(15.0)
        return

    parsed_retry = _parse_retry_after(retry_after_header)
    base_cooldown = parsed_retry if parsed_retry is not None else BLOCK_BACKOFF_SCHEDULE[
        min(attempt, len(BLOCK_BACKOFF_SCHEDULE) - 1)
    ]
    cooldown = base_cooldown + random.uniform(1.0, 2.5)

    should_announce = False
    with _RATE_LOCK:
        now = time.monotonic()
        target_until = now + cooldown
        # Only extend and announce if this pushes the global pause further out
        if target_until > _BLOCKED_UNTIL.value + 1.0:
            _BLOCKED_UNTIL.value = target_until
            _stagger_slots(target_until)
            should_announce = True

    if should_announce:
        resume_wall_time = (datetime.now() + timedelta(seconds=cooldown)).strftime("%H:%M:%S")
        safe_print(
            f"\n[SEC BLOCK PAUSE] {reason} detected. Pausing ALL workers at work boundaries for "
            f"{cooldown:.1f}s (resuming at {resume_wall_time})..."
        )


def _wait_for_global_block():
    """Wait for an active SEC cooldown without consuming an HTTP rate slot."""
    if _RATE_LOCK is None or _BLOCKED_UNTIL is None:
        return

    while True:
        with _RATE_LOCK:
            wait_time = max(0.0, _BLOCKED_UNTIL.value - time.monotonic())
        if wait_time <= 0:
            return
        time.sleep(wait_time)


def _wait_for_rate_slot():
    """Block until any global SEC cooldown expires AND a sliding-window rate slot is available."""
    if _RATE_LOCK is None or _RATE_SLOTS is None:
        return

    while True:
        wait_time = 0.0
        with _RATE_LOCK:
            now = time.monotonic()

            # 1. Global pause check: wait out any active SEC block across all processes
            if _BLOCKED_UNTIL is not None and now < _BLOCKED_UNTIL.value:
                wait_time = _BLOCKED_UNTIL.value - now
            else:
                # 2. Sliding-window rate limit check
                oldest_idx = 0
                oldest_ts = _RATE_SLOTS[0]
                for i in range(1, len(_RATE_SLOTS)):
                    if _RATE_SLOTS[i] < oldest_ts:
                        oldest_ts = _RATE_SLOTS[i]
                        oldest_idx = i

                elapsed = now - oldest_ts
                if elapsed < 1.05:
                    wait_time = 1.05 - elapsed
                else:
                    _RATE_SLOTS[oldest_idx] = now
                    return

        if wait_time > 0:
            time.sleep(wait_time)


def _install_http_throttling():
    """Patch sync and async httpx clients to obey global rate limits and pause/retry on blocks."""
    if getattr(httpx.Client.send, "_sec_throttled", False):
        return

    orig_send = httpx.Client.send
    orig_async_send = httpx.AsyncClient.send

    def throttled_send(self, request, *args, **kwargs):
        response = None
        for attempt in range(MAX_HTTP_RETRIES):
            _wait_for_rate_slot()
            response = orig_send(self, request, *args, **kwargs)
            if _is_blocked_response(response):
                _trigger_global_block(
                    retry_after_header=response.headers.get("Retry-After"),
                    attempt=attempt,
                    reason=f"HTTP {response.status_code} on {request.url.host}",
                )
                continue
            return response
        return response

    async def throttled_async_send(self, request, *args, **kwargs):
        response = None
        for attempt in range(MAX_HTTP_RETRIES):
            await asyncio.to_thread(_wait_for_rate_slot)
            response = await orig_async_send(self, request, *args, **kwargs)
            if _is_blocked_response(response):
                _trigger_global_block(
                    retry_after_header=response.headers.get("Retry-After"),
                    attempt=attempt,
                    reason=f"HTTP {response.status_code} on {request.url.host}",
                )
                continue
            return response
        return response

    throttled_send._sec_throttled = True
    throttled_async_send._sec_throttled = True
    httpx.Client.send = throttled_send
    httpx.AsyncClient.send = throttled_async_send


def init_worker(rate_lock, rate_slots, blocked_until, print_lock):
    global _RATE_LOCK, _RATE_SLOTS, _BLOCKED_UNTIL, _PRINT_LOCK
    _RATE_LOCK = rate_lock
    _RATE_SLOTS = rate_slots
    _BLOCKED_UNTIL = blocked_until
    _PRINT_LOCK = print_lock
    _install_http_throttling()
    set_identity(USER_IDENTITY)


def normalize_cik(value):
    cik = str(value).strip()
    if not cik.isdigit() or len(cik) > 10 or int(cik) == 0:
        raise ValueError(f"Invalid CIK: {value!r}")
    return str(int(cik))


def load_ciks(filepath):
    if not os.path.exists(filepath):
        raise FileNotFoundError(f"CIK file not found: {filepath}")
    with open(filepath, "r", encoding="utf-8") as f:
        raw = [normalize_cik(line) for line in f if line.strip()]
    return list(dict.fromkeys(raw))


def count_parquet_files(cik):
    cik_dir = os.path.join(BASE_OUTPUT_DIR, cik)
    if not os.path.isdir(cik_dir):
        return 0
    return sum(
        1
        for _, _, filenames in os.walk(cik_dir)
        for filename in filenames
        if filename.endswith(".parquet")
    )


def load_completed_ciks(filepath):
    if not os.path.exists(filepath):
        return set()

    records = {}
    with open(filepath, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            if "," in line:
                cik_value, count_str = line.split(",", 1)
                cik = normalize_cik(cik_value)
                expected_count = int(count_str.strip()) if count_str.strip().isdigit() else None
            else:
                cik = normalize_cik(line)
                expected_count = None
            records[cik] = expected_count

    valid_completed = {}
    pruned_count = 0

    for cik, expected_count in records.items():
        parquet_count = count_parquet_files(cik)
        if expected_count is not None:
            if parquet_count >= expected_count:
                valid_completed[cik] = expected_count
            else:
                pruned_count += 1
        else:
            if parquet_count > 0:
                valid_completed[cik] = parquet_count
            else:
                pruned_count += 1

    if pruned_count > 0:
        with open(filepath, "w", encoding="utf-8") as f:
            for cik, count in valid_completed.items():
                f.write(f"{cik},{count}\n")
        print(f"Re-queued {pruned_count} CIKs with missing or incomplete files.")

    return set(valid_completed.keys())


def mark_cik_completed(filepath, cik, file_count):
    with open(filepath, "a", encoding="utf-8") as f:
        f.write(f"{cik},{file_count}\n")


def log_errors(messages):
    if not messages:
        return
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with open(ERROR_LOG_FILE, "a", encoding="utf-8") as f:
        for msg in messages:
            f.write(f"[{timestamp}] {msg}\n")


def get_fye_month(company):
    fye = str(getattr(company, "fiscal_year_end", "") or "")
    if len(fye) >= 2 and fye[:2].isdigit():
        month = int(fye[:2])
        if 1 <= month <= 12:
            return month
    return 12


def get_standardized_filename(filing, cik_dir, cik, fye_month):
    raw_date = str(filing.report_date or filing.filing_date)
    report_dt = datetime.strptime(raw_date, "%Y-%m-%d")

    normalized_dt = report_dt - timedelta(days=7)
    fiscal_year = normalized_dt.year if normalized_dt.month <= fye_month else normalized_dt.year + 1

    if filing.form == "10-K":
        label = f"FY_{fiscal_year}"
    else:
        months_after_fye = (normalized_dt.month - fye_month - 1) % 12
        quarter = (months_after_fye // 3) + 1
        label = f"q{quarter}_{fiscal_year}"

    padded_cik = cik.zfill(10)
    return os.path.join(cik_dir, f"{padded_cik}_{label}.parquet")


def process_filing(filing, cik, output_filename):
    obj = filing.obj()
    if not obj or not getattr(obj, "financials", None):
        return 0

    fin = obj.financials
    statement_getters = {
        "income_statement": getattr(fin, "income_statement", None),
        "balance_sheet": getattr(fin, "balance_sheet", None),
        "cash_flow": getattr(fin, "cash_flow_statement", None),
        "comprehensive_income": getattr(fin, "comprehensive_income", None),
        "statement_of_equity": getattr(fin, "statement_of_equity", None),
    }

    records = []
    for stmt_name, getter in statement_getters.items():
        if getter is None:
            continue
        try:
            stmt = getter()
            if stmt is None:
                continue
            df = stmt.to_dataframe(include_unit=True)
        except httpx.HTTPError:
            raise  # Propagate network/rate-limit errors so the filing is retried
        except Exception as err:
            if _is_rate_limit_exception(err):
                raise
            continue

        if df is None or df.empty:
            continue

        meta_cols = [c for c in df.columns if c in KNOWN_META_COLS]
        period_cols = [c for c in df.columns if c not in KNOWN_META_COLS]

        if not period_cols:
            continue

        melted = df.melt(
            id_vars=meta_cols,
            value_vars=period_cols,
            var_name="raw_period",
            value_name="value"
        )

        extracted = melted["raw_period"].str.extract(r"^(\d{4}-\d{2}-\d{2})(?:\s*\(([^)]+)\))?")
        melted["period_end"] = extracted[0]
        default_period = "FY" if filing.form == "10-K" else "Q"
        melted["fiscal_period"] = extracted[1].fillna(default_period)
        melted = melted.drop(columns=["raw_period"])

        melted["cik"] = cik.zfill(10)
        melted["form"] = filing.form
        melted["accession_number"] = filing.accession_number
        melted["filing_date"] = str(filing.filing_date)
        melted["report_date"] = str(filing.report_date or "")
        melted["statement"] = stmt_name

        records.append(melted)

    if not records:
        return 0

    final_df = pd.concat(records, ignore_index=True)
    final_df["value"] = pd.to_numeric(final_df["value"], errors="coerce")
    final_df = final_df.dropna(subset=["value"])

    if final_df.empty:
        return 0

    int_cols = ["level", "weight", "preferred_sign"]
    for col in final_df.columns:
        if col == "value":
            continue
        elif col in int_cols:
            final_df[col] = pd.to_numeric(final_df[col], errors="coerce").astype("Int64")
        else:
            final_df[col] = final_df[col].astype("string")

    _wait_for_global_block()
    tmp_filename = output_filename + ".tmp"
    final_df.to_parquet(tmp_filename, index=False)
    os.replace(tmp_filename, output_filename)

    return len(final_df)


def process_cik(task):
    idx, total, cik = task
    padded_cik = cik.zfill(10)
    _wait_for_global_block()
    safe_print(f"\n[{idx}/{total}] Processing CIK {padded_cik}...")

    for cik_attempt in range(MAX_CIK_RETRIES):
        errors = []
        saved_count = 0
        skipped_count = 0
        try:
            _wait_for_global_block()

            company = Company(padded_cik)
            if not company or not getattr(company, "cik", None):
                msg = f"CIK {padded_cik}: Company not found on SEC EDGAR"
                safe_print(f"  {msg}")
                errors.append(msg)
                return cik, False, 0, errors

            company_cik = normalize_cik(company.cik)
            if company_cik != cik:
                raise ValueError(
                    f"Requested CIK {padded_cik}, but SEC returned CIK {company.cik}"
                )
            fye_month = get_fye_month(company)

            cik_dir = os.path.join(BASE_OUTPUT_DIR, cik)
            os.makedirs(cik_dir, exist_ok=True)

            filings = company.get_filings(
                form=["10-K", "10-Q"],
                filing_date="2009-01-01:",
                amendments=False
            )

            for filing in reversed(list(filings)):
                _wait_for_global_block()
                output_filename = get_standardized_filename(filing, cik_dir, cik, fye_month)

                if os.path.exists(output_filename):
                    skipped_count += 1
                    continue

                # Retry individual filings if a block/rate-limit error bubbles up
                for filing_attempt in range(3):
                    try:
                        rows = process_filing(filing, cik, output_filename)
                        if rows > 0:
                            saved_count += 1
                            safe_print(f"  Saved {rows:4d} rows -> {os.path.basename(output_filename)}")
                        break
                    except Exception as filing_err:
                        if _is_rate_limit_exception(filing_err) and filing_attempt < 2:
                            _trigger_global_block(
                                attempt=filing_attempt,
                                reason=f"Rate limit while parsing CIK {padded_cik} {filing.form}",
                            )
                            _wait_for_rate_slot()
                            continue
                        errors.append(
                            f"CIK {padded_cik} {filing.form} ({filing.filing_date}): {filing_err}"
                        )
                        break

            total_on_disk = count_parquet_files(cik)
            local_struct = time.localtime()
            formatted = time.strftime("%H:%M:%S", local_struct)
            _wait_for_global_block()
            safe_print(
                f"Finished CIK {padded_cik}: {saved_count} new files saved, "
                f"{skipped_count} existing skipped ({total_on_disk} total on disk). Time: {formatted}"
            )
            return cik, (len(errors) == 0), total_on_disk, errors

        except Exception as company_err:
            if _is_rate_limit_exception(company_err) and cik_attempt < MAX_CIK_RETRIES - 1:
                _trigger_global_block(
                    attempt=cik_attempt,
                    reason=f"Rate limit on CIK {padded_cik} company lookup",
                )
                _wait_for_rate_slot()
                continue

            err_detail = f"CIK {padded_cik} fatal error: {company_err}\n{traceback.format_exc()}"
            safe_print(
                f"  Error on CIK {padded_cik}: {company_err} (logged to {ERROR_LOG_FILE})"
            )
            errors.append(err_detail)
            return cik, False, 0, errors

    return cik, False, 0, [f"CIK {padded_cik}: Exhausted retries after SEC rate-limit blocks"]


def main():
    set_identity(USER_IDENTITY)

    ciks = load_ciks(CIKS_FILE)
    completed = load_completed_ciks(CHECKPOINT_FILE)
    remaining = [cik for cik in ciks if cik not in completed]

    total = len(remaining)
    print(f"Loaded {len(ciks)} CIKs | Already completed: {len(completed)} | Remaining: {total}")

    if not remaining:
        return

    rate_lock = mp.Lock()
    rate_slots = mp.Array("d", [0.0] * GLOBAL_MAX_REQ_PER_SEC, lock=False)
    blocked_until = mp.Value("d", 0.0, lock=False)
    print_lock = mp.Lock()

    # Initialize throttling and staggered slots in the parent process BEFORE pre-warming
    init_worker(rate_lock, rate_slots, blocked_until, print_lock)
    with rate_lock:
        _stagger_slots(time.monotonic())

    # Pre-warm the SEC company cache under the shared rate limiter.
    try:
        _ = Company(remaining[0].zfill(10))
    except Exception:
        pass

    tasks = [(idx, total, cik) for idx, cik in enumerate(remaining, start=1)]

    executor = ProcessPoolExecutor(
        max_workers=MAX_WORKERS,
        initializer=init_worker,
        initargs=(rate_lock, rate_slots, blocked_until, print_lock),
    )

    futures = {executor.submit(process_cik, task): task[2] for task in tasks}

    try:
        for future in as_completed(futures):
            cik, is_complete, total_on_disk, errors = future.result()
            log_errors(errors)
            if is_complete:
                mark_cik_completed(CHECKPOINT_FILE, cik, total_on_disk)
    except KeyboardInterrupt:
        safe_print("\nHalted by user. Progress safely saved—re-run the script anytime to resume.")
        executor.shutdown(wait=False, cancel_futures=True)
    else:
        executor.shutdown(wait=True)


if __name__ == "__main__":
    main()