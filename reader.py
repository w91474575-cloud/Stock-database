from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
from io import StringIO
from pathlib import Path
import re
import ssl
import threading
from urllib.error import URLError
from urllib.request import urlopen

import pandas as pd
import pyarrow.parquet as pq
import truststore

STOCKS_DIR = Path(__file__).resolve().parent
FILES_DIR = STOCKS_DIR / "files"
CHECKPOINT_FILE = STOCKS_DIR / "completed_cik.txt"

CORE_METRICS = {
    "income_statement": {
        "Revenue": "revenue",
        "CostOfGoodsAndServicesSold": "cost_of_goods_sold",
        "GrossProfit": "gross_profit",
        "SellingGeneralAndAdminExpenses": "selling_general_and_administrative",
        "ResearchAndDevelopmentExpenses": "research_and_development",
        "TotalOperatingExpenses": "operating_expenses",
        "OperatingIncomeLoss": "operating_income",
        "NonoperatingIncomeExpense": "non_operating_income_expense",
        "PretaxIncomeLoss": "pretax_income",
        "IncomeTaxes": "income_tax",
        "NetIncome": "net_income",
        "EarningsPerShareBasic": "eps_basic",
        "EarningsPerShareDiluted": "eps_diluted",
        "SharesAverage": "weighted_average_shares_basic",
        "SharesFullyDilutedAverage": "weighted_average_shares_diluted",
        "CommonDividendsPerShare": "dividends_per_share",
    },
    "balance_sheet": {
        "CashAndCashEquivalents": "cash_and_cash_equivalents",
        "CashAndMarketableSecurities": "cash_and_marketable_securities",
        "TradeReceivables": "accounts_receivable",
        "Inventories": "inventory",
        "CurrentAssetsTotal": "current_assets",
        "Assets": "total_assets",
        "TradePayables": "accounts_payable",
        "CurrentLiabilitiesTotal": "current_liabilities",
        "ShortTermDebt": "short_term_debt",
        "CurrentPortionOfLongTermDebt": "current_portion_of_long_term_debt",
        "LongTermDebt": "long_term_debt",
        "Liabilities": "total_liabilities",
        "AllEquityBalance": "total_equity",
        "SharesYearEnd": "shares_outstanding",
    },
    "cash_flow": {
        "NetCashFromOperatingActivities": "operating_cash_flow",
        "CapitalExpenses": "capital_expenditures",
        "NetCashFromInvestingActivities": "investing_cash_flow",
        "NetCashFromFinancingActivities": "financing_cash_flow",
        "DepreciationExpense": "depreciation_and_amortization",
    },
}

PERIOD_ORDER = {"FY": 0, "Q1": 1, "Q2": 2, "Q3": 3, "Q": 4}
METRIC_ORDER = list(
    dict.fromkeys(
        metric
        for statement_metrics in CORE_METRICS.values()
        for metric in statement_metrics.values()
    )
)
ADDITIVE_METRICS = {
    "revenue",
    "cost_of_goods_sold",
    "gross_profit",
    "selling_general_and_administrative",
    "research_and_development",
    "operating_expenses",
    "non_operating_income_expense",
    "income_tax",
    "cash_and_cash_equivalents",
    "cash_and_marketable_securities",
    "accounts_receivable",
    "inventory",
    "current_assets",
    "accounts_payable",
    "current_liabilities",
    "short_term_debt",
    "current_portion_of_long_term_debt",
    "long_term_debt",
    "total_liabilities",
    "total_equity",
    "operating_cash_flow",
    "capital_expenditures",
    "investing_cash_flow",
    "financing_cash_flow",
    "depreciation_and_amortization",
}
CORE_DATA_COLUMNS = {
    "concept",
    "parent_concept",
    "label",
    "standard_concept",
    "value",
    "period_end",
    "fiscal_period",
    "cik",
    "form",
    "accession_number",
    "filing_date",
    "statement",
    "dimension",
    "is_breakdown",
    "dimension_axis",
    "dimension_member",
    "dimension_member_label",
    "dimension_label",
    "unit",
}
CURRENCY_METRICS = {
    metric
    for statement_metrics in CORE_METRICS.values()
    for metric in statement_metrics.values()
    if metric not in {
        "weighted_average_shares_basic",
        "weighted_average_shares_diluted",
        "shares_outstanding",
    }
}
FX_SERIES_URL = (
    "https://fred.stlouisfed.org/graph/fredgraph.csv"
    "?id=DEXCAUS&cosd=2009-01-01&coed={end_date}"
)
_FX_RATES = None
_FX_RATES_LOCK = threading.Lock()


def _false_or_missing(series):
    normalized = series.astype("string").str.strip().str.casefold()
    return series.isna() | normalized.isin(["false", "0", ""])


def _consolidated_rows(df):
    mask = pd.Series(True, index=df.index)
    for column in ("dimension", "is_breakdown"):
        if column in df.columns:
            mask &= _false_or_missing(df[column])
    for column in (
        "dimension_axis",
        "dimension_member",
        "dimension_member_label",
        "dimension_label",
    ):
        if column in df.columns:
            mask &= df[column].isna() | df[column].astype("string").str.strip().eq("")
    return df.loc[mask].copy()


def _resolve_period_types(income_facts):
    period_facts = income_facts[
        income_facts["fiscal_period"].isin({"FY", "Q1", "Q2", "Q3"})
    ].copy()
    filing_key = (
        "accession_number"
        if "accession_number" in period_facts.columns
        else "filing_date_sort"
    )
    filing_periods = period_facts.drop_duplicates(
        [filing_key, "period_end"],
        keep="first",
    ).set_index([filing_key, "period_end"])["fiscal_period"].to_dict()
    date_periods = (
        period_facts.assign(
            _is_annual=period_facts["fiscal_period"].eq("FY")
        )
        .sort_values(
            ["period_end", "_is_annual", "filing_date_sort"],
            ascending=[True, False, False],
            kind="stable",
        )
        .drop_duplicates("period_end", keep="first")
        .set_index("period_end")["fiscal_period"]
        .to_dict()
    )
    return filing_periods, date_periods


def _map_period_types(rows, filing_key, filing_periods, date_periods):
    filing_date_keys = pd.MultiIndex.from_frame(
        rows[[filing_key, "period_end"]]
    )
    mapped = pd.Series(
        filing_date_keys.map(filing_periods),
        index=rows.index,
        dtype="string",
    )
    return mapped.fillna(rows["period_end"].map(date_periods))


def _resolve_filing_collisions(facts, duplicate_key):
    facts = facts.drop_duplicates(
        duplicate_key + ["concept", "value"],
        keep="first",
    )
    duplicate_mask = facts.duplicated(duplicate_key, keep=False)
    if not duplicate_mask.any():
        return facts.reset_index(drop=True)

    resolved = [facts.loc[~duplicate_mask]]
    collision_rows = facts.loc[duplicate_mask]
    for key, group in collision_rows.groupby(
        duplicate_key,
        dropna=False,
        sort=False,
    ):
        resolved.append(_resolve_collision_group(key, group))
    return pd.concat(resolved, ignore_index=True)


def _currency_code(unit):
    if pd.isna(unit):
        return None
    match = re.fullmatch(r"([a-z]{3})(?:pershare)?", str(unit).strip().casefold())
    return match.group(1).upper() if match else None


def _load_cad_per_usd_rates():
    global _FX_RATES
    if _FX_RATES is not None:
        return _FX_RATES

    with _FX_RATES_LOCK:
        if _FX_RATES is not None:
            return _FX_RATES
        url = FX_SERIES_URL.format(end_date=date.today().isoformat())
        try:
            context = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            with urlopen(url, timeout=30, context=context) as response:
                csv_data = response.read().decode("utf-8")
        except (URLError, TimeoutError, UnicodeDecodeError) as error:
            raise RuntimeError(
                f"Unable to retrieve CAD/USD exchange rates from the Federal "
                f"Reserve series on FRED: {error}"
            ) from error

        observations = pd.read_csv(StringIO(csv_data), na_values=".")
        if not {"observation_date", "DEXCAUS"} <= set(observations.columns):
            raise ValueError("FRED response is missing DEXCAUS exchange-rate data")
        rates = pd.Series(
            pd.to_numeric(observations["DEXCAUS"], errors="coerce").to_numpy(),
            index=pd.to_datetime(observations["observation_date"], errors="raise"),
            dtype="float64",
        ).dropna()
        if rates.empty:
            raise ValueError("FRED returned no CAD/USD observations")
        _FX_RATES = rates.sort_index()
    return _FX_RATES


def _rate_window_start(row, period_table):
    end = pd.Timestamp(row["period_end"])
    period_type = row["period_type"]
    is_ytd = row["metric"].endswith("_ytd")
    prior = period_table.loc[period_table["period_end"] < end]

    if is_ytd or period_type == "FY":
        prior_fy = prior.loc[prior["period_type"].eq("FY"), "period_end"]
        if not prior_fy.empty:
            return prior_fy.max() + pd.Timedelta(days=1)
        return end - pd.DateOffset(years=1) + pd.Timedelta(days=1)

    previous_type = {"Q2": "Q1", "Q3": "Q2"}.get(period_type)
    if period_type == "Q1":
        prior_fy = prior.loc[prior["period_type"].eq("FY"), "period_end"]
        if not prior_fy.empty:
            return prior_fy.max() + pd.Timedelta(days=1)
    elif previous_type:
        previous_quarters = prior.loc[
            prior["period_type"].eq(previous_type), "period_end"
        ]
        if not previous_quarters.empty:
            return previous_quarters.max() + pd.Timedelta(days=1)

    return end - pd.DateOffset(months=3) + pd.Timedelta(days=1)


def _apply_usd_conversion(facts, currency_override=None):
    facts = facts.copy()
    facts["currency"] = pd.Series("N/A", index=facts.index, dtype="string")
    facts["fx_rate"] = float("nan")
    monetary = facts["metric"].isin(CURRENCY_METRICS)
    currency_codes = facts["unit"].map(_currency_code) if "unit" in facts else pd.Series(
        None, index=facts.index, dtype="object"
    )
    unknown_units = facts["unit"].astype("string").str.casefold().isin(
        {"mixed", "unit unavailable"}
    ) if "unit" in facts else pd.Series(False, index=facts.index)
    if (monetary & unknown_units).any():
        raise ValueError(
            "Currency units are mixed or unavailable for core monetary facts; "
            "re-extract the affected filings to preserve per-row units."
        )

    missing_currency = monetary & currency_codes.isna()
    if currency_override:
        currency_codes.loc[missing_currency] = currency_override.upper()
    facts.loc[monetary, "currency"] = currency_codes.loc[monetary].fillna("UNKNOWN")
    unknown_count = int((monetary & facts["currency"].eq("UNKNOWN")).sum())
    if unknown_count:
        print(
            f"Warning: {unknown_count} monetary facts have no currency metadata "
            "and were left in reported units; specify --currency for a legacy "
            "company with a known reporting currency."
        )

    unsupported = monetary & ~facts["currency"].isin({"USD", "CAD", "UNKNOWN"})
    if unsupported.any():
        currencies = sorted(facts.loc[unsupported, "currency"].unique().tolist())
        print(
            "Warning: USD conversion is unavailable for reporting currencies "
            f"{currencies}; those facts remain in reported units."
        )

    cad = monetary & facts["currency"].eq("CAD")
    if cad.any():
        period_table = facts[["period_end", "period_type"]].drop_duplicates().copy()
        period_table["period_end"] = pd.to_datetime(
            period_table["period_end"], errors="raise"
        )
        starts = facts.loc[cad].apply(
            _rate_window_start, axis=1, period_table=period_table
        )
        ends = pd.to_datetime(facts.loc[cad, "period_end"])
        rates = _load_cad_per_usd_rates()
        converted = []
        applied_rates = []
        for index, (start, end) in zip(facts.index[cad], zip(starts, ends)):
            if facts.at[index, "statement"] == "balance_sheet":
                available = rates.loc[rates.index <= end]
                if available.empty or (end - available.index[-1]).days > 7:
                    raise ValueError(
                        f"No recent CAD/USD rate is available for balance-sheet "
                        f"date {end.date()}."
                    )
                rate = available.iloc[-1]
            else:
                period_rates = rates.loc[(rates.index >= start) & (rates.index <= end)]
                if period_rates.empty:
                    raise ValueError(
                        f"No CAD/USD rates are available for flow period "
                        f"{start.date()} through {end.date()}."
                    )
                rate = period_rates.mean()
            converted.append(facts.at[index, "value"] / rate)
            applied_rates.append(rate)
        facts.loc[cad, "value"] = converted
        facts.loc[cad, "currency"] = "USD"
        facts.loc[cad, "fx_rate"] = applied_rates

    return facts


def _resolve_collision_group(key, group):
    if len(group) == 1:
        return group

    concepts = group["concept"].tolist()
    if len(set(concepts)) != len(concepts):
        raise ValueError(
            "Conflicting values were found for the same concept in one "
            f"filing: {key}"
        )

    parent_concepts = group["parent_concept"].tolist()
    parents = {parent for parent in parent_concepts if pd.notna(parent)}
    aggregate_positions = [
        position
        for position, concept in enumerate(concepts)
        if pd.notna(concept) and concept in parents
    ]
    if len(aggregate_positions) == 1:
        return group.iloc[[aggregate_positions[0]]]
    if len(aggregate_positions) > 1:
        raise ValueError(
            "Multiple aggregate concepts found for the same core metric "
            f"in one filing: {key}"
        )

    metric = key[-1]
    if metric.endswith("_ytd"):
        metric = metric[:-4]
    if metric in ADDITIVE_METRICS:
        row = group.iloc[[0]].copy()
        row.loc[:, "value"] = sum(group["value"].tolist())
        return row

    if len(set(group["value"].tolist())) == 1:
        return group.iloc[[0]]

    detail_columns = [
        column
        for column in ("concept", "label", "value")
        if column in group.columns
    ]
    raise ValueError(
        "Cannot safely resolve conflicting facts for "
        f"{key}: {group[detail_columns].to_dict(orient='records')}"
    )


def _read_core_parquet(path):
    available_columns = pq.read_schema(path).names
    columns = [
        column for column in available_columns if column in CORE_DATA_COLUMNS
    ]
    return pd.read_parquet(path, columns=columns)


def _prepare_core_facts(df):
    required = {"period_end", "statement", "standard_concept", "value"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Parquet data is missing required columns: {sorted(missing)}")

    df = _consolidated_rows(df)
    df["period_end"] = pd.to_datetime(df["period_end"], errors="coerce").dt.strftime(
        "%Y-%m-%d"
    )
    df["fiscal_period"] = (
        df["fiscal_period"].astype("string").str.strip().str.upper()
        if "fiscal_period" in df.columns
        else pd.Series(pd.NA, index=df.index, dtype="string")
    )
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df["filing_date_sort"] = pd.to_datetime(
        df["filing_date"], errors="coerce"
    ) if "filing_date" in df.columns else pd.NaT

    filing_key = (
        "accession_number"
        if "accession_number" in df.columns
        else "filing_date_sort"
    )
    filing_periods, date_periods = _resolve_period_types(
        df[df["statement"] == "income_statement"]
    )

    facts = []
    for statement, concept_map in CORE_METRICS.items():
        selected = df.loc[
            (df["statement"] == statement)
            & df["standard_concept"].isin(concept_map)
            & df["period_end"].notna()
            & df["value"].notna()
        ].copy()
        if "form" in selected.columns:
            is_quarterly_annual_comparison = (
                selected["form"].astype("string").str.upper().eq("10-Q")
                & selected["fiscal_period"].eq("FY")
            )
            selected = selected.loc[~is_quarterly_annual_comparison].copy()
        if selected.empty:
            continue

        selected["metric"] = selected["standard_concept"].map(concept_map)
        if statement == "income_statement":
            selected = selected[
                selected["fiscal_period"].isin(set(PERIOD_ORDER) | {"YTD"})
            ].copy()
            is_ytd = selected["fiscal_period"].eq("YTD")
            selected.loc[is_ytd, "metric"] += "_ytd"
        elif statement == "cash_flow":
            selected = selected[
                selected["fiscal_period"].isin(set(PERIOD_ORDER) | {"YTD"})
            ].copy()
            is_ytd = selected["fiscal_period"].eq("YTD")
            selected.loc[is_ytd, "metric"] += "_ytd"

        if selected.empty:
            continue

        selected["period_type"] = selected["fiscal_period"]
        if statement == "balance_sheet":
            is_generic_quarter = selected["period_type"].eq("Q")
            selected.loc[is_generic_quarter, "period_type"] = _map_period_types(
                selected.loc[is_generic_quarter],
                filing_key,
                filing_periods,
                date_periods,
            )
        elif statement in ("income_statement", "cash_flow"):
            is_ytd = selected["fiscal_period"].eq("YTD")
            selected.loc[is_ytd, "period_type"] = _map_period_types(
                selected.loc[is_ytd],
                filing_key,
                filing_periods,
                date_periods,
            )

        selected["period_type"] = (
            selected["period_type"]
            .fillna(selected["fiscal_period"])
            .fillna("UNKNOWN")
        )
        facts.append(selected)

    if not facts:
        raise ValueError(
            "No consolidated core financial metrics were found in the Parquet files."
        )

    facts = pd.concat(facts, ignore_index=True)
    filing_key = (
        "accession_number"
        if "accession_number" in facts.columns
        else "filing_date_sort"
    )
    duplicate_key = [
        filing_key,
        "period_end",
        "period_type",
        "metric",
    ]
    retained_columns = [
        column
        for column in (
            filing_key,
            "period_end",
            "period_type",
            "metric",
            "value",
            "concept",
            "parent_concept",
            "label",
            "filing_date",
            "filing_date_sort",
            "statement",
            "unit",
        )
        if column in facts.columns
    ]
    facts = facts[retained_columns]
    for column in facts.select_dtypes(include="string").columns:
        facts[column] = facts[column].astype(object)
    facts = _resolve_filing_collisions(facts, duplicate_key)

    facts = facts.sort_values(
        ["period_end", "period_type", "metric", "filing_date_sort"],
        ascending=[True, True, True, False],
        kind="stable",
    )
    return facts.drop_duplicates(
        ["period_end", "period_type", "metric"], keep="first"
    )


def _add_derived_metrics(df):
    for suffix in ("", "_ytd"):
        revenue = f"revenue{suffix}"
        cost_of_goods_sold = f"cost_of_goods_sold{suffix}"
        gross_profit = f"gross_profit{suffix}"
        if revenue in df.columns and cost_of_goods_sold in df.columns:
            if gross_profit not in df.columns:
                df[gross_profit] = float("nan")
            df[gross_profit] = df[gross_profit].fillna(
                df[revenue] - df[cost_of_goods_sold].abs()
            )

    if {"current_assets", "current_liabilities"} <= set(df.columns):
        df["working_capital"] = df["current_assets"] - df["current_liabilities"]
        denominator = df["current_liabilities"].where(
            df["current_liabilities"].ne(0)
        )
        df["current_ratio"] = df["current_assets"] / denominator

    if {"operating_cash_flow", "capital_expenditures"} <= set(df.columns):
        df["free_cash_flow"] = df["operating_cash_flow"] - df[
            "capital_expenditures"
        ].abs()
    if {"operating_cash_flow_ytd", "capital_expenditures_ytd"} <= set(df.columns):
        df["free_cash_flow_ytd"] = df["operating_cash_flow_ytd"] - df[
            "capital_expenditures_ytd"
        ].abs()

    for suffix in ("", "_ytd"):
        revenue = f"revenue{suffix}"
        for source, target in (
            ("gross_profit", "gross_margin"),
            ("operating_income", "operating_margin"),
            ("net_income", "net_margin"),
        ):
            numerator = f"{source}{suffix}"
            if numerator in df.columns and revenue in df.columns:
                denominator = df[revenue].where(df[revenue].ne(0))
                df[f"{target}{suffix}"] = df[numerator] / denominator

        cash_flow = f"free_cash_flow{suffix}"
        if cash_flow in df.columns and revenue in df.columns:
            denominator = df[revenue].where(df[revenue].ne(0))
            df[f"free_cash_flow_margin{suffix}"] = df[cash_flow] / denominator

    return df


def export_combined_csv(
    input_dir=STOCKS_DIR / "files" / "320193",
    output_dir=STOCKS_DIR / "readable",
    currency=None,
):
    input_dir = Path(input_dir)
    output_dir = Path(output_dir)
    parquet_files = sorted(input_dir.glob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(f"No parquet files found in {input_dir}")

    df = pd.concat(
        [_read_core_parquet(path) for path in parquet_files],
        ignore_index=True,
    )
    if "cik" not in df.columns or not df["cik"].notna().any():
        raise ValueError(f"No CIK metadata found in parquet files in {input_dir}")
    ciks = df["cik"].dropna().astype("string").str.strip().unique()
    if len(ciks) != 1 or not ciks[0].isdigit():
        raise ValueError(f"Expected one numeric CIK in {input_dir}, found: {ciks}")
    identifier = str(int(ciks[0])).zfill(10)

    facts = _apply_usd_conversion(_prepare_core_facts(df), currency)
    period_keys = ["period_end", "period_type"]
    facts["cik"] = identifier
    pivoted = facts.pivot(
        index=["cik"] + period_keys,
        columns="metric",
        values="value",
    ).reset_index()
    pivoted.columns.name = None

    monetary_facts = facts.loc[facts["metric"].isin(CURRENCY_METRICS)]
    period_currency = (
        monetary_facts
        .groupby(["period_end", "period_type"])["currency"]
        .agg(lambda values: (
            values.iloc[0] if values.nunique() == 1 else "MIXED"
        ))
        .rename("currency")
    )
    rate_groups = {
        "fx_rate_flow_cad_per_usd": (
            monetary_facts["statement"].ne("balance_sheet")
            & ~monetary_facts["metric"].str.endswith("_ytd")
        ),
        "fx_rate_ytd_cad_per_usd": (
            monetary_facts["statement"].ne("balance_sheet")
            & monetary_facts["metric"].str.endswith("_ytd")
        ),
        "fx_rate_balance_sheet_cad_per_usd": (
            monetary_facts["statement"].eq("balance_sheet")
        ),
    }
    rate_metadata = []
    for column, mask in rate_groups.items():
        rate_metadata.append(
            monetary_facts.loc[mask]
            .groupby(["period_end", "period_type"])["fx_rate"]
            .agg(
                lambda values: (
                    values.dropna().iloc[0]
                    if values.dropna().nunique() == 1
                    else float("nan")
                )
            )
            .rename(column)
        )
    period_metadata = pd.concat([period_currency, *rate_metadata], axis=1).reset_index()
    pivoted = pivoted.merge(
        period_metadata, on=["period_end", "period_type"], how="left"
    )

    latest_filing = (
        facts.sort_values("filing_date_sort", ascending=False, kind="stable")
        .drop_duplicates(["cik"] + period_keys, keep="first")
    )
    metadata = latest_filing[["cik"] + period_keys].copy()
    if "filing_date" in latest_filing.columns:
        metadata["latest_filing_date"] = latest_filing["filing_date"].astype(
            "string"
        )
    pivoted = pivoted.merge(metadata, on=["cik"] + period_keys, how="left")
    pivoted = _add_derived_metrics(pivoted)

    derived_columns = [
        "working_capital",
        "current_ratio",
        "free_cash_flow",
        "free_cash_flow_ytd",
        "gross_margin",
        "gross_margin_ytd",
        "operating_margin",
        "operating_margin_ytd",
        "net_margin",
        "net_margin_ytd",
        "free_cash_flow_margin",
        "free_cash_flow_margin_ytd",
    ]
    metric_columns = [
        column
        for metric in METRIC_ORDER
        for column in (metric, f"{metric}_ytd")
        if column in pivoted.columns
    ]
    columns = (
        ["cik"]
        + period_keys
        + (["latest_filing_date"] if "latest_filing_date" in pivoted.columns else [])
        + (["currency"] if "currency" in pivoted.columns else [])
        + [
            column
            for column in (
                "fx_rate_flow_cad_per_usd",
                "fx_rate_ytd_cad_per_usd",
                "fx_rate_balance_sheet_cad_per_usd",
            )
            if column in pivoted.columns
        ]
        + metric_columns
        + [column for column in derived_columns if column in pivoted.columns]
    )
    pivoted = pivoted[columns].sort_values(
        ["period_end", "period_type"], ascending=[False, True], kind="stable"
    )

    output_dir.mkdir(parents=True, exist_ok=True)
    csv_path = output_dir / f"{identifier}_core_financials.csv"
    pivoted.to_csv(csv_path, index=False)
    print(f"Created core financials CSV ({len(pivoted)} periods): {csv_path}")


def load_completed_ciks(checkpoint_file=CHECKPOINT_FILE):
    checkpoint_file = Path(checkpoint_file)
    if not checkpoint_file.is_file():
        raise FileNotFoundError(f"Completed CIK checkpoint not found: {checkpoint_file}")

    ciks = []
    with checkpoint_file.open(encoding="utf-8") as checkpoint:
        for line_number, line in enumerate(checkpoint, start=1):
            entry = line.strip()
            if not entry:
                continue
            cik = entry.split(",", 1)[0].strip()
            if not cik.isdigit() or int(cik) == 0:
                raise ValueError(
                    f"Invalid CIK on line {line_number} of {checkpoint_file}: {entry!r}"
                )
            ciks.append(str(int(cik)))
    return list(dict.fromkeys(ciks))


def export_completed_ciks(
    files_dir=FILES_DIR,
    checkpoint_file=CHECKPOINT_FILE,
    output_dir=STOCKS_DIR / "readable",
    max_workers=8,
):
    files_dir = Path(files_dir)
    if max_workers < 1:
        raise ValueError("max_workers must be at least 1")
    ciks = load_completed_ciks(checkpoint_file)
    if not ciks:
        raise ValueError(f"No CIKs found in completed checkpoint: {checkpoint_file}")

    available = []
    skipped = 0
    for cik in ciks:
        input_dir = files_dir / cik
        if not input_dir.is_dir():
            print(f"Skipping CIK {cik}: folder not found ({input_dir})")
            skipped += 1
            continue
        if not any(input_dir.glob("*.parquet")):
            print(f"Skipping CIK {cik}: no Parquet files in {input_dir}")
            skipped += 1
            continue
        available.append((cik, input_dir))

    failures = []
    exported = 0
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(export_combined_csv, input_dir, output_dir): cik
            for cik, input_dir in available
        }
        for future in as_completed(futures):
            cik = futures[future]
            try:
                future.result()
            except Exception as error:
                failures.append((cik, error))
                print(f"Failed CIK {cik}: {error}")
            else:
                exported += 1
            processed = exported + len(failures)
            if processed % 100 == 0 or processed == len(available):
                print(f"Progress: {processed}/{len(available)} CIKs processed")

    print(
        f"Finished completed CIK export: {exported} exported, "
        f"{len(failures)} failed, {skipped} skipped, {len(ciks)} listed."
    )
    if failures:
        examples = "; ".join(
            f"{cik}: {error}" for cik, error in failures[:5]
        )
        raise RuntimeError(
            f"{len(failures)} completed CIK export(s) failed. First failures: "
            f"{examples}"
        )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Export core financial metrics from company Parquet files."
    )
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--cik", help="Company CIK (default: 320193)")
    selection.add_argument(
        "--all",
        action="store_true",
        help="Export every CIK listed in completed_cik.txt that has Parquet files.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Concurrent company exports in --all mode (default: 8).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=STOCKS_DIR / "readable",
        help="Directory for the generated CSV.",
    )
    parser.add_argument(
        "--currency",
        choices=("USD", "CAD"),
        help=(
            "Reporting currency for legacy Parquet facts with no unit metadata. "
            "Newer extractions use their recorded units automatically."
        ),
    )
    args = parser.parse_args()
    if args.all:
        if args.workers < 1:
            parser.error("--workers must be at least 1")
        if args.currency:
            parser.error("--currency cannot be used with --all; legacy companies "
                         "may report in different currencies.")
        export_completed_ciks(
            output_dir=args.output_dir,
            max_workers=args.workers,
        )
    else:
        cik = args.cik or "320193"
        if not cik.isdigit() or int(cik) == 0:
            parser.error("--cik must be a non-zero numeric CIK")
        input_dir = FILES_DIR / str(int(cik))
        export_combined_csv(input_dir, args.output_dir, args.currency)
