import glob
import os
from pathlib import Path

import pandas as pd

STOCKS_DIR = Path(__file__).resolve().parent


def export_combined_csv(
    input_dir=STOCKS_DIR / "files" / "320193",
    output_dir=STOCKS_DIR / "readable",
):
    os.makedirs(output_dir, exist_ok=True)
    parquet_files = sorted(glob.glob(os.path.join(str(input_dir), "*.parquet")))
    if not parquet_files:
        raise FileNotFoundError(f"No parquet files found in {input_dir}")

    # Load and combine all quarterly and annual parquet files
    df = pd.concat([pd.read_parquet(f) for f in parquet_files], ignore_index=True)
    if "cik" not in df.columns or not df["cik"].notna().any():
        raise ValueError(f"No CIK metadata found in parquet files in {input_dir}")
    ciks = df["cik"].dropna().astype(str).str.strip().unique()
    if len(ciks) != 1 or not ciks[0].isdigit():
        raise ValueError(f"Expected one numeric CIK in {input_dir}, found: {ciks}")
    identifier = str(int(ciks[0])).zfill(10)

    # Filter to primary consolidated lines (exclude dimensional segment breakdowns)
    if "is_breakdown" in df.columns:
        df = df[df["is_breakdown"].isin(["False", "false", "<NA>"]) | df["is_breakdown"].isna()].copy()

    # Sort newest filing first so restated comparative periods and latest labels win
    df["period_end"] = df["period_end"].astype(str)
    if "filing_date" in df.columns:
        df["filing_date"] = df["filing_date"].astype(str)
        df = df.sort_values("filing_date", ascending=False)

    # Exclude 6-month and 9-month YTD rows in 10-Qs so each date holds a single quarter or full year
    if "period_start" in df.columns:
        days = (
            pd.to_datetime(df["period_end"], errors="coerce")
            - pd.to_datetime(df["period_start"], errors="coerce")
        ).dt.days
        is_ytd = (df["statement"] != "balance_sheet") & days.between(140, 330)
        df = df[~is_ytd].copy()

    df["clean_label"] = df["label"].astype(str).str.strip()
    df["row_order"] = range(len(df))

    statement_titles = {
        "income_statement": "Income Statement",
        "balance_sheet": "Balance Sheet",
        "cash_flow": "Cash Flow Statement",
    }

    combined_frames = []
    has_std = "standard_concept" in df.columns
    filing_col = "accession_number" if "accession_number" in df.columns else ("filing_date" if "filing_date" in df.columns else None)

    for stmt_key, stmt_title in statement_titles.items():
        sub = df[df["statement"] == stmt_key].copy()
        if sub.empty:
            continue

        # Identify standard_concepts that map to multiple simultaneous lines in the same filing
        # (e.g., Beginning vs. Ending Cash, or Maturities vs. Sales of Marketable Securities)
        colliding_stds = set()
        if has_std and filing_col:
            valid_std = sub.dropna(subset=["standard_concept"])
            dup_counts = valid_std.groupby([filing_col, "period_end", "standard_concept"]).size()
            colliding_stds = set(dup_counts[dup_counts > 1].index.get_level_values("standard_concept"))

        # Coalesce by standard_concept across 20 years of tag/wording changes unless it collides in a single filing
        def make_merge_key(r):
            std = r["standard_concept"] if has_std else None
            if pd.notna(std) and std not in colliding_stds:
                return f"STD::{std}"
            return f"RAW::{r['concept']}::{r['clean_label'].lower()}"

        sub["merge_key"] = sub.apply(make_merge_key, axis=1)

        # Keep the newest filing's display label, GAAP row order, and standard_concept per merged row
        meta_agg = {"clean_label": "first", "row_order": "min", "concept": "first"}
        if has_std:
            meta_agg["standard_concept"] = "first"
        meta_map = sub.groupby("merge_key", as_index=False).agg(meta_agg)

        # Pivot with period_end dates as column headers (newest filing wins on overlapping comparative dates)
        pivoted = sub.pivot_table(
            index="merge_key",
            columns="period_end",
            values="value",
            aggfunc="first"
        ).reset_index()

        pivoted = pivoted.merge(meta_map, on="merge_key").sort_values("row_order")
        ignore_cols = {"merge_key", "clean_label", "row_order", "concept", "standard_concept"}
        date_cols = sorted([c for c in pivoted.columns if c not in ignore_cols], reverse=True)

        pivoted["Statement"] = stmt_title
        pivoted["Line Item"] = pivoted["clean_label"]

        meta_cols = ["Statement", "Line Item", "standard_concept"] if has_std else ["Statement", "Line Item"]
        display_df = pivoted[meta_cols].copy()

        # Scale dollar values to Millions (keep per-share items unscaled)
        for col in date_cols:
            display_df[col] = pivoted.apply(
                lambda r: r[col] if "PerShare" in str(r["concept"]) else round(r[col] / 1e6, 2) if pd.notna(r[col]) else None,
                axis=1
            )

        combined_frames.append(display_df)

    # Combine all three statements and align all date columns newest -> oldest
    final_df = pd.concat(combined_frames, ignore_index=True)
    meta_cols = ["Statement", "Line Item", "standard_concept"] if has_std else ["Statement", "Line Item"]
    all_date_cols = sorted([c for c in final_df.columns if c not in meta_cols], reverse=True)
    final_df = final_df[meta_cols + all_date_cols]

    csv_path = os.path.join(str(output_dir), f"{identifier}_combined.csv")
    final_df.to_csv(csv_path, index=False)
    print(f"Created combined CSV ({len(final_df)} rows): {csv_path}")

if __name__ == "__main__":
    export_combined_csv(STOCKS_DIR / "files" / "320193")