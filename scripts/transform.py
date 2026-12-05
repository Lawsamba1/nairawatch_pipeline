# scripts/transform.py
# NairaWatch - Transform (pandas version, no Spark/Java needed)
# Reads raw JSON -> cleans -> writes processed parquet

import os
import glob
import json
import pandas as pd
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
PROCESSED_DIR = os.path.join(BASE_DIR, "data", "processed")
PROCESSED_PARQUET = os.path.join(PROCESSED_DIR, "fx_rates.parquet")

TARGET_CURRENCIES = ["NGN", "USD", "EUR", "GBP", "CAD", "JPY", "CHF", "AUD", "CNY", "INR"]

def transform_file(raw_file_path):
    """Takes one raw JSON file like:
    {"base": "USD", "date": "2026-11-29", "rates": {"NGN": 1550.25, ...}}
    Returns a cleaned DataFrame with one row per currency.
    """
    with open(raw_file_path, "r") as f:
        raw = json.load(f)

    base = raw.get("base") or raw.get("base_code") or "USD"
    rate_date_str = raw.get("date") or raw.get("time_last_update_utc")
    rates = raw.get("rates") or raw.get("conversion_rates") or {}

    if not rates:
    # history format: {"date": "...", "usd": {...rates...}}
     for k, v in raw.items():
        if isinstance(v, dict):
            rates = v
            base = k.upper()
            break

    # 1. Explode rates dict into rows
    rows = []
    for currency, rate in rates.items():
        rows.append({
            "base_currency": base,
            "currency": currency,
            "rate": rate,
            "rate_date": rate_date_str,
        })
    df = pd.DataFrame(rows)

    if df.empty:
        return df

    # 2. Clean
    df["currency"] = df["currency"].astype(str).str.strip().str.upper()
    df["base_currency"] = df["base_currency"].astype(str).str.strip().str.upper()
    df["rate"] = pd.to_numeric(df["rate"], errors="coerce")
    df["rate_date"] = pd.to_datetime(df["rate_date"], errors="coerce").dt.date
    df = df.dropna(subset=["rate", "rate_date"])
    df = df[df["currency"].isin(TARGET_CURRENCIES)]
    df = df.drop_duplicates(subset=['base_currency', 'currency', 'rate_date'], keep='last')


    # 3. Enrich
    # NGN rate: if row IS NGN, its rate is the NGN rate, else look it up
    ngn_rows = df[df["currency"] == "NGN"]
    ngn_rate = float(ngn_rows["rate"].iloc[0]) if not ngn_rows.empty else None
    df["ngn_rate"] = ngn_rate
    df["usd_to_ngn"] = ngn_rate
    df["inverse_rate"] = 1.0 / df["rate"]
    df["rate_change_pct"] = None  # needs previous day, filled in load step
    df["is_weekend"] = False
    df["transformed_at"] = datetime.now()
    df["source"] = "exchangerate_api"

    # Reorder to match original output
    df = df[["base_currency", "currency", "rate", "rate_date",
             "ngn_rate", "usd_to_ngn", "inverse_rate", "rate_change_pct",
             "is_weekend", "transformed_at", "source"]]

    # 4. Validation - filter bad data
    df = df[(df["ngn_rate"] > 0) & (df["ngn_rate"] < 5000)]

    return df

def main():
    raw_files = glob.glob(f"{RAW_DIR}/*.json")
    if not raw_files:
        print("No raw files found. Run extract.py first.")
        return

    all_dfs = []
    for raw_file in raw_files:
        print(f"Transforming {raw_file}...")
        df = transform_file(raw_file)
        if not df.empty:
            all_dfs.append(df)

    if not all_dfs:
        print("No valid data after transform.")
        return

    final_df = pd.concat(all_dfs, ignore_index=True)
    final_df = final_df.drop_duplicates(subset=['base_currency', 'currency', 'rate_date'], keep='last')
    print(f"Total rows: {len(final_df)}")
    final_df.head(10).to_string()
    print(final_df.head(10).to_string())

    # 5. Save as Parquet, partitioned by rate_date
    # 5. Save as Parquet, partitioned by rate_date
    import shutil
    shutil.rmtree(PROCESSED_PARQUET, ignore_errors=True)
    os.makedirs(PROCESSED_DIR, exist_ok=True)
    
    # rate_date as string for partitioning
    final_df["rate_date"] = final_df["rate_date"].astype(str)
    final_df.to_parquet(
        PROCESSED_PARQUET,
        engine="pyarrow",
        partition_cols=["rate_date"],
        index=False
    )
    print(f"Saved to {PROCESSED_PARQUET}")

if __name__ == "__main__":
    main()
