"""
NairaWatch - Load Step 3
Loads validated clean data from Parquet -> PostgreSQL
Uses UPSERT so re-runs don't create duplicates
"""
import glob
import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession
from config import (
    POSTGRES_HOST,
    POSTGRES_PORT,
    POSTGRES_DB,
    POSTGRES_USER,
    POSTGRES_PASSWORD
)

BASE_DIR = Path(__file__).resolve().parent.parent
CLEAN_DIR = BASE_DIR / "data" / "processed"
TABLE_NAME = "naira_rates"
# Change this if your table is named differently

def get_spark():
    return SparkSession.builder \
        .appName("Load FX Rates") \
        .config("spark.jars.packages",
     "org.postgresql:postgresql:42.7.3") \
        .getOrCreate()


def get_jdbc_url():
    return f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

def get_jdbc_properties():
    return {
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
        "driver": "org.postgresql.Driver"
    }

def create_table_if_not_exists():
    """
    Creates table with UNIQUE constraint for UPSERT.
    Run this once, or let Spark create it on first load.
    """
    import psycopg2

    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )
    cur = conn.cursor()

    create_sql = f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
        id SERIAL PRIMARY KEY,
        base_currency VARCHAR(10) NOT NULL,
        rate_date DATE NOT NULL,
        ngn_rate DOUBLE PRECISION NOT NULL,
        eur_rate DOUBLE PRECISION,
        gbp_rate DOUBLE PRECISION,
        pair VARCHAR(20),
        naira_per_dollar DOUBLE PRECISION,
        dollar_per_naira DOUBLE PRECISION,
        fetched_at TIMESTAMP,
        transformed_at TIMESTAMP,
        source VARCHAR(50),
        loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(base_currency, rate_date)
    );
    """
    cur.execute(create_sql)
    conn.commit()
    cur.close()
    conn.close()
    print(f"✅ Table '{TABLE_NAME}' ready")

def load_file(spark, parquet_file):
    print(f"\nLoading: {parquet_file}")

    df = spark.read.parquet(parquet_file)
    row_count = df.count()
    print(f"Rows to load: {row_count}")

    if row_count == 0:
        print("⚠️ Skipping - empty file")
        return

    # Show sample before load
    df.show(5)

    # --- METHOD 1: Simple Append (easiest, for beginners) ---
    # Use this if you don't care about duplicates yet
    # df.write \
    #     .jdbc(url=get_jdbc_url(), table=TABLE_NAME, mode="append", properties=get_jdbc_properties())

    # --- METHOD 2: UPSERT via Temp Table (best for NairaWatch) ---
    # This prevents duplicates on re-runs
    # Step 1: Write to temp table
    temp_table = f"{TABLE_NAME}_temp"
    df.write \
        .jdbc(url=get_jdbc_url(), table=temp_table, mode="overwrite", properties=get_jdbc_properties())

    # Step 2: UPSERT from temp -> main using SQL
    import psycopg2
    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )
    cur = conn.cursor()

    upsert_query = """
    INSERT INTO naira_rates (
    base_currency, rate_date, ngn_rate, eur_rate, gbp_rate,
    pair, naira_per_dollar, dollar_per_naira, fetched_at
    )
    SELECT
        base_currency,
        rate_date,
        MAX(CASE WHEN currency = 'NGN' THEN rate END) AS ngn_rate,
        MAX(CASE WHEN currency = 'NGN' THEN rate END)
        / NULLIF(MAX(CASE WHEN currency = 'EUR' THEN rate END), 0) AS eur_rate,
        MAX(CASE WHEN currency = 'NGN' THEN rate END)
        / NULLIF(MAX(CASE WHEN currency = 'GBP' THEN rate END), 0) AS gbp_rate,
        base_currency || '/NGN' AS pair,
        MAX(CASE WHEN currency = 'NGN' THEN rate END) AS naira_per_dollar,
        1.0 / NULLIF(MAX(CASE WHEN currency = 'NGN' THEN rate END), 0) AS dollar_per_naira,
        MAX(transformed_at) AS fetched_at
    FROM naira_rates_temp
    GROUP BY base_currency, rate_date
    ON CONFLICT (base_currency, rate_date) DO 
    UPDATE SET
        ngn_rate = EXCLUDED.ngn_rate,
        eur_rate = EXCLUDED.eur_rate,
        gbp_rate = EXCLUDED.gbp_rate,
        pair = EXCLUDED.pair,
        naira_per_dollar = 
    EXCLUDED.naira_per_dollar,
        dollar_per_naira = 
    EXCLUDED.dollar_per_naira,
        fetched_at = EXCLUDED.fetched_at;
    """
    cur.execute(upsert_query)
    conn.commit()
    print(f"Upserted into naira_rates from {parquet_file}")

def main():
    # 1. Make sure table exists
    create_table_if_not_exists()

    spark = get_spark()

    clean_files = glob.glob(f"{CLEAN_DIR}/*.parquet")
    if not clean_files:
        print("❌ No clean files found. Run transform.py + validate.py first.")
        sys.exit(1)

    # 2. Load each file
    for file in clean_files:
        try:
            load_file(spark, file)
        except Exception as e:
            print(f"❌ Failed to load {file}: {e}")
            sys.exit(1)

    spark.stop()
    print("\n✅ OVERALL: LOAD COMPLETE - All data in PostgreSQL")

if __name__ == "__main__":
    main()