"""
Clean dirty_store_transactions.csv and load it into PostgreSQL.

    RustFS (S3)  s3://dataops-bronze/raw/dirty_store_transactions.csv
        -> pandas cleaning
        -> PostgreSQL traindb.public.clean_data_transactions  (full load)

Runs inside the spark_client container (started by Airflow's SSHOperator).
All connection settings come from environment variables, see `Config`.
"""
import io
import logging
import os
import sys
from dataclasses import dataclass

import pandas as pd

log = logging.getLogger("clean_transactions")

MONEY_COLS = ["mrp", "cp", "discount", "sp"]
KEY_COLS = ["store_id", "store_location", "product_category", "product_id", "date"]
OUTPUT_COLS = [
    "store_id", "store_location", "product_category", "product_id",
    "mrp", "cp", "discount", "sp", "date",
]


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
@dataclass
class Config:
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_bucket: str
    s3_key: str
    pg_host: str
    pg_port: int
    pg_db: str
    pg_user: str
    pg_password: str
    pg_schema: str
    pg_table: str

    @classmethod
    def from_env(cls) -> "Config":
        def env(name, default=None):
            value = os.getenv(name, default)
            if value in (None, ""):
                raise SystemExit(f"Missing required environment variable: {name}")
            return value

        return cls(
            s3_endpoint=env("RUSTFS_ENDPOINT", "http://rustfs:9000"),
            s3_access_key=env("RUSTFS_ACCESS_KEY"),
            s3_secret_key=env("RUSTFS_SECRET_KEY"),
            s3_bucket=env("SOURCE_BUCKET", "dataops-bronze"),
            s3_key=env("SOURCE_KEY", "raw/dirty_store_transactions.csv"),
            pg_host=env("PG_HOST", "postgres"),
            pg_port=int(env("PG_PORT", "5432")),
            pg_db=env("PG_DB", "traindb"),
            pg_user=env("PG_USER"),
            pg_password=env("PG_PASSWORD"),
            pg_schema=env("PG_SCHEMA", "public"),
            pg_table=env("PG_TABLE", "clean_data_transactions"),
        )


# --------------------------------------------------------------------------- #
# Extract
# --------------------------------------------------------------------------- #
def read_from_rustfs(cfg: Config) -> pd.DataFrame:
    import boto3
    from botocore.config import Config as BotoConfig

    s3 = boto3.client(
        "s3",
        endpoint_url=cfg.s3_endpoint,
        aws_access_key_id=cfg.s3_access_key,
        aws_secret_access_key=cfg.s3_secret_key,
        region_name="us-east-1",
        config=BotoConfig(s3={"addressing_style": "path"}),
    )
    obj = s3.get_object(Bucket=cfg.s3_bucket, Key=cfg.s3_key)
    # Read everything as text first; types are fixed during cleaning.
    df = pd.read_csv(io.BytesIO(obj["Body"].read()), dtype=str, keep_default_na=False)
    log.info("Read %d rows from s3://%s/%s", len(df), cfg.s3_bucket, cfg.s3_key)
    return df


# --------------------------------------------------------------------------- #
# Transform
# --------------------------------------------------------------------------- #
def _to_money(series: pd.Series) -> pd.Series:
    """'$1,234.50' / ' 12 ' / 'abc' -> 1234.5 / 12.0 / NaN"""
    cleaned = series.str.replace(r"[^0-9.\-]", "", regex=True)
    return pd.to_numeric(cleaned, errors="coerce")


def clean(raw: pd.DataFrame) -> pd.DataFrame:
    df = raw.copy()
    steps = {"input": len(df)}

    # 1. Column names: STORE_ID -> store_id, Date -> date
    df.columns = [c.strip().lower() for c in df.columns]

    # 2. Trim whitespace, turn empty / placeholder strings into real missing values
    for col in df.columns:
        df[col] = df[col].astype("string").str.strip()
    df = df.replace({"": pd.NA, "nan": pd.NA, "NaN": pd.NA, "null": pd.NA,
                     "NULL": pd.NA, "None": pd.NA, "?": pd.NA})

    # 3. Text columns: remove noise characters
    #    'New York(' / 'Miami*' / 'New York"' -> 'New York' / 'Miami'
    df["store_location"] = (
        df["store_location"]
        .str.replace(r"[^A-Za-z ]", "", regex=True)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
        .str.title()
    )
    df["store_id"] = df["store_id"].str.upper().str.replace(r"[^A-Z0-9]", "", regex=True)
    df["product_category"] = (
        df["product_category"].str.replace(r"[^A-Za-z ]", "", regex=True).str.strip().str.title()
    )
    #    '72619323C' / '52503356^' -> '72619323' / '52503356'
    #    (every 8-digit id appears with only one suffix, so dropping it merges nothing)
    df["product_id"] = df["product_id"].str.replace(r"\D", "", regex=True)
    for col in ["store_location", "store_id", "product_category", "product_id"]:
        df[col] = df[col].replace("", pd.NA)

    # 4. Types: money -> float, date -> date
    for col in MONEY_COLS:
        df[col] = _to_money(df[col])
    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date

    # 5. Missing values
    #    a) derive a missing price from the other two: sp = mrp - discount
    df["sp"] = df["sp"].fillna(df["mrp"] - df["discount"])
    df["discount"] = df["discount"].fillna(df["mrp"] - df["sp"])
    df["mrp"] = df["mrp"].fillna(df["sp"] + df["discount"])
    #    b) store_location is fixed per store_id: fill it from the store's other rows
    location_by_store = (
        df.dropna(subset=["store_location"])
        .groupby("store_id")["store_location"]
        .agg(lambda s: s.mode().iat[0])
    )
    df["store_location"] = df["store_location"].fillna(df["store_id"].map(location_by_store))
    #    c) rows still missing a key field or a price cannot be trusted: drop them
    df = df.dropna(subset=KEY_COLS + MONEY_COLS)
    steps["after_missing"] = len(df)

    # 6. Business rules: no negative prices, discount/cost not above MRP,
    #    selling price consistent with MRP - discount
    valid = (
        (df[MONEY_COLS] >= 0).all(axis=1)
        & (df["discount"] <= df["mrp"])
        & (df["cp"] <= df["mrp"])
        & ((df["mrp"] - df["discount"] - df["sp"]).abs() < 0.01)
    )
    df = df[valid]
    steps["after_rules"] = len(df)

    # 7. Duplicates (checked after cleaning, so 'New York(' and 'New York' rows match)
    df = df.drop_duplicates(subset=OUTPUT_COLS)
    steps["after_duplicates"] = len(df)

    df[MONEY_COLS] = df[MONEY_COLS].round(2)
    df = df[OUTPUT_COLS].sort_values(OUTPUT_COLS).reset_index(drop=True)

    for col in ["store_id", "store_location", "product_category", "product_id"]:
        df[col] = df[col].astype(str)

    log.info("Row counts per step: %s", steps)
    return df


# --------------------------------------------------------------------------- #
# Load
# --------------------------------------------------------------------------- #
def write_to_postgres(df: pd.DataFrame, cfg: Config) -> None:
    from sqlalchemy import Date, Numeric, String, create_engine, text
    from sqlalchemy.engine import URL

    url = URL.create(
        "postgresql+psycopg2",
        username=cfg.pg_user, password=cfg.pg_password,
        host=cfg.pg_host, port=cfg.pg_port, database=cfg.pg_db,
    )
    engine = create_engine(url)
    dtypes = {
        "store_id": String(20),
        "store_location": String(50),
        "product_category": String(50),
        "product_id": String(20),
        "mrp": Numeric(10, 2),
        "cp": Numeric(10, 2),
        "discount": Numeric(10, 2),
        "sp": Numeric(10, 2),
        "date": Date(),
    }
    # Full load in one transaction: replace the table, then verify the count.
    with engine.begin() as conn:
        df.to_sql(
            cfg.pg_table, conn, schema=cfg.pg_schema, if_exists="replace",
            index=False, dtype=dtypes, method="multi", chunksize=1000,
        )
        count = conn.execute(
            text(f'SELECT COUNT(*) FROM "{cfg.pg_schema}"."{cfg.pg_table}"')
        ).scalar_one()
    engine.dispose()
    log.info("Loaded %d rows into %s.%s.%s", count, cfg.pg_db, cfg.pg_schema, cfg.pg_table)
    if count != len(df):
        raise RuntimeError(f"Row count mismatch: wrote {len(df)}, table has {count}")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        stream=sys.stdout)
    cfg = Config.from_env()
    raw = read_from_rustfs(cfg)
    cleaned = clean(raw)
    if cleaned.empty:
        raise RuntimeError("Cleaning produced 0 rows; refusing to overwrite the table.")
    write_to_postgres(cleaned, cfg)
    return 0


if __name__ == "__main__":
    sys.exit(main())
