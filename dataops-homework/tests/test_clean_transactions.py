import os
import sys

import boto3
import pandas as pd
import pytest
from moto import mock_aws

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
import clean_transactions as ct  # noqa: E402

HEADER = ["STORE_ID", "STORE_LOCATION", "PRODUCT_CATEGORY", "PRODUCT_ID",
          "MRP", "CP", "DISCOUNT", "SP", "Date"]


def make_df(rows):
    return pd.DataFrame(rows, columns=HEADER, dtype=str)


def test_removes_noise_from_text_columns():
    out = ct.clean(make_df([
        ["YR7220", "New York(", "Furniture", "72619323C", "$15", "$9.75", "$1.5", "$13.5", "2019-11-26"],
        ["YR7221", "Miami*", " Kitchen ", "52503356^", "$71", "$42.6", "$5.68", "$65.32", "2019-11-26"],
    ]))
    assert sorted(out["store_location"]) == ["Miami", "New York"]
    assert sorted(out["product_id"]) == ["52503356", "72619323"]
    assert sorted(out["product_category"]) == ["Furniture", "Kitchen"]


def test_converts_money_and_date_types():
    out = ct.clean(make_df([
        ["YR7220", "New York", "Kitchen", "79411621", "$91", "$58.24", "$3.64", "$87.36", "2019-11-26"],
    ]))
    row = out.iloc[0]
    assert row["mrp"] == 91.0 and row["sp"] == 87.36
    assert str(row["date"]) == "2019-11-26"


def test_drops_duplicates_after_cleaning():
    out = ct.clean(make_df([
        ["YR7220", "New York", "Kitchen", "79411621", "$91", "$58.24", "$3.64", "$87.36", "2019-11-26"],
        ["YR7220", "New York!", "Kitchen", "79411621^", "$91", "$58.24", "$3.64", "$87.36", "2019-11-26"],
        ["YR7220", "New York", "Kitchen", "79411621", "$91", "$58.24", "$3.64", "$87.36", "2019-11-26"],
    ]))
    assert len(out) == 1


def test_fills_derivable_missing_values():
    out = ct.clean(make_df([
        # missing SP -> MRP - DISCOUNT
        ["YR7220", "New York", "Kitchen", "11111111", "$91", "$58.24", "$3.64", "", "2019-11-26"],
        # missing location -> taken from the same store's other rows
        ["YR7220", "", "Fashion", "22222222", "$85", "$51", "$2.55", "$82.45", "2019-11-26"],
    ]))
    assert len(out) == 2
    assert out.loc[out["product_id"] == "11111111", "sp"].iat[0] == 87.36
    assert (out["store_location"] == "New York").all()


def test_drops_rows_that_cannot_be_fixed():
    out = ct.clean(make_df([
        ["YR7220", "New York", "Kitchen", "", "$91", "$58.24", "$3.64", "$87.36", "2019-11-26"],     # no id
        ["YR7220", "New York", "Kitchen", "33333333", "abc", "$58.24", "", "$87.36", "2019-11-26"],  # no price
        ["YR7220", "New York", "Kitchen", "44444444", "$91", "$58.24", "$3.64", "$87.36", "bad"],    # bad date
        ["YR7220", "New York", "Kitchen", "55555555", "$91", "$99", "$3.64", "$87.36", "2019-11-26"],  # cp > mrp
        ["YR7220", "New York", "Kitchen", "66666666", "$91", "$58.24", "$3.64", "$50", "2019-11-26"],  # sp wrong
        ["YR7220", "New York", "Kitchen", "77777777", "$91", "$58.24", "$3.64", "$87.36", "2019-11-26"],  # ok
    ]))
    assert out["product_id"].tolist() == ["77777777"]


@mock_aws
def test_reads_csv_from_object_storage(monkeypatch):
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="dataops-bronze")
    s3.put_object(Bucket="dataops-bronze", Key="raw/dirty_store_transactions.csv",
                  Body=",".join(HEADER) + "\nYR7220,New York(,Kitchen,1,$1,$1,$0,$1,2019-11-26\n")
    cfg = ct.Config(
        s3_endpoint=None, s3_access_key="x", s3_secret_key="x",
        s3_bucket="dataops-bronze", s3_key="raw/dirty_store_transactions.csv",
        pg_host="", pg_port=5432, pg_db="", pg_user="", pg_password="", pg_schema="", pg_table="",
    )
    df = ct.read_from_rustfs(cfg)
    assert df.shape == (1, 9)
    assert df.iloc[0]["STORE_LOCATION"] == "New York("


def test_missing_env_variable_fails_fast(monkeypatch):
    monkeypatch.delenv("RUSTFS_ACCESS_KEY", raising=False)
    with pytest.raises(SystemExit):
        ct.Config.from_env()
