"""
tests/test_transform.py
------------------------
Testes unitários das funções de transformação PySpark.
Usa pytest + pyspark local (sem precisar de AWS).

Instalação:
    pip install pytest pyspark==3.5.0
Execução:
    pytest tests/ -v
"""

import pytest
from datetime import date
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType, IntegerType, StringType, StructField, StructType, TimestampType
)

# Importa as funções a testar (ajuste o path conforme seu PYTHONPATH)
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "glue_jobs"))

from utils.transformations import (
    clean_strings,
    fill_nulls,
    standardize_dates,
    add_audit_columns,
    deduplicate,
)
from utils.data_quality import run_quality_checks


# ── Fixture: SparkSession local ───────────────────────────────────────────────

@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("test-pipeline")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# ── Testes: clean_strings ─────────────────────────────────────────────────────

class TestCleanStrings:
    def test_removes_leading_trailing_spaces(self, spark):
        df = spark.createDataFrame([("  john doe  ", "BRAZIL")], ["name", "country"])
        result = clean_strings(df, cols=["name", "country"])
        row = result.collect()[0]
        assert row["name"] == "John Doe"
        assert row["country"] == "Brazil"

    def test_ignores_missing_columns(self, spark):
        df = spark.createDataFrame([("alice",)], ["name"])
        result = clean_strings(df, cols=["name", "nonexistent"])
        assert result.count() == 1  # sem erro

    def test_handles_null(self, spark):
        df = spark.createDataFrame([(None,)], ["name"])
        result = clean_strings(df, cols=["name"])
        assert result.collect()[0]["name"] is None


# ── Testes: fill_nulls ────────────────────────────────────────────────────────

class TestFillNulls:
    def test_fills_string_nulls(self, spark):
        df = spark.createDataFrame([(None, "Brazil")], ["status", "country"])
        result = fill_nulls(df, str_cols=["status"])
        assert result.collect()[0]["status"] == "unknown"

    def test_fills_numeric_nulls(self, spark):
        schema = StructType([
            StructField("amount", DecimalType(18, 2), True),
        ])
        df = spark.createDataFrame([(None,)], schema)
        result = fill_nulls(df, num_cols=["amount"])
        assert result.collect()[0]["amount"] == 0

    def test_does_not_overwrite_existing_values(self, spark):
        df = spark.createDataFrame([("completed",)], ["status"])
        result = fill_nulls(df, str_cols=["status"])
        assert result.collect()[0]["status"] == "completed"


# ── Testes: standardize_dates ─────────────────────────────────────────────────

class TestStandardizeDates:
    def test_parses_iso_format(self, spark):
        df = spark.createDataFrame([("2024-03-15 10:30:00",)], ["order_date"])
        result = standardize_dates(df, date_cols=["order_date"])
        assert result.schema["order_date"].dataType == TimestampType()
        assert result.collect()[0]["order_date"] is not None

    def test_parses_date_only(self, spark):
        df = spark.createDataFrame([("2024-03-15",)], ["order_date"])
        result = standardize_dates(df, date_cols=["order_date"])
        assert result.collect()[0]["order_date"] is not None

    def test_null_date_stays_null(self, spark):
        df = spark.createDataFrame([(None,)], ["order_date"])
        result = standardize_dates(df, date_cols=["order_date"])
        assert result.collect()[0]["order_date"] is None


# ── Testes: deduplicate ───────────────────────────────────────────────────────

class TestDeduplicate:
    def test_keeps_most_recent_row(self, spark):
        data = [
            ("order-1", "2024-01-10 10:00:00", "PENDING"),
            ("order-1", "2024-01-12 15:00:00", "COMPLETED"),  # mais recente
            ("order-2", "2024-01-11 08:00:00", "PENDING"),
        ]
        df = spark.createDataFrame(data, ["order_id", "updated_at", "status"])
        df = standardize_dates(df, date_cols=["updated_at"])
        result = deduplicate(df, pk_cols=["order_id"], order_col="updated_at")

        assert result.count() == 2
        order1 = result.filter(F.col("order_id") == "order-1").collect()[0]
        assert order1["status"] == "Completed"


# ── Testes: run_quality_checks ────────────────────────────────────────────────

class TestQualityChecks:
    def test_all_pass(self, spark):
        passed, report = run_quality_checks(None, {"check_a": True, "check_b": True})
        assert passed is True
        assert report == {"check_a": True, "check_b": True}

    def test_one_fail(self, spark):
        passed, report = run_quality_checks(None, {"check_a": True, "check_b": False})
        assert passed is False
        assert report["check_b"] is False

    def test_empty_checks(self, spark):
        passed, report = run_quality_checks(None, {})
        assert passed is True
        assert report == {}
