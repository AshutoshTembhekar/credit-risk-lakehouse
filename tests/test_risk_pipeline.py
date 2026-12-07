import pytest
from databricks.connect import DatabricksSession
from pyspark.sql import functions as F


@pytest.fixture(scope="session")
def spark():
    return DatabricksSession.builder.profile("DEFAULT").serverless().getOrCreate()


def test_silver_row_count_and_uniqueness(spark):
    df = spark.table("workspace.default.silver_credit_applicants")
    total_rows = df.count()
    distinct_ids = df.select("SK_ID_CURR").distinct().count()
    assert total_rows == 171202
    assert total_rows == distinct_ids


def test_days_employed_anomaly_cleaned(spark):
    df = spark.table("workspace.default.silver_credit_applicants")
    remaining_sentinels = df.filter(F.col("days_employed_clean") == 365243).count()
    assert remaining_sentinels == 0


def test_risk_tiers_monotonic_default_rate(spark):
    df = spark.table("workspace.default.gold_risk_tier_summary")
    rates = {row["risk_tier"]: row["observed_default_rate_pct"] for row in df.collect()}
    assert set(rates.keys()) == {"Critical Risk", "High Risk", "Medium Risk", "Low Risk"}
    assert rates["Critical Risk"] > rates["High Risk"] > rates["Medium Risk"] > rates["Low Risk"]


def test_gold_watchlist_integrity(spark):
    df = spark.table("workspace.default.gold_high_risk_watchlist")
    assert df.count() == 5000
    non_critical = df.filter(F.col("risk_tier") != "Critical Risk").count()
    assert non_critical == 0


def test_vintage_psi_and_monotonic_stability(spark):
    df = spark.table("workspace.default.gold_vintage_stability")
    rows = df.collect()
    assert len(rows) == 8
    assert all(row["bureau_score_psi"] < 0.10 for row in rows)
    assert all(row["is_monotonic_gradient"] is True for row in rows)


def test_macro_stress_ecl_escalation(spark):
    df = spark.table("workspace.default.gold_macro_stress_scenarios")
    totals = {
        row["pd_multiplier"]: row["total_ecl"]
        for row in df.groupBy("pd_multiplier").agg(F.sum("stressed_ecl_M").alias("total_ecl")).collect()
    }
    assert totals[1.0] < totals[1.25] < totals[1.6]