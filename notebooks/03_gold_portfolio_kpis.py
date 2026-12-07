from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = DatabricksSession.builder.profile("DEFAULT").serverless().getOrCreate()

CATALOG_SCHEMA = "workspace.default"
SILVER_APPLICANTS = f"{CATALOG_SCHEMA}.silver_credit_applicants"
GOLD_RISK_SUMMARY = f"{CATALOG_SCHEMA}.gold_risk_tier_summary"
GOLD_SEGMENT_PERF = f"{CATALOG_SCHEMA}.gold_segment_performance"
GOLD_WATCHLIST = f"{CATALOG_SCHEMA}.gold_high_risk_watchlist"

df_silver = spark.table(SILVER_APPLICANTS)
ASSUMED_LGD = 0.45  # Standard 45% Basel Loss Given Default benchmark for unsecured retail credit

# 1. Gold Table 1: Executive Portfolio Risk Summary (EAD & Expected Loss)
df_gold_summary = (
    df_silver.groupBy("risk_tier")
    .agg(
        F.count("*").alias("total_applicants"),
        F.sum("target_default").alias("defaulted_applicants"),
        F.round(F.avg("target_default") * 100, 2).alias("observed_default_rate_pct"),
        F.round(F.sum("amt_credit") / 1e6, 2).alias("total_exposure_M"),
        F.round(F.sum(F.when(F.col("target_default") == 1, F.col("amt_credit")).otherwise(0.0)) / 1e6, 2).alias(
            "realized_default_exposure_M"
        ),
        F.round((F.sum("amt_credit") * F.avg("target_default") * F.lit(ASSUMED_LGD)) / 1e6, 2).alias(
            "expected_credit_loss_M"
        ),
        F.round(F.avg("annuity_to_income_ratio") * 100, 2).alias("avg_dti_pct"),
        F.round(F.avg("credit_to_income_ratio"), 2).alias("avg_credit_to_income"),
        F.round(F.avg("ext_source_mean"), 4).alias("avg_bureau_score"),
        F.round(F.avg("bureau_inquiries_12m"), 2).alias("avg_inquiries_12m"),
    )
    .withColumn("_gold_updated_at", F.current_timestamp())
    .orderBy(F.desc("observed_default_rate_pct"))
)

df_gold_summary.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_RISK_SUMMARY)

# 2. Gold Table 2: Segment Performance (Income Type x Education x Age Band)
df_gold_segment = (
    df_silver.groupBy("NAME_INCOME_TYPE", "NAME_EDUCATION_TYPE", "age_band")
    .agg(
        F.count("*").alias("applicants"),
        F.round(F.avg("target_default") * 100, 2).alias("default_rate_pct"),
        F.round(F.sum("amt_credit") / 1e6, 2).alias("total_exposure_M"),
        F.round(F.avg("amt_income"), 0).alias("avg_annual_income"),
        F.round(F.avg("annuity_to_income_ratio") * 100, 2).alias("avg_dti_pct"),
        F.round(F.avg("ext_source_mean"), 4).alias("avg_bureau_score"),
    )
    .filter(F.col("applicants") >= 50)
    .withColumn("_gold_updated_at", F.current_timestamp())
    .orderBy(F.desc("default_rate_pct"))
)

df_gold_segment.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_SEGMENT_PERF)

# 3. Gold Table 3: High-Risk Underwriting Watchlist
df_gold_watchlist = (
    df_silver.filter(F.col("risk_tier") == "Critical Risk")
    .withColumn(
        "primary_risk_driver",
        F.when((F.col("ext_source_mean") < 0.30) & (F.col("annuity_to_income_ratio") > 0.45), "Dual: Low Bureau + High DTI")
        .when(F.col("ext_source_mean") < 0.30, "Low External Bureau Score (<0.30)")
        .otherwise("High Debt-to-Income (>45%)"),
    )
    .select(
        "SK_ID_CURR",
        "risk_tier",
        "primary_risk_driver",
        "target_default",
        "amt_credit",
        "amt_income",
        "annuity_to_income_ratio",
        "credit_to_income_ratio",
        "ext_source_mean",
        "bureau_inquiries_12m",
        "NAME_INCOME_TYPE",
        "occupation_clean",
        "age_years",
    )
    .orderBy(F.desc("amt_credit"))
    .limit(5000)
)

df_gold_watchlist.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_WATCHLIST)

print("Gold tables created successfully!")
df_gold_summary.select(
    "risk_tier",
    "total_applicants",
    "observed_default_rate_pct",
    "total_exposure_M",
    "realized_default_exposure_M",
    "expected_credit_loss_M",
    "avg_dti_pct",
    "avg_bureau_score",
).show()

print("Top 5 Highest-Default Borrower Segments:")
df_gold_segment.select(
    "NAME_INCOME_TYPE", "NAME_EDUCATION_TYPE", "age_band", "applicants", "default_rate_pct", "total_exposure_M"
).show(5, truncate=False)