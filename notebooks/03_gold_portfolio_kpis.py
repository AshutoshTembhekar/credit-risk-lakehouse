from databricks.connect import DatabricksSession
from pyspark.sql import Window, functions as F

spark = DatabricksSession.builder.profile("DEFAULT").serverless().getOrCreate()

CATALOG_SCHEMA = "workspace.default"
SILVER_APPLICANTS = f"{CATALOG_SCHEMA}.silver_credit_applicants"
GOLD_RISK_SUMMARY = f"{CATALOG_SCHEMA}.gold_risk_tier_summary"
GOLD_SEGMENT_PERF = f"{CATALOG_SCHEMA}.gold_segment_performance"
GOLD_WATCHLIST = f"{CATALOG_SCHEMA}.gold_high_risk_watchlist"
GOLD_VINTAGE_STABILITY = f"{CATALOG_SCHEMA}.gold_vintage_stability"
GOLD_MACRO_STRESS = f"{CATALOG_SCHEMA}.gold_macro_stress_scenarios"

df_silver = spark.table(SILVER_APPLICANTS)

# Ensure origination_vintage exists even if Silver table wasn't refreshed yet
if "origination_vintage" not in df_silver.columns:
    df_silver = (
        df_silver.withColumn("vintage_idx", F.pmod(F.abs(F.hash(F.col("SK_ID_CURR"))), F.lit(8)))
        .withColumn(
            "origination_vintage",
            F.when(F.col("vintage_idx") == 0, "2024-Q4")
            .when(F.col("vintage_idx") == 1, "2025-Q1")
            .when(F.col("vintage_idx") == 2, "2025-Q2")
            .when(F.col("vintage_idx") == 3, "2025-Q3")
            .when(F.col("vintage_idx") == 4, "2025-Q4")
            .when(F.col("vintage_idx") == 5, "2026-Q1")
            .when(F.col("vintage_idx") == 6, "2026-Q2")
            .otherwise("2026-Q3"),
        )
        .drop("vintage_idx")
    )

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
        "origination_vintage",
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

# 4. Gold Table 4: Vintage Backtesting & Population Stability Index (PSI)
df_binned = df_silver.withColumn(
    "score_bin",
    F.when(F.col("ext_source_mean").isNull(), "MISSING")
    .when(F.col("ext_source_mean") < 0.30, "B1_LT_0.30")
    .when(F.col("ext_source_mean") < 0.45, "B2_0.30_0.45")
    .when(F.col("ext_source_mean") < 0.60, "B3_0.45_0.60")
    .otherwise("B4_GTE_0.60"),
)

w_vintage = Window.partitionBy("origination_vintage")
df_dist = (
    df_binned.groupBy("origination_vintage", "score_bin")
    .agg(F.count("*").alias("bin_count"))
    .withColumn("vintage_total", F.sum("bin_count").over(w_vintage))
    .withColumn("actual_pct", F.greatest(F.col("bin_count") / F.col("vintage_total"), F.lit(1e-6)))
)

df_baseline_dist = (
    df_dist.filter(F.col("origination_vintage") == "2024-Q4")
    .select(F.col("score_bin"), F.col("actual_pct").alias("expected_pct"))
)

df_psi = (
    df_dist.join(df_baseline_dist, on="score_bin", how="inner")
    .withColumn("bin_psi", (F.col("actual_pct") - F.col("expected_pct")) * F.log(F.col("actual_pct") / F.col("expected_pct")))
    .groupBy("origination_vintage")
    .agg(F.round(F.sum("bin_psi"), 5).alias("bureau_score_psi"))
)

df_vintage_rates = df_silver.groupBy("origination_vintage").agg(
    F.count("*").alias("applicants"),
    F.round(F.avg("target_default") * 100, 2).alias("overall_default_rate_pct"),
    F.round(F.avg(F.when(F.col("risk_tier") == "Critical Risk", F.col("target_default"))) * 100, 2).alias("critical_pd_pct"),
    F.round(F.avg(F.when(F.col("risk_tier") == "High Risk", F.col("target_default"))) * 100, 2).alias("high_pd_pct"),
    F.round(F.avg(F.when(F.col("risk_tier") == "Medium Risk", F.col("target_default"))) * 100, 2).alias("medium_pd_pct"),
    F.round(F.avg(F.when(F.col("risk_tier") == "Low Risk", F.col("target_default"))) * 100, 2).alias("low_pd_pct"),
)

df_gold_vintage = (
    df_vintage_rates.join(df_psi, on="origination_vintage", how="inner")
    .withColumn(
        "is_monotonic_gradient",
        (F.col("critical_pd_pct") > F.col("high_pd_pct"))
        & (F.col("high_pd_pct") > F.col("medium_pd_pct"))
        & (F.col("medium_pd_pct") > F.col("low_pd_pct")),
    )
    .withColumn(
        "psi_status",
        F.when(F.col("bureau_score_psi") < 0.10, "Stable (<0.10)")
        .when(F.col("bureau_score_psi") < 0.25, "Moderate Shift (0.10-0.25)")
        .otherwise("Significant Drift (>0.25)"),
    )
    .withColumn("_gold_updated_at", F.current_timestamp())
    .orderBy("origination_vintage")
)

df_gold_vintage.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_VINTAGE_STABILITY)

# 5. Gold Table 5: Macroeconomic Stress Testing (Baseline vs. Moderate Downturn vs. Severe Recession)
scenarios = [
    ("Baseline (Current Cycle)", 1.00, 0.45),
    ("Moderate Downturn (+25% PD, 55% LGD)", 1.25, 0.55),
    ("Severe Recession (+60% PD, 65% LGD)", 1.60, 0.65),
]

stress_frames = []
for scenario_name, pd_mult, lgd_val in scenarios:
    df_scen = (
        df_silver.groupBy("risk_tier")
        .agg(
            F.count("*").alias("applicants"),
            F.round(F.sum("amt_credit") / 1e6, 2).alias("total_exposure_M"),
            F.round(F.least(F.avg("target_default") * F.lit(pd_mult) * 100, F.lit(100.0)), 2).alias("stressed_pd_pct"),
            F.round(
                (F.sum("amt_credit") * F.least(F.avg("target_default") * F.lit(pd_mult), F.lit(1.0)) * F.lit(lgd_val)) / 1e6,
                2,
            ).alias("stressed_ecl_M"),
        )
        .withColumn("scenario", F.lit(scenario_name))
        .withColumn("assumed_lgd_pct", F.round(F.lit(lgd_val * 100), 1))
        .withColumn("pd_multiplier", F.lit(pd_mult))
    )
    stress_frames.append(df_scen)

df_gold_stress = (
    stress_frames[0]
    .unionByName(stress_frames[1])
    .unionByName(stress_frames[2])
    .withColumn("_gold_updated_at", F.current_timestamp())
    .select("scenario", "risk_tier", "applicants", "total_exposure_M", "pd_multiplier", "assumed_lgd_pct", "stressed_pd_pct", "stressed_ecl_M", "_gold_updated_at")
)

df_gold_stress.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_MACRO_STRESS)

print("All 5 Gold tables created successfully!\n")
print("=== Vintage Backtest & PSI Drift Table ===")
df_gold_vintage.select(
    "origination_vintage", "applicants", "critical_pd_pct", "high_pd_pct", "medium_pd_pct", "low_pd_pct", "bureau_score_psi", "psi_status", "is_monotonic_gradient"
).show(10, truncate=False)

print("=== Macroeconomic Stress Testing Summary (Portfolio Totals) ===")
df_gold_stress.groupBy("scenario", "pd_multiplier", "assumed_lgd_pct").agg(
    F.round(F.sum("total_exposure_M"), 2).alias("portfolio_ead_M"),
    F.round(F.sum("stressed_ecl_M"), 2).alias("portfolio_ecl_M"),
).orderBy("pd_multiplier").show(truncate=False)