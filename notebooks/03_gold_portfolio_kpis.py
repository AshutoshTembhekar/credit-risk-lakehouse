from databricks.connect import DatabricksSession
from pyspark.sql import Window, functions as F

spark = DatabricksSession.builder.profile("DEFAULT").serverless().getOrCreate()

CATALOG_SCHEMA = "workspace.default"
SILVER_TRAIN = f"{CATALOG_SCHEMA}.silver_credit_applicants"
SILVER_TEST = f"{CATALOG_SCHEMA}.silver_credit_test_applicants"

GOLD_RISK_SUMMARY = f"{CATALOG_SCHEMA}.gold_risk_tier_summary"
GOLD_SEGMENT_PERF = f"{CATALOG_SCHEMA}.gold_segment_performance"
GOLD_WATCHLIST = f"{CATALOG_SCHEMA}.gold_high_risk_watchlist"
GOLD_COHORT_STABILITY = f"{CATALOG_SCHEMA}.gold_cohort_stability"
GOLD_TEST_BENCHMARK = f"{CATALOG_SCHEMA}.gold_test_distribution_benchmark"
GOLD_MACRO_STRESS = f"{CATALOG_SCHEMA}.gold_macro_stress_scenarios"

df_train = spark.table(SILVER_TRAIN)
df_test = spark.table(SILVER_TEST)
ASSUMED_LGD = 0.45  # Standard 45% Basel unsecured retail Loss Given Default assumption

# 1. Gold Table 1: Executive Portfolio Risk Summary (Borrower-Level Sum of EAD_i * PD_i * LGD_i)
df_gold_summary = (
    df_train.groupBy("risk_tier")
    .agg(
        F.count("*").alias("total_applicants"),
        F.sum("target_default").alias("defaulted_applicants"),
        F.round(F.avg("target_default") * 100, 2).alias("observed_default_rate_pct"),
        F.round(F.avg("calibrated_pd") * 100, 2).alias("calibrated_pd_pct"),
        F.round(F.sum("amt_credit") / 1e6, 2).alias("total_exposure_M"),
        F.round(F.sum(F.when(F.col("target_default") == 1, F.col("amt_credit")).otherwise(0.0)) / 1e6, 2).alias(
            "realized_default_exposure_M"
        ),
        F.round(F.sum("borrower_ecl_45_lgd") / 1e6, 2).alias("expected_credit_loss_M"),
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
    df_train.groupBy("NAME_INCOME_TYPE", "NAME_EDUCATION_TYPE", "age_band")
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
    df_train.filter(F.col("risk_tier") == "Critical Risk")
    .withColumn(
        "primary_risk_driver",
        F.when((F.col("ext_source_mean") < 0.30) & (F.col("annuity_to_income_ratio") > 0.45), "Dual: Low Bureau + High DTI")
        .when(F.col("ext_source_mean") < 0.30, "Low External Bureau Score (<0.30)")
        .otherwise("High Debt-to-Income (>45%)"),
    )
    .select(
        "SK_ID_CURR",
        "cohort_partition",
        "risk_tier",
        "primary_risk_driver",
        "target_default",
        "calibrated_pd",
        "borrower_ecl_45_lgd",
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


def add_score_bin(df):
    return df.withColumn(
        "score_bin",
        F.when(F.col("ext_source_mean").isNull(), "MISSING")
        .when(F.col("ext_source_mean") < 0.30, "B1_LT_0.30")
        .when(F.col("ext_source_mean") < 0.45, "B2_0.30_0.45")
        .when(F.col("ext_source_mean") < 0.60, "B3_0.45_0.60")
        .otherwise("B4_GTE_0.60"),
    )


# 4. Gold Table 4: Synthetic Cohort Stability Segmentation (Cohort-01 to Cohort-08)
df_binned = add_score_bin(df_train)
w_cohort = Window.partitionBy("cohort_partition")
df_dist = (
    df_binned.groupBy("cohort_partition", "score_bin")
    .agg(F.count("*").alias("bin_count"))
    .withColumn("cohort_total", F.sum("bin_count").over(w_cohort))
    .withColumn("actual_pct", F.greatest(F.col("bin_count") / F.col("cohort_total"), F.lit(1e-6)))
)

df_baseline_dist = (
    df_dist.filter(F.col("cohort_partition") == "Cohort-01")
    .select(F.col("score_bin"), F.col("actual_pct").alias("expected_pct"))
)

df_psi = (
    df_dist.join(df_baseline_dist, on="score_bin", how="inner")
    .withColumn("bin_psi", (F.col("actual_pct") - F.col("expected_pct")) * F.log(F.col("actual_pct") / F.col("expected_pct")))
    .groupBy("cohort_partition")
    .agg(F.round(F.sum("bin_psi"), 5).alias("bureau_score_psi"))
)

df_cohort_rates = df_train.groupBy("cohort_partition").agg(
    F.count("*").alias("applicants"),
    F.round(F.avg("target_default") * 100, 2).alias("overall_default_rate_pct"),
    F.round(F.avg(F.when(F.col("risk_tier") == "Critical Risk", F.col("target_default"))) * 100, 2).alias("critical_pd_pct"),
    F.round(F.avg(F.when(F.col("risk_tier") == "High Risk", F.col("target_default"))) * 100, 2).alias("high_pd_pct"),
    F.round(F.avg(F.when(F.col("risk_tier") == "Medium Risk", F.col("target_default"))) * 100, 2).alias("medium_pd_pct"),
    F.round(F.avg(F.when(F.col("risk_tier") == "Low Risk", F.col("target_default"))) * 100, 2).alias("low_pd_pct"),
)

df_gold_cohort = (
    df_cohort_rates.join(df_psi, on="cohort_partition", how="inner")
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
    .orderBy("cohort_partition")
)

df_gold_cohort.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_COHORT_STABILITY)

# 5. Gold Table 5: Out-of-Sample Test Population Benchmark (Train vs. Unlabeled Test)
train_total = df_train.count()
test_total = df_test.count()

df_train_bins = (
    add_score_bin(df_train)
    .groupBy("score_bin")
    .agg((F.count("*") / F.lit(train_total)).alias("train_bin_pct"))
)
df_test_bins = (
    add_score_bin(df_test)
    .groupBy("score_bin")
    .agg((F.count("*") / F.lit(test_total)).alias("test_bin_pct"))
)
train_vs_test_psi = (
    df_train_bins.join(df_test_bins, on="score_bin", how="inner")
    .withColumn(
        "bin_psi",
        (F.col("test_bin_pct") - F.col("train_bin_pct")) * F.log(F.col("test_bin_pct") / F.col("train_bin_pct")),
    )
    .agg(F.round(F.sum("bin_psi"), 5).alias("psi"))
    .collect()[0]["psi"]
)

df_train_tiers = df_train.groupBy("risk_tier").agg(
    F.count("*").alias("train_applicants"),
    F.round((F.count("*") / F.lit(train_total)) * 100, 2).alias("train_share_pct"),
    F.round(F.sum("amt_credit") / 1e6, 2).alias("train_exposure_M"),
    F.round(F.sum("borrower_ecl_45_lgd") / 1e6, 2).alias("train_ecl_M"),
)

df_test_tiers = df_test.groupBy("risk_tier").agg(
    F.count("*").alias("test_applicants"),
    F.round((F.count("*") / F.lit(test_total)) * 100, 2).alias("test_share_pct"),
    F.round(F.sum("amt_credit") / 1e6, 2).alias("test_exposure_M"),
    F.round(F.sum("borrower_ecl_45_lgd") / 1e6, 2).alias("test_projected_ecl_M"),
)

df_gold_test_bench = (
    df_train_tiers.join(df_test_tiers, on="risk_tier", how="inner")
    .withColumn("share_delta_pp", F.round(F.col("test_share_pct") - F.col("train_share_pct"), 2))
    .withColumn("train_vs_test_bureau_psi", F.lit(float(train_vs_test_psi)))
    .withColumn("_gold_updated_at", F.current_timestamp())
    .orderBy(F.desc("train_share_pct"))
)

df_gold_test_bench.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_TEST_BENCHMARK)

# 6. Gold Table 6: Macroeconomic Stress Testing (Borrower-Level Sum of EAD_i * Stressed_PD_i * LGD_i)
scenarios = [
    ("Baseline (Current Cycle)", 1.00, 0.45),
    ("Moderate Downturn (+25% PD, 55% LGD)", 1.25, 0.55),
    ("Severe Recession (+60% PD, 65% LGD)", 1.60, 0.65),
]

stress_frames = []
for scenario_name, pd_mult, lgd_val in scenarios:
    df_scen = (
        df_train.withColumn("stressed_pd_i", F.least(F.col("calibrated_pd") * F.lit(pd_mult), F.lit(1.0)))
        .withColumn("stressed_ecl_i", F.col("amt_credit") * F.col("stressed_pd_i") * F.lit(lgd_val))
        .groupBy("risk_tier")
        .agg(
            F.count("*").alias("applicants"),
            F.round(F.sum("amt_credit") / 1e6, 2).alias("total_exposure_M"),
            F.round(F.avg("stressed_pd_i") * 100, 2).alias("stressed_pd_pct"),
            F.round(F.sum("stressed_ecl_i") / 1e6, 2).alias("stressed_ecl_M"),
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
    .select(
        "scenario",
        "risk_tier",
        "applicants",
        "total_exposure_M",
        "pd_multiplier",
        "assumed_lgd_pct",
        "stressed_pd_pct",
        "stressed_ecl_M",
        "_gold_updated_at",
    )
)

df_gold_stress.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_MACRO_STRESS)

print("All 6 Gold tables created successfully!\n")
print("=== 1. Risk Tier Summary (Borrower-Level ECL) ===")
df_gold_summary.select(
    "risk_tier", "total_applicants", "observed_default_rate_pct", "calibrated_pd_pct", "total_exposure_M", "expected_credit_loss_M"
).show(truncate=False)

print("=== 2. Out-of-Sample Test vs. Train Distribution Benchmark ===")
df_gold_test_bench.select(
    "risk_tier", "train_applicants", "train_share_pct", "test_applicants", "test_share_pct", "share_delta_pp", "test_projected_ecl_M", "train_vs_test_bureau_psi"
).show(truncate=False)

print("=== 3. Synthetic Cohort Stability Segmentation (Cohort-01 to Cohort-08) ===")
df_gold_cohort.select(
    "cohort_partition", "applicants", "critical_pd_pct", "high_pd_pct", "medium_pd_pct", "low_pd_pct", "bureau_score_psi", "is_monotonic_gradient"
).show(10, truncate=False)

print("=== 4. Macroeconomic Stress Testing Summary (Borrower-Level ECL Totals) ===")
df_gold_stress.groupBy("scenario", "pd_multiplier", "assumed_lgd_pct").agg(
    F.round(F.sum("total_exposure_M"), 2).alias("portfolio_ead_M"),
    F.round(F.sum("stressed_ecl_M"), 2).alias("portfolio_ecl_M"),
).orderBy("pd_multiplier").show(truncate=False)