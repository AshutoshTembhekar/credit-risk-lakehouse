from databricks.connect import DatabricksSession
from pyspark.sql import DataFrame, functions as F

spark = DatabricksSession.builder.profile("DEFAULT").serverless().getOrCreate()

CATALOG_SCHEMA = "workspace.default"
BRONZE_TRAIN = f"{CATALOG_SCHEMA}.bronze_credit_train"
BRONZE_TEST = f"{CATALOG_SCHEMA}.bronze_credit_test"
SILVER_TRAIN = f"{CATALOG_SCHEMA}.silver_credit_applicants"
SILVER_TEST = f"{CATALOG_SCHEMA}.silver_credit_test_applicants"


def engineer_silver_features(df_raw: DataFrame, has_target: bool) -> DataFrame:
    df = df_raw.filter(F.col("SK_ID_CURR").isNotNull()).dropDuplicates(["SK_ID_CURR"])
    if has_target:
        df = df.filter(F.col("TARGET").isNotNull()).withColumn("target_default", F.col("TARGET").cast("int"))
    else:
        df = df.withColumn("target_default", F.lit(None).cast("int"))

    df = (
        df.withColumn("dataset_split", F.lit("train" if has_target else "test"))
        .withColumn("amt_income", F.col("AMT_INCOME_TOTAL").cast("double"))
        .withColumn("amt_credit", F.col("AMT_CREDIT").cast("double"))
        .withColumn("amt_annuity", F.col("AMT_ANNUITY").cast("double"))
        .withColumn(
            "amt_goods_price_clean",
            F.coalesce(F.col("AMT_GOODS_PRICE").cast("double"), F.col("AMT_CREDIT").cast("double")),
        )
        .withColumn("is_employed_anomaly", F.when(F.col("DAYS_EMPLOYED") == 365243, F.lit(1)).otherwise(F.lit(0)))
        .withColumn(
            "days_employed_clean",
            F.when(F.col("DAYS_EMPLOYED") == 365243, F.lit(None).cast("int")).otherwise(F.col("DAYS_EMPLOYED").cast("int")),
        )
        .withColumn("age_years", F.round(F.abs(F.col("DAYS_BIRTH").cast("double")) / 365.25, 1))
        .withColumn("employment_years", F.round(F.abs(F.col("days_employed_clean").cast("double")) / 365.25, 1))
        .withColumn("occupation_clean", F.coalesce(F.col("OCCUPATION_TYPE"), F.lit("Unspecified")))
        # Deterministic hash partition (Home Credit schema omits origination timestamps)
        .withColumn("cohort_idx", F.pmod(F.abs(F.hash(F.col("SK_ID_CURR"))), F.lit(8)) + F.lit(1))
        .withColumn("cohort_partition", F.format_string("Cohort-%02d", F.col("cohort_idx")))
        .drop("cohort_idx")
        .withColumn(
            "credit_to_income_ratio",
            F.when(F.col("amt_income") > 0, F.round(F.col("amt_credit") / F.col("amt_income"), 3)).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "annuity_to_income_ratio",
            F.when(F.col("amt_income") > 0, F.round(F.col("amt_annuity") / F.col("amt_income"), 3)).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "loan_to_value_ratio",
            F.when(F.col("amt_goods_price_clean") > 0, F.round(F.col("amt_credit") / F.col("amt_goods_price_clean"), 3)).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "ext_source_count",
            (
                F.when(F.col("EXT_SOURCE_1").isNotNull(), 1).otherwise(0)
                + F.when(F.col("EXT_SOURCE_2").isNotNull(), 1).otherwise(0)
                + F.when(F.col("EXT_SOURCE_3").isNotNull(), 1).otherwise(0)
            ),
        )
        .withColumn(
            "ext_source_mean",
            F.when(
                F.col("ext_source_count") > 0,
                F.round(
                    (
                        F.coalesce(F.col("EXT_SOURCE_1").cast("double"), F.lit(0.0))
                        + F.coalesce(F.col("EXT_SOURCE_2").cast("double"), F.lit(0.0))
                        + F.coalesce(F.col("EXT_SOURCE_3").cast("double"), F.lit(0.0))
                    )
                    / F.col("ext_source_count").cast("double"),
                    4,
                ),
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "bureau_inquiries_12m",
            (
                F.coalesce(F.col("AMT_REQ_CREDIT_BUREAU_HOUR").cast("int"), F.lit(0))
                + F.coalesce(F.col("AMT_REQ_CREDIT_BUREAU_MON").cast("int"), F.lit(0))
                + F.coalesce(F.col("AMT_REQ_CREDIT_BUREAU_QRT").cast("int"), F.lit(0))
                + F.coalesce(F.col("AMT_REQ_CREDIT_BUREAU_YEAR").cast("int"), F.lit(0))
            ).cast("int"),
        )
        .withColumn(
            "age_band",
            F.when(F.col("age_years") < 25, "18-24")
            .when(F.col("age_years") < 35, "25-34")
            .when(F.col("age_years") < 45, "35-44")
            .when(F.col("age_years") < 55, "45-54")
            .otherwise("55+"),
        )
        .withColumn(
            "risk_tier",
            F.when((F.col("ext_source_mean") < 0.30) | (F.col("annuity_to_income_ratio") > 0.45), "Critical Risk")
            .when((F.col("ext_source_mean") < 0.45) | (F.col("annuity_to_income_ratio") > 0.32), "High Risk")
            .when((F.col("ext_source_mean") < 0.60) | (F.col("annuity_to_income_ratio") > 0.20), "Medium Risk")
            .otherwise("Low Risk"),
        )
    )
    return df


# 1. Process labeled training population & calibrate tier-level empirical PD
df_train_base = engineer_silver_features(spark.table(BRONZE_TRAIN), has_target=True)
df_tier_pd = (
    df_train_base.groupBy("risk_tier")
    .agg(F.round(F.avg("target_default"), 6).alias("calibrated_pd"))
)

df_train_silver = (
    df_train_base.join(df_tier_pd, on="risk_tier", how="inner")
    .withColumn("borrower_ecl_45_lgd", F.round(F.col("amt_credit") * F.col("calibrated_pd") * F.lit(0.45), 2))
    .withColumn("_silver_processed_at", F.current_timestamp())
)

df_train_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TRAIN)

# 2. Process unlabeled out-of-sample test population using frozen train PD calibration
df_test_base = engineer_silver_features(spark.table(BRONZE_TEST), has_target=False)
df_test_silver = (
    df_test_base.join(df_tier_pd, on="risk_tier", how="inner")
    .withColumn("borrower_ecl_45_lgd", F.round(F.col("amt_credit") * F.col("calibrated_pd") * F.lit(0.45), 2))
    .withColumn("_silver_processed_at", F.current_timestamp())
)

df_test_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(SILVER_TEST)

print(f"Silver Train ({SILVER_TRAIN}): {df_train_silver.count():,} rows")
print(f"Silver Test  ({SILVER_TEST}): {df_test_silver.count():,} rows")