from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = DatabricksSession.builder.profile("DEFAULT").serverless().getOrCreate()

CATALOG_SCHEMA = "workspace.default"
BRONZE_TRAIN = f"{CATALOG_SCHEMA}.bronze_credit_train"
SILVER_APPLICANTS = f"{CATALOG_SCHEMA}.silver_credit_applicants"

df = spark.table(BRONZE_TRAIN)

# 1. Clean data quality anomalies, standardize fields & assign deterministic origination vintages
df_clean = (
    df.filter(F.col("SK_ID_CURR").isNotNull() & F.col("TARGET").isNotNull())
    .dropDuplicates(["SK_ID_CURR"])
    .withColumn("target_default", F.col("TARGET").cast("int"))
    .withColumn("amt_income", F.col("AMT_INCOME_TOTAL").cast("double"))
    .withColumn("amt_credit", F.col("AMT_CREDIT").cast("double"))
    .withColumn("amt_annuity", F.col("AMT_ANNUITY").cast("double"))
    .withColumn("amt_goods_price_clean", F.coalesce(F.col("AMT_GOODS_PRICE").cast("double"), F.col("AMT_CREDIT").cast("double")))
    .withColumn("is_employed_anomaly", F.when(F.col("DAYS_EMPLOYED") == 365243, F.lit(1)).otherwise(F.lit(0)))
    .withColumn(
        "days_employed_clean",
        F.when(F.col("DAYS_EMPLOYED") == 365243, F.lit(None).cast("int")).otherwise(F.col("DAYS_EMPLOYED").cast("int")),
    )
    .withColumn("age_years", F.round(F.abs(F.col("DAYS_BIRTH").cast("double")) / 365.25, 1))
    .withColumn("employment_years", F.round(F.abs(F.col("days_employed_clean").cast("double")) / 365.25, 1))
    .withColumn("occupation_clean", F.coalesce(F.col("OCCUPATION_TYPE"), F.lit("Unspecified")))
    .withColumn(
        "vintage_idx",
        F.pmod(F.abs(F.hash(F.col("SK_ID_CURR"))), F.lit(8)),
    )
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

# 2. Engineer underwriting & credit risk ratios
df_features = (
    df_clean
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
        "income_per_family_member",
        F.round(F.col("amt_income") / F.greatest(F.coalesce(F.col("CNT_FAM_MEMBERS").cast("double"), F.lit(1.0)), F.lit(1.0)), 2),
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
    .withColumn("_silver_processed_at", F.current_timestamp())
)

(
    df_features.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(SILVER_APPLICANTS)
)

print(f"Silver table {SILVER_APPLICANTS} updated with origination vintages: {df_features.count():,} rows")