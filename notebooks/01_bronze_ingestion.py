from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

spark = DatabricksSession.builder.profile("DEFAULT").serverless().getOrCreate()

VOLUME_PATH = "/Volumes/workspace/default/risk_raw"
CATALOG_SCHEMA = "workspace.default"

TABLES = {
    "bronze_credit_train": "train.csv",
    "bronze_credit_test": "test.csv",
}

for table_name, file_name in TABLES.items():
    file_path = f"{VOLUME_PATH}/{file_name}"
    df_raw = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load(file_path)
    )

    df_bronze = (
        df_raw
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit(file_name))
    )

    full_table = f"{CATALOG_SCHEMA}.{table_name}"
    (
        df_bronze.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_table)
    )
    print(f"Loaded {full_table}: {df_bronze.count():,} rows | {len(df_bronze.columns)} columns")
    if table_name == "bronze_credit_train":
        print("Columns:", df_bronze.columns)