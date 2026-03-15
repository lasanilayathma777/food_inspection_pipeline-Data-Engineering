import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, split, explode, to_timestamp,
    trim, upper, count, when, isnan
)
from config import (
    RAW_FILE, PROCESSED_DIR,
    ESTABLISHMENTS_FILE, INSPECTIONS_FILE,
    VIOLATIONS_FILE, FEATURES_FILE, APP_NAME
)

# Logging setup 
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s — %(levelname)s — %(message)s"
)
logger = logging.getLogger(__name__)

def create_spark_session():
    spark = SparkSession.builder \
        .appName(APP_NAME) \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark

def transform():
    logger.info("Starting transformation...")
    spark = create_spark_session()

    # Read raw CSV 
    logger.info("Reading raw CSV from data lake...")
    df = spark.read.csv(
        RAW_FILE,
        header=True,
        inferSchema=True,
        multiLine=True,
        escape='"'
    )
    logger.info(f"Raw data loaded: {df.count()} rows, {len(df.columns)} columns")

    # STEP 1 — DUPLICATE HANDLING
    before = df.count()
    df = df.dropDuplicates(["Inspection ID"])
    after = df.count()
    logger.info(f"Duplicates removed: {before - after} rows dropped")

    # STEP 2 — SPLIT INTO 3 TABLES

    # Table 1: establishments
    logger.info("Creating establishments table...")
    establishments = df.select(
        col("`License #`").alias("license_num"),
        col("`DBA Name`").alias("dba_name"),
        col("`AKA Name`").alias("aka_name"),
        col("`Facility Type`").alias("facility_type"),
        col("Risk").alias("risk"),
        col("Address").alias("address"),
        col("City").alias("city"),
        col("State").alias("state"),
        col("Zip").alias("zip"),
        col("Latitude").alias("latitude"),
        col("Longitude").alias("longitude")
    ).dropDuplicates(["license_num"])

    # Missing value handling — fill nulls
    establishments = establishments \
        .fillna({"aka_name": "N/A"}) \
        .fillna({"facility_type": "Unknown"}) \
        .fillna({"risk": "Unknown"})

    logger.info(f"Establishments table: {establishments.count()} rows")

    # Table 2: inspections 
    logger.info("Creating inspections table...")
    inspections = df.select(
        col("`Inspection ID`").alias("inspection_id"),
        col("`License #`").alias("license_num"),
        col("`Inspection Date`").alias("inspection_date"),
        col("`Inspection Type`").alias("inspection_type"),
        col("Results").alias("results")
    )

    # Data type conversion — date string to timestamp
    inspections = inspections.withColumn(
        "inspection_date",
        to_timestamp(col("inspection_date"), "MM/dd/yyyy hh:mm:ss a")
    )

    # Missing value handling
    inspections = inspections.filter(
        col("results").isNotNull()
    )

    # Standardize results column to uppercase
    inspections = inspections.withColumn(
        "results", upper(trim(col("results")))
    )

    logger.info(f"Inspections table: {inspections.count()} rows")

    # Table 3: violations 
    logger.info("Creating violations table...")
    violations = df.select(
        col("`Inspection ID`").alias("inspection_id"),
        col("Violations").alias("violations_raw")
    ).filter(col("violations_raw").isNotNull())

    # Split violations string into separate rows
    violations = violations.withColumn(
        "violation",
        explode(split(col("violations_raw"), "\\|"))
    ).select(
        col("inspection_id"),
        trim(col("violation")).alias("violation")
    ).filter(col("violation") != "")

    logger.info(f"Violations table: {violations.count()} rows")

    # STEP 3 — DATA AGGREGATION (ML Features)
    logger.info("Creating ML feature table...")

    # Count violations per inspection
    violation_counts = violations.groupBy("inspection_id") \
        .agg(count("violation").alias("violation_count"))

    # Create pass/fail label (1 = Fail, 0 = Pass)
    inspections = inspections.withColumn(
        "fail_label",
        when(col("results").contains("FAIL"), 1).otherwise(0)
    )

    # Join all 3 tables
    ml_features = inspections \
        .join(establishments, on="license_num", how="left") \
        .join(violation_counts, on="inspection_id", how="left") \
        .fillna({"violation_count": 0})

    # Select final ML feature columns
    ml_features = ml_features.select(
        "inspection_id",
        "license_num",
        "inspection_date",
        "inspection_type",
        "facility_type",
        "risk",
        "city",
        "zip",
        "violation_count",
        "fail_label"
    )

    logger.info(f"ML features table: {ml_features.count()} rows")

    # STEP 4 — SAVE TO PROCESSED FOLDER
    logger.info("Saving processed tables...")

    os.makedirs(PROCESSED_DIR, exist_ok=True)

    establishments.toPandas().to_csv(ESTABLISHMENTS_FILE, index=False)
    inspections.toPandas().to_csv(INSPECTIONS_FILE, index=False)
    violations.toPandas().to_csv(VIOLATIONS_FILE, index=False)
    ml_features.toPandas().to_csv(FEATURES_FILE, index=False)

    logger.info("All tables saved to processed folder!")
    logger.info("Transformation complete!")

    spark.stop()
    return True

if __name__ == "__main__":
    transform()
