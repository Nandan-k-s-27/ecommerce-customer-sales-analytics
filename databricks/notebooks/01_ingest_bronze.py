# Databricks notebook source
# ==========================================
# E-COMMERCE DATA PIPELINE
# BRONZE INGESTION
# ==========================================

LANDING_PATH = "/Volumes/ecommerce_catalog/bronze/landing/"

BRONZE_SCHEMA = "ecommerce_catalog.bronze"

ENTITIES = [
    "orders",
    "order_items",
    "customers",
    "payments",
    "products"
]

print("Bronze ingestion configuration initialized.")
print(f"Landing path: {LANDING_PATH}")
print(f"Target schema: {BRONZE_SCHEMA}")
print(f"Entities: {ENTITIES}")

# COMMAND ----------

for entity in ENTITIES:

    folder_path = f"{LANDING_PATH}{entity}/"

    print(f"\nChecking {entity}...")

    files = dbutils.fs.ls(folder_path)

    for file in files:
        print(f"File: {file.name}")
        print(f"Size: {file.size:,} bytes")

# COMMAND ----------

for entity in ENTITIES:

    folder_path = f"{LANDING_PATH}{entity}/"

    files = dbutils.fs.ls(folder_path)

    csv_file = next(
        f.path for f in files
        if f.name.lower().endswith(".csv")
    )

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(csv_file)
    )

    print(f"\nEntity: {entity}")
    print("Columns:", df.columns)

    display(df.limit(5))

# COMMAND ----------

from pyspark.sql.functions import (
    current_timestamp,
    col
)

# Source configuration
LANDING_PATH = "/Volumes/ecommerce_catalog/bronze/landing/"

# Auto Loader metadata locations
AUTOLOADER_BASE = "/Volumes/ecommerce_catalog/bronze/landing/_autoloader/"

SCHEMA_PATH = AUTOLOADER_BASE + "schemas/"
CHECKPOINT_PATH = AUTOLOADER_BASE + "checkpoints/"

BRONZE_CATALOG = "ecommerce_catalog"
BRONZE_SCHEMA = "bronze"

ENTITIES = [
    "orders",
    "order_items",
    "customers",
    "payments",
    "products"
]

print("Auto Loader configuration initialized.")

# COMMAND ----------

dbutils.fs.mkdirs(SCHEMA_PATH)
dbutils.fs.mkdirs(CHECKPOINT_PATH)

for entity in ENTITIES:
    dbutils.fs.mkdirs(f"{SCHEMA_PATH}{entity}/")
    dbutils.fs.mkdirs(f"{CHECKPOINT_PATH}{entity}/")

print("Schema and checkpoint directories created.")

# COMMAND ----------

def ingest_to_bronze(entity):

    source_path = f"{LANDING_PATH}{entity}/"

    schema_location = f"{SCHEMA_PATH}{entity}/"

    checkpoint_location = f"{CHECKPOINT_PATH}{entity}/"

    target_table = (
        f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.bronze_{entity}"
    )

    print(f"Starting ingestion: {entity}")

    # Read CSV using Auto Loader
    df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.inferColumnTypes", "false")
        .option("header", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .load(source_path)
    )

    # Add audit columns
    df = (
        df
        .withColumn("_ingest_timestamp", current_timestamp())
        .withColumn("_source_filename", col("_metadata.file_path"))
    )

    # Write into Bronze Delta table
    query = (
        df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_location)
        .trigger(availableNow=True)
        .toTable(target_table)
    )

    query.awaitTermination()

    print(f"Completed ingestion: {entity}")
    print(f"Target table: {target_table}")

# COMMAND ----------

ingest_to_bronze("orders")

# COMMAND ----------

# Ingest remaining Bronze datasets

remaining_entities = [
    "order_items",
    "customers",
    "payments",
    "products"
]

for entity in remaining_entities:
    ingest_to_bronze(entity)

print("\nAll remaining Bronze ingestion completed.")

# COMMAND ----------

# Idempotency test - rerun existing ingestion

for entity in ENTITIES:
    print(f"\nReprocessing: {entity}")
    ingest_to_bronze(entity)

print("\nIdempotency test execution completed.")

# COMMAND ----------


import uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F

LOG_TABLE = "ecommerce_catalog.ops.pipeline_run_log"


def ingest_to_bronze(entity):

    run_id = str(uuid.uuid4())

    source_path = f"{LANDING_PATH}{entity}/"
    schema_location = f"{SCHEMA_PATH}{entity}/"
    checkpoint_location = f"{CHECKPOINT_PATH}{entity}/"

    target_table = (
        f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.bronze_{entity}"
    )

    start_ts = datetime.now(timezone.utc).replace(tzinfo=None)

    rows_read = 0
    rows_written = 0
    status = "RUNNING"
    error_message = None

    try:
        print(f"Starting ingestion: {entity}")

        # Capture Bronze count before ingestion
        before_count = spark.table(target_table).count()

        # Read source using Auto Loader
        df = (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.schemaLocation", schema_location)
            .option("cloudFiles.inferColumnTypes", "false")
            .option("header", "true")
            .option("rescuedDataColumn", "_rescued_data")
            .load(source_path)
        )

        # Add audit columns
        df = (
            df
            .withColumn("_ingest_timestamp", F.current_timestamp())
            .withColumn(
                "_source_filename",
                F.col("_metadata.file_path")
            )
        )

        # Append new records into Bronze
        query = (
            df.writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", checkpoint_location)
            .trigger(availableNow=True)
            .toTable(target_table)
        )

        query.awaitTermination()

        # Capture Bronze count after ingestion
        after_count = spark.table(target_table).count()

        # Calculate actual appended records
        rows_written = after_count - before_count

        # All input records are written in this append-only pipeline
        rows_read = rows_written

        status = "SUCCESS"

        print(f"Completed ingestion: {entity}")
        print(f"Rows read: {rows_read}")
        print(f"Rows written: {rows_written}")

    except Exception as e:

        status = "FAILED"
        error_message = str(e)[:4000]

        print(f"Ingestion failed: {entity}")
        print(error_message)

    finally:

        end_ts = datetime.now(timezone.utc).replace(tzinfo=None)

        log_data = [(
            run_id,
            entity,
            status,
            rows_read,
            rows_written,
            start_ts,
            end_ts,
            error_message
        )]

        log_schema = """
            run_id STRING,
            entity STRING,
            status STRING,
            rows_read LONG,
            rows_written LONG,
            start_ts TIMESTAMP,
            end_ts TIMESTAMP,
            error_message STRING
        """

        log_df = spark.createDataFrame(
            log_data,
            schema=log_schema
        )

        (
            log_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(LOG_TABLE)
        )

        print(f"Pipeline log recorded: {status}")
        print(f"Run ID: {run_id}")

    if status == "FAILED":
        raise RuntimeError(
            f"Bronze ingestion failed for {entity}: {error_message}"
        )

    return run_id


# COMMAND ----------

run_id = ingest_to_bronze("orders")
print("Validation Run ID:", run_id)

# COMMAND ----------

source_file = LANDING_PATH + "orders/olist_orders_dataset.csv"
test_file = LANDING_PATH + "orders/olist_orders_incremental_test.csv"

dbutils.fs.cp(source_file, test_file)

print("Incremental test file created.")

# COMMAND ----------

ingest_to_bronze("orders")

# COMMAND ----------

test_file = (
    LANDING_PATH +
    "orders/olist_orders_incremental_test.csv"
)

files = dbutils.fs.ls(LANDING_PATH + "orders/")

for file in files:
    print(file.name, file.size)

# COMMAND ----------

dbutils.fs.rm(
    LANDING_PATH + "orders/olist_orders_incremental_test.csv"
)

print("Temporary test file removed.")

# COMMAND ----------

display(dbutils.fs.ls(SCHEMA_PATH + "orders/"))

# COMMAND ----------

from pyspark.sql import functions as F

source_path = LANDING_PATH + "orders/"

df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", SCHEMA_PATH + "orders/")
    .option("cloudFiles.inferColumnTypes", "false")
    .option("header", "true")
    .option("rescuedDataColumn", "_rescued_data")
    .load(source_path)
)

df = (
    df.withColumn("_ingest_timestamp", F.current_timestamp())
      .withColumn("_source_filename", F.col("_metadata.file_path"))
)

query = (
    df.writeStream
    .format("noop")
    .option("checkpointLocation", CHECKPOINT_PATH + "orders_diagnostic/")
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

print("Diagnostic completed.")
print(query.lastProgress)

# COMMAND ----------

from pyspark.sql import functions as F

source_path = LANDING_PATH + "orders/"
test_filename = "olist_orders_incremental_test.csv"

diagnostic_schema = (
    "/Volumes/ecommerce_catalog/bronze/landing/"
    "_autoloader/diagnostic_schemas/orders/"
)

diagnostic_checkpoint = (
    "/Volumes/ecommerce_catalog/bronze/landing/"
    "_autoloader/diagnostic_checkpoints/orders_test/"
)

dbutils.fs.mkdirs(diagnostic_schema)
dbutils.fs.mkdirs(diagnostic_checkpoint)

before_count = spark.table(
    "ecommerce_catalog.bronze.bronze_orders"
).count()

df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", diagnostic_schema)
    .option("cloudFiles.inferColumnTypes", "false")
    .option("header", "true")
    .option("rescuedDataColumn", "_rescued_data")
    .load(source_path)
)

df = (
    df.withColumn("_ingest_timestamp", F.current_timestamp())
      .withColumn("_source_filename", F.col("_metadata.file_path"))
)

# Only allow the incremental test file into Bronze
df = df.filter(
    F.col("_source_filename").endswith(test_filename)
)

query = (
    df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", diagnostic_checkpoint)
    .trigger(availableNow=True)
    .toTable("ecommerce_catalog.bronze.bronze_orders")
)

query.awaitTermination()

after_count = spark.table(
    "ecommerce_catalog.bronze.bronze_orders"
).count()

print("Before count:", before_count)
print("After count:", after_count)
print("Rows appended:", after_count - before_count)

# COMMAND ----------

dbutils.fs.rm(
    LANDING_PATH + "orders/olist_orders_incremental_test.csv"
)

# COMMAND ----------

source_file = LANDING_PATH + "orders/olist_orders_dataset.csv"

test_file = (
    LANDING_PATH
    + "orders/olist_orders_incremental_validation_02.csv"
)

dbutils.fs.cp(source_file, test_file)

print("New validation file created.")

# COMMAND ----------

run_id = ingest_to_bronze("orders")
print("Run ID:", run_id)

# COMMAND ----------

dbutils.fs.rm(
    LANDING_PATH + "orders/olist_orders_incremental_validation_02.csv"
)

# COMMAND ----------

