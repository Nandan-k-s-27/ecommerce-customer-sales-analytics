# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Bronze source tables
bronze_tables = {
    "orders": "ecommerce_catalog.bronze.bronze_orders",
    "order_items": "ecommerce_catalog.bronze.bronze_order_items",
    "customers": "ecommerce_catalog.bronze.bronze_customers",
    "payments": "ecommerce_catalog.bronze.bronze_payments",
    "products": "ecommerce_catalog.bronze.bronze_products"
}

# Read Bronze Delta tables
bronze_dfs = {}

for entity, table_name in bronze_tables.items():
    bronze_dfs[entity] = spark.table(table_name)

    print(f"{entity}: {bronze_dfs[entity].count()} rows")

print("Bronze tables loaded successfully.")

# COMMAND ----------

# Inspect schemas of all Bronze tables

for entity, df in bronze_dfs.items():
    print(f"\n{'='*60}")
    print(f"TABLE: {entity.upper()}")
    print(f"{'='*60}")

    df.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

# ==========================================
# SILVER TRANSFORMATION - TYPE CONVERSIONS
# ==========================================

silver_dfs = {}

# 1. ORDERS
orders_df = bronze_dfs["orders"]

silver_dfs["orders"] = (
    orders_df
    .withColumn(
        "order_purchase_timestamp",
        F.to_timestamp("order_purchase_timestamp")
    )
    .withColumn(
        "order_approved_at",
        F.to_timestamp("order_approved_at")
    )
    .withColumn(
        "order_delivered_carrier_date",
        F.to_timestamp("order_delivered_carrier_date")
    )
    .withColumn(
        "order_delivered_customer_date",
        F.to_timestamp("order_delivered_customer_date")
    )
    .withColumn(
        "order_estimated_delivery_date",
        F.to_timestamp("order_estimated_delivery_date")
    )
)

# 2. ORDER ITEMS
items_df = bronze_dfs["order_items"]

silver_dfs["order_items"] = (
    items_df
    .withColumn("order_item_id", F.col("order_item_id").cast("int"))
    .withColumn("price", F.col("price").cast("decimal(10,2)"))
    .withColumn("freight_value", F.col("freight_value").cast("decimal(10,2)"))
    .withColumn("shipping_limit_date", F.to_timestamp("shipping_limit_date"))
)

# 3. CUSTOMERS
customers_df = bronze_dfs["customers"]

silver_dfs["customers"] = (
    customers_df
    .withColumn(
        "customer_city",
        F.initcap(F.trim("customer_city"))
    )
    .withColumn(
        "customer_state",
        F.upper(F.trim("customer_state"))
    )
    .withColumn(
        "customer_zip_code_prefix",
        F.trim("customer_zip_code_prefix")
    )
)

# 4. PAYMENTS
payments_df = bronze_dfs["payments"]

silver_dfs["payments"] = (
    payments_df
    .withColumn("payment_sequential", F.col("payment_sequential").cast("int"))
    .withColumn("payment_installments", F.col("payment_installments").cast("int"))
    .withColumn("payment_value", F.col("payment_value").cast("decimal(10,2)"))
)

# 5. PRODUCTS
products_df = bronze_dfs["products"]

silver_dfs["products"] = (
    products_df
    .withColumn(
        "product_category_name",
        F.when(
            F.col("product_category_name").isNull() |
            (F.trim(F.col("product_category_name")) == ""),
            F.lit("unknown")
        ).otherwise(F.trim(F.col("product_category_name")))
    )
    .withColumn("product_name_lenght", F.col("product_name_lenght").cast("int"))
    .withColumn("product_description_lenght", F.col("product_description_lenght").cast("int"))
    .withColumn("product_photos_qty", F.col("product_photos_qty").cast("int"))
    .withColumn("product_weight_g", F.col("product_weight_g").cast("int"))
    .withColumn("product_length_cm", F.col("product_length_cm").cast("decimal(10,2)"))
    .withColumn("product_height_cm", F.col("product_height_cm").cast("decimal(10,2)"))
    .withColumn("product_width_cm", F.col("product_width_cm").cast("decimal(10,2)"))
)

print("Silver type conversion completed.")

# COMMAND ----------

for entity, df in silver_dfs.items():

    print(f"\n{'='*60}")
    print(f"SILVER SCHEMA: {entity.upper()}")
    print(f"{'='*60}")

    df.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

# ==========================================
# DATA QUALITY PROFILING
# ==========================================

required_columns = {
    "orders": ["order_id", "customer_id"],
    "order_items": ["order_id", "order_item_id", "product_id"],
    "customers": ["customer_id", "customer_unique_id"],
    "payments": ["order_id", "payment_sequential", "payment_type"],
    "products": ["product_id"]
}

# Expected conversion types
cast_types = {
    "orders": {
        "order_purchase_timestamp": "timestamp",
        "order_approved_at": "timestamp",
        "order_delivered_carrier_date": "timestamp",
        "order_delivered_customer_date": "timestamp",
        "order_estimated_delivery_date": "timestamp"
    },
    "order_items": {
        "order_item_id": "int",
        "price": "decimal(10,2)",
        "freight_value": "decimal(10,2)",
        "shipping_limit_date": "timestamp"
    },
    "customers": {},
    "payments": {
        "payment_sequential": "int",
        "payment_installments": "int",
        "payment_value": "decimal(10,2)"
    },
    "products": {
        "product_name_lenght": "int",
        "product_description_lenght": "int",
        "product_photos_qty": "int",
        "product_weight_g": "int",
        "product_length_cm": "decimal(10,2)",
        "product_height_cm": "decimal(10,2)",
        "product_width_cm": "decimal(10,2)"
    }
}

dq_profile = []

for entity in required_columns:

    bronze_df = bronze_dfs[entity]
    silver_df = silver_dfs[entity]

    print(f"\nProfiling: {entity}")

    # Basic metrics
    checks = [
        F.count("*").alias("total_rows")
    ]

    # Required column validation
    for col_name in required_columns[entity]:

        checks.append(
            F.sum(
                F.when(
                    F.col(col_name).isNull() |
                    (F.trim(F.col(col_name).cast("string")) == ""),
                    1
                ).otherwise(0)
            ).alias(f"{col_name}_missing")
        )

    # Rescued data
    checks.append(
        F.sum(
            F.when(
                F.col("_rescued_data").isNotNull() &
                (F.trim(F.col("_rescued_data")) != ""),
                1
            ).otherwise(0)
        ).alias("rescued_rows")
    )

    result = silver_df.agg(*checks).first().asDict()

    # Cast failure checks on original Bronze data
    for col_name, target_type in cast_types[entity].items():

        raw_value = F.trim(F.col(col_name))

        if target_type == "timestamp":
            converted_value = F.to_timestamp(F.col(col_name))
        else:
            converted_value = F.col(col_name).cast(target_type)

        failures = bronze_df.filter(
            F.col(col_name).isNotNull() &
            (raw_value != "") &
            converted_value.isNull()
        ).count()

        result[f"{col_name}_cast_failures"] = failures

    dq_profile.append({
        "entity": entity,
        "metrics": result
    })

# ==========================================
# DISPLAY PROFILE
# ==========================================

for item in dq_profile:

    print("\n" + "=" * 60)
    print(f"DATA QUALITY PROFILE: {item['entity'].upper()}")
    print("=" * 60)

    for metric, value in item["metrics"].items():
        print(f"{metric}: {value}")

# COMMAND ----------

from pyspark.sql import functions as F

# ==========================================
# BUSINESS RULE VALIDATION
# ==========================================

# 1. VALID ORDER STATUSES
valid_order_statuses = [
    "created",
    "approved",
    "invoiced",
    "processing",
    "shipped",
    "delivered",
    "canceled",
    "unavailable"
]

orders = silver_dfs["orders"]
items = silver_dfs["order_items"]
customers = silver_dfs["customers"]
payments = silver_dfs["payments"]
products = silver_dfs["products"]

# ------------------------------------------
# ORDER STATUS VALIDATION
# ------------------------------------------

print("ORDER STATUS DISTRIBUTION")

orders.groupBy(
    F.lower(F.trim("order_status")).alias("order_status")
).count().orderBy("order_status").show(truncate=False)

invalid_status_count = orders.filter(
    ~F.lower(F.trim("order_status")).isin(valid_order_statuses) |
    F.col("order_status").isNull()
).count()

print("Invalid order statuses:", invalid_status_count)


# ------------------------------------------
# PAYMENT TYPE VALIDATION
# ------------------------------------------

valid_payment_types = [
    "credit_card",
    "boleto",
    "voucher",
    "debit_card",
    "not_defined"
]

print("\nPAYMENT TYPE DISTRIBUTION")

payments.groupBy(
    F.lower(F.trim("payment_type")).alias("payment_type")
).count().orderBy("payment_type").show(truncate=False)

invalid_payment_count = payments.filter(
    ~F.lower(F.trim("payment_type")).isin(valid_payment_types) |
    F.col("payment_type").isNull()
).count()

print("Invalid payment types:", invalid_payment_count)


# ------------------------------------------
# NEGATIVE MONETARY VALUES
# ------------------------------------------

negative_price_count = items.filter(
    F.col("price") < 0
).count()

negative_freight_count = items.filter(
    F.col("freight_value") < 0
).count()

negative_payment_count = payments.filter(
    F.col("payment_value") < 0
).count()

print("\nNEGATIVE VALUE CHECKS")
print("Negative prices:", negative_price_count)
print("Negative freight:", negative_freight_count)
print("Negative payments:", negative_payment_count)


# ------------------------------------------
# NATURAL KEY DUPLICATE VALIDATION
# ------------------------------------------

natural_keys = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "customers": ["customer_id"],
    "payments": ["order_id", "payment_sequential"],
    "products": ["product_id"]
}

print("\nDUPLICATE KEY CHECKS")

duplicate_counts = {}

for entity, keys in natural_keys.items():

    df = silver_dfs[entity]

    duplicate_count = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    duplicate_counts[entity] = duplicate_count

    print(f"{entity}: {duplicate_count} duplicate keys")


# ------------------------------------------
# ORPHAN ORDER ITEMS
# ------------------------------------------

orphan_items_count = (
    items.select("order_id")
    .distinct()
    .join(
        orders.select("order_id").distinct(),
        on="order_id",
        how="left_anti"
    )
    .count()
)

print("\nREFERENTIAL INTEGRITY")
print("Orphan order IDs in order items:", orphan_items_count)


# ------------------------------------------
# NULL DELIVERY DATE CHECK
# ------------------------------------------

print("\nDELIVERY DATE NULL CHECKS")

delivery_columns = [
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

for col_name in delivery_columns:

    null_count = orders.filter(
        F.col(col_name).isNull()
    ).count()

    print(f"{col_name}: {null_count} NULL values")


print("\nBUSINESS RULE VALIDATION COMPLETED")

# COMMAND ----------

from pyspark.sql import functions as F

# ==========================================
# STEP 7 - DATA QUALITY FLAGS
# ==========================================

# 1. ORDERS
orders = silver_dfs["orders"]

silver_dfs["orders"] = (
    orders
    .withColumn(
        "is_cancelled",
        F.lower(F.trim("order_status")) == "canceled"
    )
    .withColumn(
        "is_delivered",
        F.lower(F.trim("order_status")) == "delivered"
    )
    .withColumn(
        "dq_is_valid",
        F.col("order_id").isNotNull() &
        (F.trim("order_id") != "") &
        F.col("customer_id").isNotNull() &
        (F.trim("customer_id") != "") &
        F.lower(F.trim("order_status")).isin(
            "created", "approved", "invoiced",
            "processing", "shipped", "delivered",
            "canceled", "unavailable"
        )
    )
)

# 2. ORDER ITEMS
items = silver_dfs["order_items"]

silver_dfs["order_items"] = (
    items
    .withColumn(
        "dq_is_valid",
        F.col("order_id").isNotNull() &
        (F.trim("order_id") != "") &
        F.col("product_id").isNotNull() &
        (F.trim("product_id") != "") &
        F.col("order_item_id").isNotNull() &
        (F.col("order_item_id") > 0) &
        F.col("price").isNotNull() &
        (F.col("price") >= 0) &
        F.col("freight_value").isNotNull() &
        (F.col("freight_value") >= 0)
    )
)

# 3. CUSTOMERS
customers = silver_dfs["customers"]

silver_dfs["customers"] = (
    customers
    .withColumn(
        "dq_is_valid",
        F.col("customer_id").isNotNull() &
        (F.trim("customer_id") != "") &
        F.col("customer_unique_id").isNotNull() &
        (F.trim("customer_unique_id") != "")
    )
)

# 4. PAYMENTS
payments = silver_dfs["payments"]

silver_dfs["payments"] = (
    payments
    .withColumn(
        "dq_is_valid",
        F.col("order_id").isNotNull() &
        (F.trim("order_id") != "") &
        F.col("payment_sequential").isNotNull() &
        (F.col("payment_sequential") > 0) &
        F.col("payment_type").isNotNull() &
        F.lower(F.trim("payment_type")).isin(
            "credit_card", "boleto",
            "debit_card", "voucher", "not_defined"
        ) &
        F.col("payment_value").isNotNull() &
        (F.col("payment_value") >= 0)
    )
)

# 5. PRODUCTS
products = silver_dfs["products"]

silver_dfs["products"] = (
    products
    .withColumn(
        "dq_is_valid",
        F.col("product_id").isNotNull() &
        (F.trim("product_id") != "")
    )
)

print("Data quality flags created successfully.")

# COMMAND ----------

# ==========================================
# VALIDATE DATA QUALITY FLAGS
# ==========================================

for entity, df in silver_dfs.items():

    print("\n" + "=" * 50)
    print(f"ENTITY: {entity.upper()}")
    print("=" * 50)

    df.groupBy("dq_is_valid").count().show()

# Order-specific flags
print("\nORDER STATUS FLAGS")

silver_dfs["orders"].groupBy(
    "is_cancelled",
    "is_delivered"
).count().show()

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ==========================================
# STEP 9 - NATURAL KEY DEDUPLICATION
# ==========================================

natural_keys = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "customers": ["customer_id"],
    "payments": ["order_id", "payment_sequential"],
    "products": ["product_id"]
}

silver_deduped = {}
silver_invalid = {}

deduplication_metrics = {}

for entity, keys in natural_keys.items():

    df = silver_dfs[entity]

    # Separate valid and invalid records
    valid_df = df.filter(F.col("dq_is_valid") == True)
    invalid_df = df.filter(F.col("dq_is_valid") == False)

    original_valid_count = valid_df.count()

    # Deterministic ordering:
    # 1. Latest ingestion timestamp
    # 2. Source filename
    # 3. Record hash as tie-breaker
    record_hash = F.sha2(
        F.to_json(
            F.struct(*[F.col(c) for c in df.columns])
        ),
        256
    )

    window_spec = (
        Window
        .partitionBy(*keys)
        .orderBy(
            F.col("_ingest_timestamp").desc_nulls_last(),
            F.col("_source_filename").desc_nulls_last(),
            record_hash.desc()
        )
    )

    # Keep the latest record per natural key
    deduplicated_df = (
        valid_df
        .withColumn("_dedup_rank", F.row_number().over(window_spec))
        .filter(F.col("_dedup_rank") == 1)
        .drop("_dedup_rank")
    )

    deduplicated_count = deduplicated_df.count()

    silver_deduped[entity] = deduplicated_df
    silver_invalid[entity] = invalid_df

    deduplication_metrics[entity] = {
        "original_valid": original_valid_count,
        "after_deduplication": deduplicated_count,
        "duplicates_removed": original_valid_count - deduplicated_count,
        "invalid_records": invalid_df.count()
    }

# ==========================================
# DISPLAY RESULTS
# ==========================================

for entity, metrics in deduplication_metrics.items():

    print("\n" + "=" * 55)
    print(f"DEDUPLICATION: {entity.upper()}")
    print("=" * 55)

    for metric, value in metrics.items():
        print(f"{metric}: {value}")

print("\nNatural-key deduplication completed.")

# COMMAND ----------

# ==========================================
# ORPHAN ORDER ITEM VALIDATION
# ==========================================

valid_order_ids = (
    silver_deduped["orders"]
    .select("order_id")
    .distinct()
)

items_df = silver_deduped["order_items"]

orphan_items = (
    items_df
    .join(
        valid_order_ids,
        on="order_id",
        how="left_anti"
    )
)

# Remove orphan items from valid Silver data
silver_invalid["order_items"] = (
    silver_invalid["order_items"]
    .unionByName(orphan_items)
)

silver_deduped["order_items"] = (
    items_df
    .join(
        valid_order_ids,
        on="order_id",
        how="inner"
    )
)

print("Orphan order items:", orphan_items.count())

print(
    "Valid order items:",
    silver_deduped["order_items"].count()
)

print(
    "Invalid order items:",
    silver_invalid["order_items"].count()
)

# COMMAND ----------

from pyspark.sql import functions as F
from functools import reduce
import uuid

# ==========================================
# STEP 10.2 - QUARANTINE HANDLING
# ==========================================

# Generate a run ID for this Silver execution
silver_run_id = str(uuid.uuid4())

quarantine_dfs = []

# Business validation reasons
reason_rules = {
    "orders": [
        (
            "missing_order_id",
            F.col("order_id").isNull() |
            (F.trim("order_id") == "")
        ),
        (
            "missing_customer_id",
            F.col("customer_id").isNull() |
            (F.trim("customer_id") == "")
        ),
        (
            "invalid_order_status",
            ~F.lower(F.trim("order_status")).isin(
                "created", "approved", "invoiced",
                "processing", "shipped", "delivered",
                "canceled", "unavailable"
            ) | F.col("order_status").isNull()
        )
    ],

    "order_items": [
        (
            "missing_order_id",
            F.col("order_id").isNull() |
            (F.trim("order_id") == "")
        ),
        (
            "invalid_order_item_id",
            F.col("order_item_id").isNull() |
            (F.col("order_item_id") <= 0)
        ),
        (
            "missing_product_id",
            F.col("product_id").isNull() |
            (F.trim("product_id") == "")
        ),
        (
            "invalid_price",
            F.col("price").isNull() | (F.col("price") < 0)
        ),
        (
            "invalid_freight",
            F.col("freight_value").isNull() |
            (F.col("freight_value") < 0)
        )
    ],

    "customers": [
        (
            "missing_customer_id",
            F.col("customer_id").isNull() |
            (F.trim("customer_id") == "")
        ),
        (
            "missing_customer_unique_id",
            F.col("customer_unique_id").isNull() |
            (F.trim("customer_unique_id") == "")
        )
    ],

    "payments": [
        (
            "missing_order_id",
            F.col("order_id").isNull() |
            (F.trim("order_id") == "")
        ),
        (
            "invalid_payment_type",
            ~F.lower(F.trim("payment_type")).isin(
                "credit_card", "boleto",
                "debit_card", "voucher", "not_defined"
            ) | F.col("payment_type").isNull()
        ),
        (
            "invalid_payment_value",
            F.col("payment_value").isNull() |
            (F.col("payment_value") < 0)
        )
    ],

    "products": [
        (
            "missing_product_id",
            F.col("product_id").isNull() |
            (F.trim("product_id") == "")
        )
    ]
}

# ==========================================
# BUILD QUARANTINE DATAFRAMES
# ==========================================

for entity, rules in reason_rules.items():

    df = silver_dfs[entity]

    reason_expressions = [
        F.when(condition, F.lit(reason))
        for reason, condition in rules
    ]

    quarantine_df = (
        df
        .withColumn(
            "reason",
            F.concat_ws("; ", *reason_expressions)
        )
        .filter(F.col("reason") != "")
        .select(
            F.lit(entity).alias("source_table"),
            F.col("reason"),
            F.to_json(
                F.struct(*[F.col(c) for c in df.columns])
            ).alias("raw_record"),
            F.lit(silver_run_id).alias("run_id"),
            F.current_timestamp().alias("quarantined_at")
        )
    )

    quarantine_dfs.append(quarantine_df)

# Add orphan order items
orphan_quarantine = (
    orphan_items
    .select(
        F.lit("order_items").alias("source_table"),
        F.lit("orphan_item").alias("reason"),
        F.to_json(
            F.struct(*[F.col(c) for c in orphan_items.columns])
        ).alias("raw_record"),
        F.lit(silver_run_id).alias("run_id"),
        F.current_timestamp().alias("quarantined_at")
    )
)

quarantine_dfs.append(orphan_quarantine)

# ==========================================
# COMBINE QUARANTINE RECORDS
# ==========================================

quarantine_df = reduce(
    lambda a, b: a.unionByName(b),
    quarantine_dfs
)

print("Silver Run ID:", silver_run_id)
print("Quarantine records:", quarantine_df.count())

quarantine_df.groupBy("source_table", "reason").count().show(
    truncate=False
)

# COMMAND ----------

print("Quarantine schema:")
quarantine_df.printSchema()

print("Total quarantine records:")
print(quarantine_df.count())

print("Quarantine records by source:")
quarantine_df.groupBy("source_table").count().show()

# COMMAND ----------

# Persist quarantine records

if quarantine_df.count() > 0:
    (
        quarantine_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(
            "ecommerce_catalog.silver.quarantine_records"
        )
    )

print("Quarantine persistence completed.")
print("Records written:", quarantine_df.count())

# COMMAND ----------

# ==========================================
# CALCULATE SILVER DQ METRICS
# ==========================================

dq_metrics_rows = []

for entity in natural_keys:

    rows_read = bronze_dfs[entity].count()

    rows_valid = silver_deduped[entity].count()

    rows_quarantined = silver_invalid[entity].count()

    duplicates_removed = deduplication_metrics[entity][
        "duplicates_removed"
    ]

    dq_metrics_rows.append((
        silver_run_id,
        entity,
        rows_read,
        rows_valid,
        rows_quarantined,
        duplicates_removed
    ))

# Create metrics DataFrame
dq_metrics_df = spark.createDataFrame(
    dq_metrics_rows,
    schema=[
        "run_id",
        "source_table",
        "rows_read",
        "rows_valid",
        "rows_quarantined",
        "duplicates_removed"
    ]
).withColumn(
    "processed_at",
    F.current_timestamp()
)

dq_metrics_df.show(truncate=False)

# COMMAND ----------

(
    dq_metrics_df.write
    .format("delta")
    .mode("append")
    .saveAsTable("ecommerce_catalog.ops.dq_metrics")
)

print("DQ metrics successfully written.")

# COMMAND ----------

# Verify row-count reconciliation

dq_metrics_df.select(
    "source_table",
    "rows_read",
    "rows_valid",
    "rows_quarantined",
    "duplicates_removed"
).show(truncate=False)

for row in dq_metrics_df.collect():

    accounted_records = (
        row["rows_valid"] +
        row["rows_quarantined"] +
        row["duplicates_removed"]
    )

    print(
        row["source_table"],
        "Reconciliation:",
        row["rows_read"],
        "=",
        accounted_records,
        "PASS" if row["rows_read"] == accounted_records else "FAIL"
    )

# COMMAND ----------

silver_table_names = {
    "orders": "ecommerce_catalog.silver.silver_orders",
    "order_items": "ecommerce_catalog.silver.silver_order_items",
    "customers": "ecommerce_catalog.silver.silver_customers",
    "payments": "ecommerce_catalog.silver.silver_payments",
    "products": "ecommerce_catalog.silver.silver_products"
}

silver_write_results = {}

for entity, table_name in silver_table_names.items():
    # Skip tables that may already have been created by a partial run
    if spark.catalog.tableExists(table_name):
        print(f"Already exists — skipping: {table_name}")
        continue

    output_df = silver_deduped[entity].drop("dq_is_valid")

    (
        output_df.write
        .format("delta")
        .mode("error")
        .saveAsTable(table_name)
    )

    written_count = spark.table(table_name).count()

    silver_write_results[entity] = {
        "table": table_name,
        "rows_written": written_count
    }

    print(f"Created: {table_name}")
    print(f"Rows written: {written_count}")

print("\nSilver table creation step completed.")

# COMMAND ----------

