# Databricks notebook source
"""
SILVER LAYER TRANSFORMATION
Purpose: Clean, validate, and enrich Bronze data with fraud detection
Philosophy: Apply business rules, ensure data quality, flag suspicious activity
"""

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
from datetime import datetime

print("🥈 SILVER LAYER TRANSFORMATION")
print("=" * 70)

# Storage configuration
storage_account_name = "stbankinganalytics"
storage_account_key = "YOUR_AZURE_STORAGE_KEY_HERE"  # Replace with your key

# Configure Spark
spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.blob.core.windows.net",
    storage_account_key
)

# Define paths
bronze_path = f"wasbs://bronze@{storage_account_name}.blob.core.windows.net"
silver_path = f"wasbs://silver@{storage_account_name}.blob.core.windows.net"

# Processing metadata
processing_id = datetime.now().strftime("%Y%m%d_%H%M%S")
processing_timestamp = current_timestamp()

print(f" Configuration loaded")
print(f"   Bronze Path: {bronze_path}")
print(f"   Silver Path: {silver_path}")
print(f"   Processing ID: {processing_id}")

# COMMAND ----------

print("\n" + "=" * 70)
print(" TRANSFORMING CUSTOMERS - DATA QUALITY")
print("=" * 70)

# Read from Bronze
df_customers_bronze = spark.read.format("delta").load(f"{bronze_path}/customers")

print(f" Bronze Input: {df_customers_bronze.count():,} rows")

# Data Quality Checks & Transformations
df_customers_silver = df_customers_bronze \
    .filter(col("customer_id").isNotNull()) \
    .filter(col("first_name").isNotNull()) \
    .filter(col("last_name").isNotNull()) \
    .withColumn("first_name", upper(trim(col("first_name")))) \
    .withColumn("last_name", upper(trim(col("last_name")))) \
    .withColumn("email", lower(trim(col("email")))) \
    .withColumn("phone", regexp_replace(col("phone"), "[^0-9]", "")) \
    .withColumn("full_name", concat_ws(" ", col("first_name"), col("last_name"))) \
    .withColumn("email_domain", 
                when(col("email").isNotNull(), 
                     regexp_extract(col("email"), "@(.+)", 1))
                .otherwise(None)) \
    .withColumn("age", 
                floor(datediff(current_date(), to_date(col("date_of_birth"), "yyyy-MM-dd")) / 365.25)) \
    .withColumn("customer_tenure_days",
                datediff(current_date(), to_date(col("account_open_date"), "yyyy-MM-dd"))) \
    .dropDuplicates(["customer_id"]) \
    .withColumn("_silver_processing_timestamp", processing_timestamp) \
    .withColumn("_silver_processing_id", lit(processing_id)) \
    .withColumn("_data_quality_score", 
                lit(100) - 
                when(col("email").isNull(), 10).otherwise(0) -
                when(col("phone").isNull(), 5).otherwise(0))

# Write to Silver
df_customers_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{silver_path}/customers")

print(f" Customers transformed successfully")
print(f"   Input (Bronze): {df_customers_bronze.count():,} rows")
print(f"   Output (Silver): {df_customers_silver.count():,} rows")
print(f"   Records filtered: {df_customers_bronze.count() - df_customers_silver.count()}")

# Show sample
print(f"\n📋 Sample transformed data:")
df_customers_silver.select(
    "customer_id",
    "full_name",
    "email",
    "customer_type",
    "risk_rating",
    "age",
    "customer_tenure_days",
    "_data_quality_score"
).show(5, truncate=False)

# Data Quality Report
print(f"\n Data Quality Summary:")
df_customers_silver.groupBy("customer_type", "risk_rating") \
    .agg(
        count("*").alias("count"),
        round(avg("_data_quality_score"), 2).alias("avg_quality_score")
    ) \
    .orderBy("customer_type", "risk_rating") \
    .show()

# COMMAND ----------

print("\n" + "=" * 70)
print(" TRANSFORMING ACCOUNTS - BUSINESS RULES")
print("=" * 70)

# Read from Bronze
df_accounts_bronze = spark.read.format("delta").load(f"{bronze_path}/accounts")

print(f" Bronze Input: {df_accounts_bronze.count():,} rows")

# Business Rule Validations
df_accounts_silver = df_accounts_bronze \
    .filter(col("account_id").isNotNull()) \
    .filter(col("customer_id").isNotNull()) \
    .filter(col("opening_balance") >= 0) \
    .filter(col("account_status").isin("Active", "Dormant", "Closed")) \
    .withColumn("account_age_days",
                datediff(current_date(), to_date(col("opened_date"), "yyyy-MM-dd"))) \
    .withColumn("balance_change", 
                col("current_balance") - col("opening_balance")) \
    .withColumn("balance_change_pct",
                when(col("opening_balance") != 0,
                     round((col("balance_change") / col("opening_balance")) * 100, 2))
                .otherwise(None)) \
    .withColumn("is_overdrawn",
                when(col("current_balance") < 0, True).otherwise(False)) \
    .withColumn("available_balance",
                col("current_balance") + col("overdraft_limit")) \
    .withColumn("account_risk_flag",
                when(col("is_overdrawn") & (col("account_type") == "Checking"), "HIGH")
                .when(col("current_balance") < 100, "MEDIUM")
                .otherwise("LOW")) \
    .dropDuplicates(["account_id"]) \
    .withColumn("_silver_processing_timestamp", processing_timestamp) \
    .withColumn("_silver_processing_id", lit(processing_id))

# Write to Silver
df_accounts_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{silver_path}/accounts")

print(f" Accounts transformed successfully")
print(f"   Input (Bronze): {df_accounts_bronze.count():,} rows")
print(f"   Output (Silver): {df_accounts_silver.count():,} rows")
print(f"   Records filtered: {df_accounts_bronze.count() - df_accounts_silver.count()}")

# Show sample
print(f"\n Sample transformed data:")
df_accounts_silver.select(
    "account_id",
    "customer_id",
    "account_type",
    "current_balance",
    "balance_change",
    "balance_change_pct",
    "account_risk_flag"
).show(5, truncate=False)

# Business Rules Summary
print(f"\n Account Type Distribution:")
df_accounts_silver.groupBy("account_type", "account_risk_flag") \
    .agg(
        count("*").alias("count"),
        round(avg("current_balance"), 2).alias("avg_balance"),
        round(sum("current_balance"), 2).alias("total_balance")
    ) \
    .orderBy("account_type") \
    .show()

# COMMAND ----------

print("\n" + "=" * 70)
print(" TRANSFORMING TRANSACTIONS - FRAUD DETECTION")
print("=" * 70)

# Read from Bronze
df_transactions_bronze = spark.read.format("delta").load(f"{bronze_path}/transactions")

print(f" Bronze Input: {df_transactions_bronze.count():,} rows")

# Data Quality - Filter bad records
df_transactions_clean = df_transactions_bronze \
    .filter(col("transaction_id").isNotNull()) \
    .filter(col("account_id").isNotNull()) \
    .filter(col("transaction_date").isNotNull()) \
    .filter(col("transaction_date") != "2025-13-45") \
    .filter(col("amount").isNotNull()) \
    .withColumn("amount", col("amount").cast("double")) \
    .withColumn("transaction_datetime", 
                to_timestamp(concat(col("transaction_date"), lit(" "), col("transaction_time"))))

print(f" After data quality filtering: {df_transactions_clean.count():,} rows")

# ============================================================================
# FRAUD DETECTION RULE 1: High-Value Transactions
# ============================================================================
print("\n🔍 Applying Fraud Rule 1: High-Value Transactions...")

df_fraud_1 = df_transactions_clean \
    .withColumn("fraud_rule_high_value",
                when(abs(col("amount")) > 10000, True).otherwise(False)) \
    .withColumn("fraud_score_high_value",
                when(abs(col("amount")) > 50000, 90)
                .when(abs(col("amount")) > 25000, 70)
                .when(abs(col("amount")) > 10000, 50)
                .otherwise(0))

high_value_count = df_fraud_1.filter(col("fraud_rule_high_value") == True).count()
print(f" Flagged {high_value_count} high-value transactions")

# ============================================================================
# FRAUD DETECTION RULE 2: Velocity Check (Multiple transactions in short time)
# ============================================================================
print("\n Applying Fraud Rule 2: Transaction Velocity...")

# Window: 10 minute rolling window per account
window_velocity = Window.partitionBy("account_id") \
    .orderBy(col("transaction_datetime").cast("long")) \
    .rangeBetween(-600, 0)  # 600 seconds = 10 minutes

df_fraud_2 = df_fraud_1 \
    .withColumn("txn_count_10min", count("*").over(window_velocity)) \
    .withColumn("fraud_rule_velocity",
                when(col("txn_count_10min") >= 5, True).otherwise(False)) \
    .withColumn("fraud_score_velocity",
                when(col("txn_count_10min") >= 8, 80)
                .when(col("txn_count_10min") >= 5, 60)
                .otherwise(0))

velocity_count = df_fraud_2.filter(col("fraud_rule_velocity") == True).count()
print(f" Flagged {velocity_count} velocity fraud patterns")

# ============================================================================
# FRAUD DETECTION RULE 3: Location Velocity (Geographic impossibility)
# ============================================================================
print("\n Applying Fraud Rule 3: Location Velocity...")

# Window to get previous transaction location
window_location = Window.partitionBy("account_id").orderBy("transaction_datetime")

df_fraud_3 = df_fraud_2 \
    .withColumn("prev_location_city", lag("location_city").over(window_location)) \
    .withColumn("prev_transaction_datetime", lag("transaction_datetime").over(window_location)) \
    .withColumn("time_diff_minutes",
                (unix_timestamp("transaction_datetime") - 
                 unix_timestamp("prev_transaction_datetime")) / 60) \
    .withColumn("location_changed",
                when((col("location_city") != col("prev_location_city")) & 
                     col("prev_location_city").isNotNull(), True)
                .otherwise(False)) \
    .withColumn("fraud_rule_location_velocity",
                when((col("location_changed") == True) & 
                     (col("time_diff_minutes") < 60), True)
                .otherwise(False)) \
    .withColumn("fraud_score_location",
                when((col("location_changed") == True) & 
                     (col("time_diff_minutes") < 30), 90)
                .when((col("location_changed") == True) & 
                      (col("time_diff_minutes") < 60), 70)
                .otherwise(0))

location_count = df_fraud_3.filter(col("fraud_rule_location_velocity") == True).count()
print(f"   Flagged {location_count} location velocity frauds")

# ============================================================================
# FRAUD DETECTION RULE 4: International Transactions
# ============================================================================
print("\n🔍 Applying Fraud Rule 4: International Transactions...")

df_fraud_4 = df_fraud_3 \
    .withColumn("fraud_rule_international",
                col("is_international") == True) \
    .withColumn("fraud_score_international",
                when((col("is_international") == True) & 
                     (abs(col("amount")) > 5000), 60)
                .when(col("is_international") == True, 40)
                .otherwise(0))

intl_count = df_fraud_4.filter(col("fraud_rule_international") == True).count()
print(f"Flagged {intl_count} international transactions")

# ============================================================================
# CALCULATE OVERALL FRAUD SCORE & FLAG
# ============================================================================
print("\n Calculating Overall Fraud Score...")

df_transactions_silver = df_fraud_4 \
    .withColumn("fraud_score_total",
                col("fraud_score_high_value") + 
                col("fraud_score_velocity") + 
                col("fraud_score_location") + 
                col("fraud_score_international")) \
    .withColumn("is_fraud_flagged",
                when(col("fraud_score_total") >= 70, True).otherwise(False)) \
    .withColumn("fraud_severity",
                when(col("fraud_score_total") >= 90, "CRITICAL")
                .when(col("fraud_score_total") >= 70, "HIGH")
                .when(col("fraud_score_total") >= 40, "MEDIUM")
                .otherwise("LOW")) \
    .withColumn("abs_amount", abs(col("amount"))) \
    .dropDuplicates(["transaction_id"]) \
    .withColumn("_silver_processing_timestamp", processing_timestamp) \
    .withColumn("_silver_processing_id", lit(processing_id))

# Write to Silver (partitioned by date for performance)
df_transactions_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("transaction_date") \
    .save(f"{silver_path}/transactions")

print(f"\n Transactions transformed successfully")
print(f"   Input (Bronze): {df_transactions_bronze.count():,} rows")
print(f"   Output (Silver): {df_transactions_silver.count():,} rows")

# Fraud Detection Summary
print(f"\n FRAUD DETECTION SUMMARY:")
print("=" * 70)

fraud_summary = df_transactions_silver \
    .groupBy("fraud_severity") \
    .agg(
        count("*").alias("count"),
        round(sum("abs_amount"), 2).alias("total_amount")
    ) \
    .orderBy(
        when(col("fraud_severity") == "CRITICAL", 1)
        .when(col("fraud_severity") == "HIGH", 2)
        .when(col("fraud_severity") == "MEDIUM", 3)
        .otherwise(4)
    )

fraud_summary.show(truncate=False)

# Show flagged transactions
print(f"\n  HIGH-RISK TRANSACTIONS (Top 10):")
df_transactions_silver \
    .filter(col("is_fraud_flagged") == True) \
    .select(
        "transaction_id",
        "account_id",
        "amount",
        "merchant_name",
        "location_city",
        "fraud_score_total",
        "fraud_severity"
    ) \
    .orderBy(desc("fraud_score_total")) \
    .show(10, truncate=False)

# COMMAND ----------

print("\n" + "=" * 70)
print(" TRANSFORMING REFERENCE DATA")
print("=" * 70)

# Fraud Rules (no transformation needed, just pass through)
df_fraud_rules = spark.read.format("delta").load(f"{bronze_path}/fraud_rules")
df_fraud_rules.write.format("delta").mode("overwrite").save(f"{silver_path}/fraud_rules")
print(f"Fraud Rules: {df_fraud_rules.count()} rows")

# Merchant Risk (no transformation needed)
df_merchant_risk = spark.read.format("delta").load(f"{bronze_path}/merchant_risk")
df_merchant_risk.write.format("delta").mode("overwrite").save(f"{silver_path}/merchant_risk")
print(f"Merchant Risk: {df_merchant_risk.count()} rows")

# Branches (no transformation needed)
df_branches = spark.read.format("delta").load(f"{bronze_path}/branches")
df_branches.write.format("delta").mode("overwrite").save(f"{silver_path}/branches")
print(f"Branches: {df_branches.count()} rows")

# COMMAND ----------

print("\n" + "=" * 70)
print(" SILVER LAYER TRANSFORMATION COMPLETE")
print("=" * 70)

# List Silver tables
print("\n Silver Delta Tables Created:")
silver_tables = dbutils.fs.ls(silver_path)
for table in sorted(silver_tables, key=lambda x: x.name):
    print(f" {table.name}")

# Summary statistics
print("\n Silver Layer Summary:")
print(f"  Customers:     {spark.read.format('delta').load(f'{silver_path}/customers').count():>6,} rows")
print(f"  Accounts:      {spark.read.format('delta').load(f'{silver_path}/accounts').count():>6,} rows")
print(f"  Transactions:  {spark.read.format('delta').load(f'{silver_path}/transactions').count():>6,} rows")

# Fraud statistics
df_txn_silver = spark.read.format('delta').load(f'{silver_path}/transactions')
total_flagged = df_txn_silver.filter(col("is_fraud_flagged") == True).count()
fraud_pct = (total_flagged / df_txn_silver.count()) * 100

print(f"\n Fraud Detection Results:")
print(f"  Total Transactions: {df_txn_silver.count():,}")
print(f"  Flagged as Fraud:   {total_flagged:,} ({fraud_pct:.2f}%)")

print(f"\n Silver layer complete!")
print(f"   Processing ID: {processing_id}")
print(f"   Next Step: Gold layer (dimensional modeling)")
