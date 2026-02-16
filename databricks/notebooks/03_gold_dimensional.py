# Databricks notebook source
"""
GOLD LAYER - DIMENSIONAL MODELING
Purpose: Create analytics-ready star schema for BI reporting
Philosophy: Denormalized, optimized for query performance
"""

from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta

print(" GOLD LAYER - DIMENSIONAL MODELING")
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
silver_path = f"wasbs://silver@{storage_account_name}.blob.core.windows.net"
gold_path = f"wasbs://gold@{storage_account_name}.blob.core.windows.net"

# Processing metadata
processing_id = datetime.now().strftime("%Y%m%d_%H%M%S")
processing_timestamp = current_timestamp()

print(f" Configuration loaded")
print(f"   Silver Path: {silver_path}")
print(f"   Gold Path: {gold_path}")
print(f"   Processing ID: {processing_id}")

# COMMAND ----------

print("\n" + "=" * 70)
print(" CREATING DIM_DATE")
print("=" * 70)

# Generate date dimension (2020-2030)
from datetime import datetime, timedelta

start_date = datetime(2020, 1, 1)
end_date = datetime(2030, 12, 31)
date_list = []

current = start_date
while current <= end_date:
    date_list.append((current,))
    current += timedelta(days=1)

# Create DataFrame
df_dates = spark.createDataFrame(date_list, ["date"])

# Build dimension attributes
df_dim_date = df_dates \
    .withColumn("date_key", date_format(col("date"), "yyyyMMdd").cast("int")) \
    .withColumn("full_date", col("date")) \
    .withColumn("year", year(col("date"))) \
    .withColumn("quarter", quarter(col("date"))) \
    .withColumn("month", month(col("date"))) \
    .withColumn("month_name", date_format(col("date"), "MMMM")) \
    .withColumn("day", dayofmonth(col("date"))) \
    .withColumn("day_of_week", dayofweek(col("date"))) \
    .withColumn("day_name", date_format(col("date"), "EEEE")) \
    .withColumn("week_of_year", weekofyear(col("date"))) \
    .withColumn("is_weekend", 
                when(dayofweek(col("date")).isin(1, 7), True).otherwise(False)) \
    .withColumn("is_month_start", 
                when(dayofmonth(col("date")) == 1, True).otherwise(False)) \
    .withColumn("is_month_end", 
                when(dayofmonth(col("date")) == dayofmonth(last_day(col("date"))), True).otherwise(False)) \
    .withColumn("fiscal_year", 
                when(month(col("date")) >= 4, year(col("date")) + 1).otherwise(year(col("date")))) \
    .withColumn("fiscal_quarter",
                when(month(col("date")).isin(4,5,6), 1)
                .when(month(col("date")).isin(7,8,9), 2)
                .when(month(col("date")).isin(10,11,12), 3)
                .otherwise(4)) \
    .select(
        "date_key",
        "full_date",
        "year",
        "quarter",
        "month",
        "month_name",
        "day",
        "day_of_week",
        "day_name",
        "week_of_year",
        "is_weekend",
        "is_month_start",
        "is_month_end",
        "fiscal_year",
        "fiscal_quarter"
    )

# Write to Gold
df_dim_date.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{gold_path}/dim_date")

print(f" Dim_Date created successfully")
print(f"   Rows: {df_dim_date.count():,}")
print(f"   Date Range: {start_date.date()} to {end_date.date()}")

# Show sample
print(f"\n📋 Sample dates:")
df_dim_date.filter(col("year") == 2025).filter(col("month") == 2).show(5, truncate=False)

# COMMAND ----------

print("\n" + "=" * 70)
print(" CREATING DIM_CUSTOMER (SCD Type 2)")
print("=" * 70)

# Read from Silver
df_customers_silver = spark.read.format("delta").load(f"{silver_path}/customers")

# Create dimension with SCD Type 2 attributes
df_dim_customer = df_customers_silver \
    .withColumn("customer_key", monotonically_increasing_id()) \
    .select(
        "customer_key",
        "customer_id",
        "full_name",
        "first_name",
        "last_name",
        "email",
        "email_domain",
        "phone",
        "date_of_birth",
        "age",
        col("address_line1").alias("address"),
        "city",
        "state",
        "zip_code",
        "country",
        "customer_type",
        "risk_rating",
        "kyc_status",
        "customer_tenure_days",
        "_data_quality_score"
    ) \
    .withColumn("effective_date", current_date()) \
    .withColumn("end_date", lit("9999-12-31").cast("date")) \
    .withColumn("is_current", lit(True)) \
    .withColumn("row_created_date", current_timestamp())

# Write to Gold
df_dim_customer.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{gold_path}/dim_customer")

print(f" Dim_Customer created successfully")
print(f"   Rows: {df_dim_customer.count():,}")

# Show sample
print(f"\n📋 Sample customers:")
df_dim_customer.select(
    "customer_key",
    "customer_id",
    "full_name",
    "customer_type",
    "risk_rating",
    "age",
    "is_current"
).show(5, truncate=False)

# Customer type distribution
print(f"\n Customer Distribution:")
df_dim_customer.groupBy("customer_type", "risk_rating") \
    .agg(count("*").alias("count")) \
    .orderBy("customer_type", "risk_rating") \
    .show()

# COMMAND ----------

print("\n" + "=" * 70)
print(" CREATING DIM_ACCOUNT")
print("=" * 70)

# Read from Silver
df_accounts_silver = spark.read.format("delta").load(f"{silver_path}/accounts")

# Create dimension
df_dim_account = df_accounts_silver \
    .withColumn("account_key", monotonically_increasing_id()) \
    .select(
        "account_key",
        "account_id",
        "customer_id",
        "account_number",
        "account_type",
        "currency",
        "opening_balance",
        "current_balance",
        "account_status",
        "interest_rate",
        "overdraft_limit",
        "available_balance",
        "branch_code",
        "opened_date",
        "account_age_days",
        "balance_change",
        "balance_change_pct",
        "is_overdrawn",
        "account_risk_flag"
    ) \
    .withColumn("row_created_date", current_timestamp())

# Write to Gold
df_dim_account.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{gold_path}/dim_account")

print(f" Dim_Account created successfully")
print(f"   Rows: {df_dim_account.count():,}")

# Show sample
print(f"\n Sample accounts:")
df_dim_account.select(
    "account_key",
    "account_id",
    "account_type",
    "current_balance",
    "account_status",
    "account_risk_flag"
).show(5, truncate=False)

# Account type summary
print(f"\n Account Type Summary:")
df_dim_account.groupBy("account_type") \
    .agg(
        count("*").alias("count"),
        round(sum("current_balance"), 2).alias("total_balance"),
        round(avg("current_balance"), 2).alias("avg_balance")
    ) \
    .orderBy(desc("total_balance")) \
    .show()

# COMMAND ----------

print("\n" + "=" * 70)
print(" CREATING DIM_MERCHANT")
print("=" * 70)

# Read transactions to extract unique merchants
df_transactions_silver = spark.read.format("delta").load(f"{silver_path}/transactions")

# Extract unique merchants
df_dim_merchant = df_transactions_silver \
    .select(
        "merchant_name",
        "merchant_category",
        "location_city",
        "location_state",
        "location_country"
    ) \
    .distinct() \
    .withColumn("merchant_key", monotonically_increasing_id()) \
    .select(
        "merchant_key",
        "merchant_name",
        "merchant_category",
        col("location_city").alias("merchant_city"),
        col("location_state").alias("merchant_state"),
        col("location_country").alias("merchant_country")
    ) \
    .withColumn("row_created_date", current_timestamp())

# Write to Gold
df_dim_merchant.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .save(f"{gold_path}/dim_merchant")

print(f" Dim_Merchant created successfully")
print(f"   Rows: {df_dim_merchant.count():,}")

# Show sample
print(f"\n📋 Sample merchants:")
df_dim_merchant.show(10, truncate=False)

# COMMAND ----------

print("\n" + "=" * 70)
print(" CREATING FACT_TRANSACTIONS")
print("=" * 70)

# Read dimensions
df_dim_customer = spark.read.format("delta").load(f"{gold_path}/dim_customer")
df_dim_account = spark.read.format("delta").load(f"{gold_path}/dim_account")
df_dim_date = spark.read.format("delta").load(f"{gold_path}/dim_date")
df_dim_merchant = spark.read.format("delta").load(f"{gold_path}/dim_merchant")

# Read Silver transactions
df_transactions_silver = spark.read.format("delta").load(f"{silver_path}/transactions")

# Create fact table by joining with dimensions
df_fact_transactions = df_transactions_silver \
    .join(
        df_dim_account.select("account_key", "account_id", "customer_id"),
        "account_id",
        "left"
    ) \
    .join(
        df_dim_customer.select("customer_key", "customer_id"),
        "customer_id",
        "left"
    ) \
    .join(
        df_dim_date.select("date_key", "full_date"),
        df_transactions_silver.transaction_date == df_dim_date.full_date.cast("string"),
        "left"
    ) \
    .join(
        df_dim_merchant.select(
            "merchant_key", 
            "merchant_name", 
            "merchant_category",
            "merchant_city",
            "merchant_state",
            "merchant_country"
        ),
        (df_transactions_silver.merchant_name == df_dim_merchant.merchant_name) &
        (df_transactions_silver.merchant_category == df_dim_merchant.merchant_category) &
        (df_transactions_silver.location_city == df_dim_merchant.merchant_city),
        "left"
    ) \
    .withColumn("transaction_key", monotonically_increasing_id()) \
    .select(
        "transaction_key",
        "customer_key",
        "account_key",
        "date_key",
        "merchant_key",
        "transaction_id",
        "transaction_date",
        "transaction_time",
        "transaction_datetime",
        "transaction_type",
        "channel",
        col("abs_amount").alias("transaction_amount"),
        "is_international",
        "transaction_status",
        "auth_code",
        "description",
        # Fraud detection fields
        "fraud_rule_high_value",
        "fraud_rule_velocity",
        "fraud_rule_location_velocity",
        "fraud_rule_international",
        "fraud_score_total",
        "is_fraud_flagged",
        "fraud_severity",
        # Metadata
        "_silver_processing_timestamp"
    ) \
    .withColumn("row_created_date", current_timestamp())

# Write to Gold (partitioned by date for query performance)
df_fact_transactions.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("transaction_date") \
    .save(f"{gold_path}/fact_transactions")

print(f" Fact_Transactions created successfully")
print(f"   Rows: {df_fact_transactions.count():,}")

# Show sample
print(f"\n📋 Sample fact records:")
df_fact_transactions.select(
    "transaction_key",
    "customer_key",
    "account_key",
    "date_key",
    "merchant_key",
    "transaction_amount",
    "fraud_score_total",
    "is_fraud_flagged"
).show(5, truncate=False)

# Show keys distribution
print(f"\n Fact Table Statistics:")
print(f"  Unique Customers: {df_fact_transactions.select('customer_key').distinct().count():,}")
print(f"  Unique Accounts: {df_fact_transactions.select('account_key').distinct().count():,}")
print(f"  Unique Dates: {df_fact_transactions.select('date_key').distinct().count():,}")
print(f"  Unique Merchants: {df_fact_transactions.select('merchant_key').distinct().count():,}")

# COMMAND ----------

print("\n" + "=" * 70)
print(" CREATING AGG_DAILY_BALANCES")
print("=" * 70)

# Read fact and dimensions
df_fact = spark.read.format("delta").load(f"{gold_path}/fact_transactions")
df_dim_account = spark.read.format("delta").load(f"{gold_path}/dim_account")

# Calculate daily balances per account
df_daily_balances = df_fact \
    .groupBy("account_key", "transaction_date") \
    .agg(
        sum(when(col("transaction_type") == "Credit", col("transaction_amount")).otherwise(0)).alias("total_credits"),
        sum(when(col("transaction_type") == "Debit", col("transaction_amount")).otherwise(0)).alias("total_debits"),
        count("*").alias("transaction_count"),
        sum("transaction_amount").alias("net_amount")
    ) \
    .join(
        df_dim_account.select("account_key", "account_id", "customer_id", "account_type"),
        "account_key",
        "left"
    ) \
    .select(
        "account_key",
        "account_id",
        "customer_id",
        "account_type",
        "transaction_date",
        "total_credits",
        "total_debits",
        "net_amount",
        "transaction_count"
    ) \
    .withColumn("row_created_date", current_timestamp())

# Write to Gold
df_daily_balances.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("transaction_date") \
    .save(f"{gold_path}/agg_daily_balances")

print(f" Agg_Daily_Balances created successfully")
print(f"   Rows: {df_daily_balances.count():,}")

# Show sample
print(f"\n📋 Sample daily balances:")
df_daily_balances.orderBy(desc("net_amount")).show(10, truncate=False)

# COMMAND ----------

print("\n" + "=" * 70)
print(" GOLD LAYER COMPLETE - STAR SCHEMA READY!")
print("=" * 70)

# List Gold tables
print("\n Gold Delta Tables Created:")
gold_tables = dbutils.fs.ls(gold_path)
for table in sorted(gold_tables, key=lambda x: x.name):
    print(f" {table.name}")

print("\n" + "=" * 70)
print(" GOLD LAYER SUMMARY")
print("=" * 70)

# Dimension counts
print("\n DIMENSIONS:")
print(f"  Dim_Date:         {spark.read.format('delta').load(f'{gold_path}/dim_date').count():>8,} rows")
print(f"  Dim_Customer:     {spark.read.format('delta').load(f'{gold_path}/dim_customer').count():>8,} rows")
print(f"  Dim_Account:      {spark.read.format('delta').load(f'{gold_path}/dim_account').count():>8,} rows")
print(f"  Dim_Merchant:     {spark.read.format('delta').load(f'{gold_path}/dim_merchant').count():>8,} rows")

# Fact counts
print("\n FACTS:")
print(f"  Fact_Transactions: {spark.read.format('delta').load(f'{gold_path}/fact_transactions').count():>7,} rows")
print(f"  Agg_Daily_Balances: {spark.read.format('delta').load(f'{gold_path}/agg_daily_balances').count():>6,} rows")

# Sample analytical query
print("\n SAMPLE ANALYTICAL QUERY:")
print("   Top 5 Customers by Transaction Volume")

df_fact = spark.read.format('delta').load(f'{gold_path}/fact_transactions')
df_customer = spark.read.format('delta').load(f'{gold_path}/dim_customer')

df_fact.join(df_customer, "customer_key") \
    .groupBy("customer_id", "full_name", "customer_type") \
    .agg(
        count("*").alias("txn_count"),
        round(sum("transaction_amount"), 2).alias("total_amount")
    ) \
    .orderBy(desc("total_amount")) \
    .show(5, truncate=False)

print("\n" + "=" * 70)
print(" MEDALLION ARCHITECTURE COMPLETE!")
print("=" * 70)
print("\n Bronze → Silver → Gold pipeline is ready")
print(" Fraud detection system operational")
print(" Star schema dimensional model built")
print("Analytics-ready for BI tools")
print(f"\n   Processing ID: {processing_id}")
print("   Next Step: GitHub documentation & portfolio showcase")