# Databricks notebook source
print("\n" + "=" * 70)
print("📊 INGESTING ACCOUNTS")
print("=" * 70)

try:
    # Read accounts JSON
    df_accounts_raw = spark.read \
        .option("multiLine", "true") \
        .json(f"{raw_path}/accounts.json")
    
    print(f"✅ Read {df_accounts_raw.count()} accounts from JSON")
    
    # Add Bronze metadata columns
    df_accounts_bronze = df_accounts_raw \
        .withColumn("_ingestion_timestamp", ingestion_timestamp) \
        .withColumn("_ingestion_id", lit(ingestion_id)) \
        .withColumn("_source_file", lit("accounts.json")) \
        .withColumn("_source_system", lit("Core_Banking_System")) \
        .withColumn("_bronze_layer", lit("raw"))
    
    print(f"✅ Added metadata columns")
    
    # Write to Bronze
    df_accounts_bronze.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .save(f"{bronze_path}/accounts")
    
    print(f"✅ Written to {bronze_path}/accounts")
    
    # Verify by reading back
    df_verify = spark.read.format("delta").load(f"{bronze_path}/accounts")
    row_count = df_verify.count()
    
    print(f"✅ Accounts ingested successfully")
    print(f"   Rows: {row_count:,}")
    print(f"   Columns: {len(df_verify.columns)}")
    print(f"   Location: {bronze_path}/accounts")
    
    # Show sample
    print(f"\n📋 Sample data:")
    df_verify.select(
        "account_id",
        "customer_id",
        "account_type",
        "current_balance",
        "account_status",
        "_ingestion_timestamp"
    ).show(3, truncate=False)
    
except Exception as e:
    print(f"❌ Error ingesting accounts: {str(e)}")
    import traceback
    traceback.print_exc()

# COMMAND ----------

print("\n" + "=" * 70)
print("📊 INGESTING TRANSACTIONS")
print("=" * 70)

try:
    # Read transactions CSV
    df_transactions_raw = spark.read.csv(
        f"{raw_path}/transactions_20250215.csv",
        header=True,
        inferSchema=True
    )
    
    print(f"✅ Read {df_transactions_raw.count()} transactions from CSV")
    
    # Add Bronze metadata columns
    df_transactions_bronze = df_transactions_raw \
        .withColumn("_ingestion_timestamp", ingestion_timestamp) \
        .withColumn("_ingestion_id", lit(ingestion_id)) \
        .withColumn("_source_file", lit("transactions_20250215.csv")) \
        .withColumn("_source_system", lit("Transaction_Processing_System")) \
        .withColumn("_bronze_layer", lit("raw"))
    
    print(f"✅ Added metadata columns")
    
    # Write to Bronze (partitioned by date)
    df_transactions_bronze.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .partitionBy("transaction_date") \
        .save(f"{bronze_path}/transactions")
    
    print(f"✅ Written to {bronze_path}/transactions")
    
    # Verify by reading back
    df_verify = spark.read.format("delta").load(f"{bronze_path}/transactions")
    row_count = df_verify.count()
    
    print(f"✅ Transactions ingested successfully")
    print(f"   Rows: {row_count:,}")
    print(f"   Columns: {len(df_verify.columns)}")
    print(f"   Location: {bronze_path}/transactions")
    
    # Show sample
    print(f"\n📋 Sample data:")
    df_verify.select(
        "transaction_id",
        "account_id",
        "transaction_date",
        "amount",
        "merchant_name",
        "transaction_status",
        "_ingestion_timestamp"
    ).show(5, truncate=False)
    
    # Show data quality issues
    print(f"\n🚨 Data Quality Issues Preview:")
    
    null_accounts = df_verify.filter(col("account_id").isNull()).count()
    print(f"   - Null account_ids: {null_accounts}")
    
    invalid_dates = df_verify.filter(col("transaction_date") == "2025-13-45").count()
    print(f"   - Invalid dates: {invalid_dates}")
    
    flagged = df_verify.filter(col("transaction_status") == "Flagged").count()
    print(f"   - Flagged transactions: {flagged}")
    
except Exception as e:
    print(f"❌ Error ingesting transactions: {str(e)}")
    import traceback
    traceback.print_exc()

# COMMAND ----------

print("\n" + "=" * 70)
print("📊 INGESTING REFERENCE DATA")
print("=" * 70)

# Fraud Rules
try:
    df_fraud_rules = spark.read.csv(
        f"{raw_path}/fraud_rules.csv",
        header=True,
        inferSchema=True
    ) \
    .withColumn("_ingestion_timestamp", ingestion_timestamp) \
    .withColumn("_ingestion_id", lit(ingestion_id))
    
    df_fraud_rules.write \
        .format("delta") \
        .mode("overwrite") \
        .save(f"{bronze_path}/fraud_rules")
    
    print(f"✅ Fraud Rules: {df_fraud_rules.count()} rows")
    
except Exception as e:
    print(f"❌ Error ingesting fraud rules: {str(e)}")

# Merchant Risk
try:
    df_merchant_risk = spark.read.csv(
        f"{raw_path}/merchant_risk.csv",
        header=True,
        inferSchema=True
    ) \
    .withColumn("_ingestion_timestamp", ingestion_timestamp) \
    .withColumn("_ingestion_id", lit(ingestion_id))
    
    df_merchant_risk.write \
        .format("delta") \
        .mode("overwrite") \
        .save(f"{bronze_path}/merchant_risk")
    
    print(f"✅ Merchant Risk: {df_merchant_risk.count()} rows")
    
except Exception as e:
    print(f"❌ Error ingesting merchant risk: {str(e)}")

# Branches
try:
    df_branches = spark.read.csv(
        f"{raw_path}/branches.csv",
        header=True,
        inferSchema=True
    ) \
    .withColumn("_ingestion_timestamp", ingestion_timestamp) \
    .withColumn("_ingestion_id", lit(ingestion_id))
    
    df_branches.write \
        .format("delta") \
        .mode("overwrite") \
        .save(f"{bronze_path}/branches")
    
    print(f"✅ Branches: {df_branches.count()} rows")
    
except Exception as e:
    print(f"❌ Error ingesting branches: {str(e)}")

print("\n✅ Reference data ingestion complete!")

# COMMAND ----------

files = dbutils.fs.ls(bronze_path)
print(f"✅ Found {len(files)} items in Bronze container:")
for file in files:
    print(f"  📂 {file.name}")