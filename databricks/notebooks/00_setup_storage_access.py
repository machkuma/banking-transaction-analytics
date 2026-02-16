# Databricks notebook source
# Storage account configuration
storage_account_name = "stbankinganalytics"  # Your storage account name
storage_account_key = "YOUR_AZURE_STORAGE_KEY_HERE"  # Your access key from Azure Portal

# Set Spark configuration for this session
spark.conf.set(
    f"fs.azure.account.key.{storage_account_name}.blob.core.windows.net",
    storage_account_key
)

print("✅ Storage access configured!")
print(f"   Storage Account: {storage_account_name}")

# COMMAND ----------

# Define base paths for direct access
storage_base = f"wasbs://{{container}}@{storage_account_name}.blob.core.windows.net"

# Define paths for each container/layer
paths = {
    'raw': f"wasbs://raw@{storage_account_name}.blob.core.windows.net",
    'bronze': f"wasbs://bronze@{storage_account_name}.blob.core.windows.net",
    'silver': f"wasbs://silver@{storage_account_name}.blob.core.windows.net",
    'gold': f"wasbs://gold@{storage_account_name}.blob.core.windows.net",
    'reference': f"wasbs://reference@{storage_account_name}.blob.core.windows.net"
}

# Print paths
print("📁 Storage Paths Configured:")
print("="*60)
for layer, path in paths.items():
    print(f"  {layer:12} → {path}")

# COMMAND ----------

# Test listing files in raw container
print("🧪 Testing storage access...")
print("="*60)

try:
    files = dbutils.fs.ls(paths['raw'])
    print(f"✅ Successfully accessed RAW container!")
    print(f"\n📂 Files found ({len(files)}):")
    for file in files:
        size_mb = file.size / (1024*1024)
        print(f"  📄 {file.name:35} {size_mb:>8.2f} MB")
except Exception as e:
    print(f"❌ Error: {str(e)}")

# COMMAND ----------

# Test reading a CSV file
print("🧪 Testing file read...")
print("="*60)

try:
    # Read customers.csv
    df_customers = spark.read.csv(
        f"{paths['raw']}/customers.csv",
        header=True,
        inferSchema=True
    )
    
    print(f"✅ Successfully read customers.csv")
    print(f"   Rows: {df_customers.count():,}")
    print(f"   Columns: {len(df_customers.columns)}")
    
    print(f"\n📊 Schema:")
    df_customers.printSchema()
    
    print(f"\n📋 First 5 rows:")
    display(df_customers.limit(5))
    
except Exception as e:
    print(f"❌ Error: {str(e)}")

# COMMAND ----------

# Test reading JSON file
print("🧪 Testing JSON read...")
print("="*60)

try:
    # Read accounts.json with multiLine option
    df_accounts = spark.read.option("multiLine", "true").json(f"{paths['raw']}/accounts.json")
    
    # Cache to avoid the corrupt record issue
    df_accounts.cache()
    
    print(f"✅ Successfully read accounts.json")
    print(f"   Records: {df_accounts.count():,}")
    print(f"   Columns: {len(df_accounts.columns)}")
    
    print(f"\n📊 Schema:")
    df_accounts.printSchema()
    
    print(f"\n📋 First 3 accounts:")
    df_accounts.select(
        "account_id",
        "customer_id", 
        "account_type",
        "current_balance",
        "account_status"
    ).show(3, truncate=False)
    
except Exception as e:
    print(f"❌ Error: {str(e)}")


# COMMAND ----------

# Helper function to get path
def get_path(layer, file_name=None):
    """
    Get full path for a layer and optional file
    
    Examples:
        get_path('raw', 'customers.csv')
        get_path('bronze', 'customers')
        get_path('silver')
    """
    base = paths[layer]
    if file_name:
        return f"{base}/{file_name}"
    return base

# Test the helper
print("✅ Helper function created!")
print("\nExample usage:")
print(f"  get_path('raw', 'customers.csv')")
print(f"  → {get_path('raw', 'customers.csv')}")

# COMMAND ----------

"""
BRONZE LAYER INGESTION
Purpose: Load raw data from ADLS Gen2 into Bronze Delta Lake tables
Philosophy: Preserve data exactly as received, add metadata for lineage
"""

from pyspark.sql.functions import *
from pyspark.sql.types import *
from datetime import datetime

print("🏦 BRONZE LAYER INGESTION")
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
raw_path = f"wasbs://raw@{storage_account_name}.blob.core.windows.net"
bronze_path = f"wasbs://bronze@{storage_account_name}.blob.core.windows.net"

# Ingestion metadata
ingestion_id = datetime.now().strftime("%Y%m%d_%H%M%S")
ingestion_timestamp = current_timestamp()

print(f"✅ Configuration loaded")
print(f"   Raw Path: {raw_path}")
print(f"   Bronze Path: {bronze_path}")
print(f"   Ingestion ID: {ingestion_id}")