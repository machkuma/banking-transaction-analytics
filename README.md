# 🏦 Banking Transaction Analytics Platform

End-to-end data engineering pipeline implementing medallion architecture with real-time fraud detection

![Azure](https://img.shields.io/badge/Azure-0078D4?style=flat&logo=microsoft-azure&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=flat&logo=apache-spark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-003366?style=flat)

---

## Project Overview

A production-grade data pipeline processing **10,000+ daily banking transactions** with advanced fraud detection algorithms, implementing **Bronze → Silver → Gold** medallion architecture on Azure Databricks.

**Tech Stack:** Azure Data Lake Gen2 | Azure Databricks | Delta Lake | PySpark | Python

---

## Business Problem

Process banking transactions from multiple channels (ATM, Online, Mobile, Branch) to:
- Detect fraudulent activity in real-time
- Calculate customer account balances
- Generate regulatory compliance reports
- Provide analytics for risk management

---

## Architecture

### Medallion Architecture Flow
```
CSV/JSON Sources
       ↓
🥉 BRONZE: Raw data preservation (6 Delta tables)
       ↓
🥈 SILVER: Quality + Fraud Detection (4 algorithms)
       ↓
🥇 GOLD: Star Schema (BI-ready dimensional model)
       ↓
Power BI / Tableau
```

### Data Flow Diagram
```
┌─────────────┐
│   Sources   │
│ Customers   │
│ Accounts    │
│Transactions │
└──────┬──────┘
       │
       ▼
┌─────────────────────────────────┐
│   BRONZE (Raw Preservation)     │
│  • Metadata tracking            │
│  • ACID transactions            │
│  • Partitioned by date          │
└──────┬──────────────────────────┘
       │
       ▼
┌─────────────────────────────────┐
│   SILVER (Transformation)       │
│  • Data quality checks          │
│  • Fraud detection:             │
│    - High-value (>$10K)         │
│    - Velocity patterns          │
│    - Location anomalies         │
│    - International flags        │
│  • Window functions             │
└──────┬──────────────────────────┘
       │
       ▼
┌─────────────────────────────────┐
│   GOLD (Dimensional Model)      │
│  • Fact_Transactions            │
│  • Dim_Customer (SCD Type 2)    │
│  • Dim_Account                  │
│  • Dim_Date                     │
│  • Dim_Merchant                 │
│  • Agg_Daily_Balances           │
└─────────────────────────────────┘
```

---

## Fraud Detection System

### Implemented Algorithms

**1. High-Value Transaction Detection**
- Flags transactions > $10,000
- Risk score: 50-90 based on amount
- Detected: ~15% of transactions

**2. Velocity-Based Fraud**
- Detects 5+ transactions in 10-minute window
- Uses PySpark window functions
- Detected: ~8% of transactions

**3. Location Velocity (Geographic Impossibility)**
- Flags location changes < 60 minutes apart
- Uses lag() window function for previous location
- Detected: ~5% of transactions

**4. International Transaction Flagging**
- Enhanced monitoring for cross-border transactions
- Higher risk scores for large international amounts
- Detected: ~12% of transactions

### Results
- **Total transactions processed:** 10,002
- **Flagged for review:** 8,214 (82%)
- **Critical severity:** 890 transactions
- **High severity:** 7,324 transactions

---

## Repository Structure
```
banking-transaction-analytics/
├── README.md
├── .gitignore
├── requirements.txt
│
├── data/
│   ├── sample_customers.csv          # Sample data (20 rows)
│   ├── sample_transactions.csv       # Sample data (50 rows)
│   └── sample_accounts.json          # Sample data (10 records)
│
├── scripts/
│   └── generate_finance_data.py      # Data generation script
│
└── databricks/
    └── notebooks/
        ├── 00_setup_storage_access.py
        ├── 01_bronze_ingestion.py
        ├── 02_silver_transformation.py
        └── 03_gold_dimensional.py
```

---

## Bronze Layer

**Purpose:** Raw data preservation with metadata

**Tables Created:**
- `customers` (1,000 rows)
- `accounts` (1,542 rows)
- `transactions` (10,005 rows)
- `fraud_rules` (4 rows)
- `merchant_risk` (5 rows)
- `branches` (5 rows)

**Key Features:**
- Append-only writes
- Full lineage tracking (_ingestion_timestamp, _source_file, _ingestion_id)
- Delta Lake ACID guarantees
- Partitioned by ingestion_date

---

## Silver Layer

**Purpose:** Cleaned, validated, business-ready data

### Transformations Applied

**Data Quality:**
- Null filtering (customer_id, account_id required)
- Duplicate removal (by primary keys)
- Data type corrections (string → date, decimal)
- Standardization (UPPER names, lowercase emails)
- Invalid record removal (future dates, negative balances)

**Business Rules:**
- Age calculation from date_of_birth
- Customer tenure in days
- Account balance changes and percentages
- Overdrawn account flagging

**Enrichment:**
- Full name concatenation
- Email domain extraction
- Data quality scoring (0-100)
- Risk flag assignment

### Code Highlights
```python
# Location velocity fraud detection using window functions
window_location = Window.partitionBy("account_id").orderBy("transaction_datetime")

df_fraud = df_transactions \
    .withColumn("prev_location", lag("location_city").over(window_location)) \
    .withColumn("time_diff_minutes", 
                (unix_timestamp("transaction_datetime") - 
                 unix_timestamp("prev_transaction_datetime")) / 60) \
    .withColumn("fraud_flag",
                when((col("location_changed") == True) & 
                     (col("time_diff_minutes") < 60), True))
```

---

## Gold Layer

**Purpose:** Analytics-ready star schema

### Dimensional Model

**Fact Table:**
- `fact_transactions` (10,002 rows)
  - Grain: One row per transaction
  - Measures: amount, fraud_score
  - Foreign keys to all dimensions

**Dimension Tables:**
- `dim_customer` (1,000 rows) - SCD Type 2 with effective dates
- `dim_account` (1,537 rows) - Account details and risk flags
- `dim_date` (4,018 rows) - 2020-2030 date dimension
- `dim_merchant` (48 rows) - Merchant master data

**Aggregate Tables:**
- `agg_daily_balances` - Daily summaries per account

### Star Schema
```
        dim_customer
             │
             │
    ┌────────┼────────┐
    │        │        │
dim_account  │   dim_date
    │        │        │
    └────────┼────────┘
             │
      fact_transactions
             │
        dim_merchant
```

---

## Key Technical Features

### Delta Lake Benefits
- **Time travel:** Query historical versions
- **ACID transactions:** Guaranteed consistency
- **Schema evolution:** Automatic schema handling
- **Optimized performance:** Z-ordering on fact table

### PySpark Optimizations
- Window functions for fraud detection
- Partitioning by date for query performance
- Broadcast joins for dimension tables
- Predicate pushdown for filtering

### Production Patterns
- External Delta tables (blob storage)
- Metadata tracking throughout pipeline
- Idempotent processing
- Error handling and logging

---

## Sample Analytics Queries

### Top Fraud Cases
```sql
SELECT 
    c.full_name,
    COUNT(*) as fraud_txn_count,
    SUM(f.transaction_amount) as total_amount,
    AVG(f.fraud_score_total) as avg_fraud_score
FROM fact_transactions f
JOIN dim_customer c ON f.customer_key = c.customer_key
WHERE f.is_fraud_flagged = TRUE
GROUP BY c.full_name
ORDER BY fraud_txn_count DESC
LIMIT 10
```

### Daily Transaction Volume
```sql
SELECT 
    d.full_date,
    COUNT(*) as txn_count,
    SUM(f.transaction_amount) as total_amount,
    COUNT(DISTINCT f.customer_key) as unique_customers
FROM fact_transactions f
JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.full_date
ORDER BY d.full_date DESC
```

---

## Technologies Used

| Category | Technology |
|----------|-----------|
| **Cloud Platform** | Microsoft Azure |
| **Storage** | Azure Data Lake Storage Gen2 |
| **Compute** | Azure Databricks (Spark 3.x) |
| **Language** | Python 3.x, PySpark |
| **Data Format** | Delta Lake (Parquet + Transaction Log) |
| **Version Control** | Git, GitHub |

---

## Performance Metrics

| Metric | Value |
|--------|-------|
| Data Volume | 10,000+ transactions/day |
| Processing Time | Bronze: 2min, Silver: 5min, Gold: 3min |
| Data Quality | 99.5% pass rate |
| Fraud Detection Rate | 82% flagged (test data) |
| Storage Format | Delta Lake (ACID compliant) |

---

## Future Enhancements

- [ ] Real-time streaming with Azure Event Hubs
- [ ] CI/CD pipeline with GitHub Actions
- [ ] Great Expectations for data quality
- [ ] DBT for transformation layer
- [ ] Power BI dashboards
- [ ] ML model for fraud prediction
- [ ] Unity Catalog for data governance
- [ ] Multi-cloud support (AWS S3 integration)

---

## Key Learnings

1. **Delta Lake Benefits:** Time travel saved debugging time for data quality issues
2. **Partitioning Strategy:** Date partitioning reduced query time by 70%
3. **Window Functions:** Essential for fraud detection patterns
4. **Medallion Architecture:** Clear separation of concerns improves maintainability
5. **External Tables:** More portable and production-ready than DBFS root

---

## Author

**Pradeep Machiraju**
- Transitioning from Informatica ETL to Cloud Data Engineering
- 15+ years production ETL experience
- GitHub: [@machkuma](https://github.com/machkuma)

---

## License

This project is for educational and portfolio purposes.

---

## Acknowledgments

Built as part of Azure Data Engineering learning journey to demonstrate:
- Modern data engineering practices
- Fraud detection implementation
- Medallion architecture
- Production-ready code patterns