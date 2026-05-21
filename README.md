# Enterprise Data Lakehouse using Microsoft Fabric

## Bootcamp Project - 4

## Project Overview

This project implements an **Enterprise Data Lakehouse using Microsoft Fabric** to unify structured and semi-structured data for analytics. In this solution, raw business data such as customers, products, and orders are generated as CSV files, while web activity data is generated as JSON to represent semi-structured website logs. These raw files are stored in **OneLake** inside a Fabric Lakehouse. A Fabric **Data Pipeline** loads the structured CSV files into Bronze Delta tables, and Spark notebooks are used to convert web logs into a Bronze table, clean and transform Bronze data into Silver tables, and create business-ready Gold tables. The Gold tables are then used to create a Power BI dashboard showing sales, customer, product, and web activity insights.

---

## Problem Statement

A large organization wants to build a modern data lakehouse architecture using Microsoft Fabric to unify structured and unstructured/semi-structured data for advanced analytics.

---

## Tools and Technologies Used

- Microsoft Fabric
- OneLake
- Fabric Lakehouse
- Fabric Data Pipelines
- Fabric Spark Notebooks
- Delta Lake
- T-SQL / SQL Analytics Endpoint
- Power BI

---

## Workspace and Item Names

| Item | Name |
|---|---|
| Workspace | `WS_Enterprise_Lakehouse_Vishnu` |
| Lakehouse | `LH_EnterpriseRetail` |
| Notebook 1 | `NB_00_Create_Raw_Source_Files` |
| Notebook 2 | `NB_01_Bronze_To_Silver` |
| Notebook 3 | `NB_02_Silver_To_Gold` |
| Pipeline | `PL_Enterprise_Lakehouse_Main` |
| Semantic Model | `SM_Enterprise_Lakehouse` |
| Power BI Report | `RPT_Enterprise_Lakehouse_Insights` |

---

## Lakehouse Architecture Flow

```mermaid
flowchart TD
    A[Raw Source Data] --> B[OneLake / Lakehouse Files]

    B --> C1[Customers CSV]
    B --> C2[Products CSV]
    B --> C3[Orders CSV]
    B --> C4[Web Logs JSON]

    C1 --> D1[Copy Activity]
    C2 --> D2[Copy Activity]
    C3 --> D3[Copy Activity]
    C4 --> D4[Spark Read JSON]

    D1 --> E[Bronze Delta Tables]
    D2 --> E
    D3 --> E
    D4 --> E

    E --> F[Bronze to Silver Notebook]
    F --> G[Silver Delta Tables]

    G --> H[Silver to Gold Notebook]
    H --> I[Gold Delta Tables]

    I --> J[SQL Analytics Endpoint]
    I --> K[Power BI Semantic Model]
    K --> L[Power BI Dashboard]
```

---

## Medallion Architecture Used

| Layer | Description |
|---|---|
| Raw | Original CSV and JSON files stored in OneLake Files area |
| Bronze | Raw data loaded into Delta tables with minimal changes |
| Silver | Cleaned and standardized data with null handling, duplicate removal, and type conversion |
| Gold | Business-ready aggregated tables used for Power BI reporting |

---

## Data Sources

The project uses four source datasets.

| Source | Format | Description |
|---|---|---|
| Customers | CSV | Customer master data |
| Products | CSV | Product master data |
| Orders | CSV | Transaction/order data |
| Web Logs | JSON | Semi-structured website activity data |

The reason `web_logs` is stored as JSON is to demonstrate that the Fabric Lakehouse can handle both structured and semi-structured data.

---

# Notebook 1: `NB_00_Create_Raw_Source_Files`

This notebook creates sample raw files inside the Lakehouse `Files/raw` folder.

## Purpose

- Create customer data
- Create product data
- Create order data
- Create website activity data
- Store customers, products, and orders as CSV
- Store web logs as JSON

## Code

```python
from pyspark.sql import functions as F
from datetime import date, timedelta
import random

random.seed(42)

# -----------------------------
# 1. Customers source data
# -----------------------------
customers_data = [
    (1, "Aarav Patel", "Ontario", "Retail", "2025-11-10"),
    (2, "Sophia Brown", "Ontario", "Corporate", "2025-11-15"),
    (3, "Liam Wilson", "Quebec", "Retail", "2025-11-20"),
    (4, "Noah Singh", "Alberta", "Corporate", "2025-11-25"),
    (5, "Emma Johnson", "British Columbia", "Retail", "2025-12-01"),
    (6, "Olivia Martin", "Ontario", "Retail", "2025-12-03"),
    (7, "Mason Lee", "Quebec", "Small Business", "2025-12-05"),
    (8, "Ava Thomas", "Ontario", "Corporate", "2025-12-07"),
    (9, "Ethan Davis", "Alberta", "Retail", "2025-12-09"),
    (10, "Mia Clark", "British Columbia", "Small Business", "2025-12-11"),
    (11, "Lucas Hall", "Ontario", "Retail", "2025-12-13"),
    (12, "Isabella Young", "Quebec", "Corporate", "2025-12-15"),
    (13, "Logan King", "Ontario", "Retail", "2025-12-17"),
    (14, "Amelia Wright", "Alberta", "Small Business", "2025-12-19"),
    (15, "James Scott", "British Columbia", "Retail", "2025-12-21")
]

customers_df = spark.createDataFrame(
    customers_data,
    ["customer_id", "customer_name", "province", "segment", "signup_date"]
)

# -----------------------------
# 2. Products source data
# -----------------------------
products_data = [
    (101, "Laptop", "Electronics", 1200.00),
    (102, "Monitor", "Electronics", 350.00),
    (103, "Keyboard", "Accessories", 80.00),
    (104, "Mouse", "Accessories", 45.00),
    (105, "Office Chair", "Furniture", 275.00),
    (106, "Desk", "Furniture", 500.00),
    (107, "Headphones", "Electronics", 150.00),
    (108, "Webcam", "Accessories", 95.00)
]

products_df = spark.createDataFrame(
    products_data,
    ["product_id", "product_name", "category", "unit_price"]
)

# -----------------------------
# 3. Orders source data
# Includes nulls and duplicate rows for cleaning demo
# -----------------------------
orders_data = []

for order_id in range(1, 81):
    customer_id = random.choice([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, None])
    product_id = random.choice([101, 102, 103, 104, 105, 106, 107, 108])
    quantity = random.choice([1, 1, 2, 2, 3, 4, None])
    order_date = date(2026, 1, 1) + timedelta(days=random.randint(0, 80))
    channel = random.choice(["Online", "Store", "Partner"])

    orders_data.append((order_id, customer_id, product_id, quantity, order_date.isoformat(), channel))

# Add duplicate and bad records intentionally
orders_data.append(orders_data[5])
orders_data.append((999, None, 101, 2, "2026-03-10", "Online"))
orders_data.append((1000, 3, 102, None, "2026-03-11", "Store"))

orders_df = spark.createDataFrame(
    orders_data,
    ["order_id", "customer_id", "product_id", "quantity", "order_date", "channel"]
)

# -----------------------------
# 4. Web logs source data
# Semi-structured JSON-style website activity data
# -----------------------------
web_logs_data = []

for event_id in range(1, 61):
    customer_id = random.choice([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, None])
    event_type = random.choice(["page_view", "product_view", "add_to_cart", "checkout"])
    device = random.choice(["Mobile", "Desktop", "Tablet"])
    event_date = date(2026, 1, 1) + timedelta(days=random.randint(0, 80))

    web_logs_data.append((event_id, customer_id, event_type, device, event_date.isoformat()))

web_logs_df = spark.createDataFrame(
    web_logs_data,
    ["event_id", "customer_id", "event_type", "device", "event_date"]
)

# -----------------------------
# 5. Write raw files into OneLake Files area
# -----------------------------
customers_df.coalesce(1).write.mode("overwrite").option("header", "true").csv("Files/raw/customers")
products_df.coalesce(1).write.mode("overwrite").option("header", "true").csv("Files/raw/products")
orders_df.coalesce(1).write.mode("overwrite").option("header", "true").csv("Files/raw/orders")
web_logs_df.coalesce(1).write.mode("overwrite").json("Files/raw/web_logs")

print("Raw source files created successfully.")

display(customers_df)
display(products_df)
display(orders_df.limit(10))
display(web_logs_df.limit(10))
```

---

## Explanation of Important Code

### `coalesce(1)`

`coalesce(1)` reduces the dataframe into one partition before writing. This creates one main output file instead of multiple part files. It is used here because the sample data is small and easier to view.

Example:

```python
customers_df.coalesce(1).write.csv("Files/raw/customers")
```

---

### Bad Records Added Intentionally

```python
orders_data.append(orders_data[5])
orders_data.append((999, None, 101, 2, "2026-03-10", "Online"))
orders_data.append((1000, 3, 102, None, "2026-03-11", "Store"))
```

These records were added intentionally to demonstrate data cleaning.

| Record | Issue |
|---|---|
| `orders_data.append(orders_data[5])` | Duplicate order |
| Customer ID is `None` | Missing customer |
| Quantity is `None` | Missing quantity |

These bad records are removed in the Silver layer.

---

# Fabric Data Pipeline: `PL_Enterprise_Lakehouse_Main`

## Pipeline Flow

```mermaid
flowchart LR
    A[Run_Create_Raw_Source_Files] --> B[Copy_Customers_To_Bronze]
    A --> C[Copy_Products_To_Bronze]
    A --> D[Copy_Orders_To_Bronze]

    B --> E[Run_Bronze_To_Silver]
    C --> E
    D --> E

    E --> F[Run_Silver_To_Gold]
```

## Pipeline Activities

| Activity | Type | Description |
|---|---|---|
| `Run_Create_Raw_Source_Files` | Notebook | Creates raw CSV and JSON files |
| `Copy_Customers_To_Bronze` | Copy Data | Loads customers CSV into Bronze Delta table |
| `Copy_Products_To_Bronze` | Copy Data | Loads products CSV into Bronze Delta table |
| `Copy_Orders_To_Bronze` | Copy Data | Loads orders CSV into Bronze Delta table |
| `Run_Bronze_To_Silver` | Notebook | Cleans Bronze data and creates Silver tables |
| `Run_Silver_To_Gold` | Notebook | Creates Gold business reporting tables |

---

## Copy Activity Settings

### Customers Copy Activity

| Setting | Value |
|---|---|
| Source | Lakehouse Files |
| Folder path | `raw/customers` |
| File format | CSV |
| Wildcard file name | `*.csv` |
| Destination | Lakehouse Table |
| Table name | `dbo.bronze_customers` |
| Table action | Overwrite |

### Products Copy Activity

| Setting | Value |
|---|---|
| Source | Lakehouse Files |
| Folder path | `raw/products` |
| File format | CSV |
| Wildcard file name | `*.csv` |
| Destination | Lakehouse Table |
| Table name | `dbo.bronze_products` |
| Table action | Overwrite |

### Orders Copy Activity

| Setting | Value |
|---|---|
| Source | Lakehouse Files |
| Folder path | `raw/orders` |
| File format | CSV |
| Wildcard file name | `*.csv` |
| Destination | Lakehouse Table |
| Table name | `dbo.bronze_orders` |
| Table action | Overwrite |

---

# Notebook 2: `NB_01_Bronze_To_Silver`

This notebook transforms Bronze data into clean Silver tables.

## Purpose

- Read Bronze Delta tables
- Convert web logs JSON into a Bronze Delta table
- Clean data
- Convert data types
- Remove duplicate rows
- Remove invalid records
- Create Silver Delta tables

---

## Code

```python
from pyspark.sql import functions as F
```

---

## Create Bronze Web Logs Table from JSON

```python
spark.read.json("Files/raw/web_logs") \
    .write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("dbo.bronze_web_logs")

print("bronze_web_logs table created successfully.")
display(spark.table("dbo.bronze_web_logs"))
```

---

## Read Bronze Tables

```python
bronze_customers = spark.table("dbo.bronze_customers")
bronze_products = spark.table("dbo.bronze_products")
bronze_orders = spark.table("dbo.bronze_orders")
bronze_web_logs = spark.table("dbo.bronze_web_logs")
```

---

## Bronze to Silver Transformations

```python
# --------------------------------------------------
# Clean customers
# --------------------------------------------------
silver_customers = (
    bronze_customers
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("signup_date", F.to_date("signup_date"))
    .filter(F.col("customer_id").isNotNull())
    .dropDuplicates(["customer_id"])
)

# --------------------------------------------------
# Clean products
# --------------------------------------------------
silver_products = (
    bronze_products
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("unit_price", F.col("unit_price").cast("decimal(10,2)"))
    .filter(F.col("product_id").isNotNull())
    .filter(F.col("unit_price") > 0)
    .dropDuplicates(["product_id"])
)

# --------------------------------------------------
# Clean orders
# --------------------------------------------------
silver_orders = (
    bronze_orders
    .withColumn("order_id", F.col("order_id").cast("int"))
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("product_id", F.col("product_id").cast("int"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("order_date", F.to_date("order_date"))
    .filter(F.col("order_id").isNotNull())
    .filter(F.col("customer_id").isNotNull())
    .filter(F.col("product_id").isNotNull())
    .filter(F.col("quantity").isNotNull())
    .filter(F.col("quantity") > 0)
    .dropDuplicates(["order_id"])
    .withColumn("order_year", F.year("order_date"))
    .withColumn("order_month", F.month("order_date"))
)

# --------------------------------------------------
# Clean web logs
# Null customer_id is kept because it represents anonymous visitors
# --------------------------------------------------
silver_web_logs = (
    bronze_web_logs
    .withColumn("event_id", F.col("event_id").cast("int"))
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("event_date", F.to_date("event_date"))
    .filter(F.col("event_id").isNotNull())
    .dropDuplicates(["event_id"])
    .withColumn(
        "visitor_type",
        F.when(F.col("customer_id").isNull(), "Anonymous")
         .otherwise("Registered")
    )
)
```

---

## Function to Write Delta Tables

```python
def write_delta_table(df, table_name, partition_cols=None):
    full_table_name = f"dbo.{table_name}"

    spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")

    writer = (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
    )

    if partition_cols:
        writer = writer.partitionBy(*partition_cols)

    writer.saveAsTable(full_table_name)
```

---

## Write Silver Delta Tables

```python
write_delta_table(silver_customers, "silver_customers")
write_delta_table(silver_products, "silver_products")
write_delta_table(silver_orders, "silver_orders", ["order_year", "order_month"])
write_delta_table(silver_web_logs, "silver_web_logs")

print("Silver tables created successfully.")

display(silver_customers)
display(silver_products)
display(silver_orders)
display(silver_web_logs)
```

---

## Bronze to Silver Cleaning Summary

| Table | Cleaning Performed |
|---|---|
| Customers | Converted `customer_id`, converted `signup_date`, removed duplicate customers |
| Products | Converted `product_id`, converted `unit_price`, removed invalid prices |
| Orders | Converted data types, removed null IDs, removed null quantity, removed duplicates, added year/month |
| Web Logs | Converted data types, removed duplicate events, added visitor type |

---

## Partitioning Used

The `silver_orders` table is partitioned by:

```python
["order_year", "order_month"]
```

This means order data is physically organized by year and month. This can improve performance when querying orders by time period.

Example folder structure:

```text
silver_orders/
   order_year=2026/
      order_month=1/
      order_month=2/
      order_month=3/
```

---

# Notebook 3: `NB_02_Silver_To_Gold`

This notebook creates Gold business tables from Silver tables.

## Purpose

- Read Silver tables
- Join orders, customers, and products
- Calculate sales amount
- Create business-level aggregated tables
- Create final reporting tables for Power BI

---

## Code

```python
from pyspark.sql import functions as F
```

---

## Read Silver Tables

```python
silver_customers = spark.table("dbo.silver_customers")
silver_products = spark.table("dbo.silver_products")
silver_orders = spark.table("dbo.silver_orders")
silver_web_logs = spark.table("dbo.silver_web_logs")
```

---

## Create Enriched Orders Data

```python
# --------------------------------------------------
# Join silver tables to create analytics-ready data
# --------------------------------------------------
orders_enriched = (
    silver_orders.alias("o")
    .join(silver_customers.alias("c"), "customer_id", "inner")
    .join(silver_products.alias("p"), "product_id", "inner")
    .withColumn("sales_amount", F.col("quantity") * F.col("unit_price"))
)

display(orders_enriched)
```

### Explanation

This joins:

```text
silver_orders + silver_customers + silver_products
```

It creates one complete table with order, customer, and product details.

The new column is:

```text
sales_amount = quantity * unit_price
```

---

## Create Gold Tables

```python
# --------------------------------------------------
# Gold table 1: Sales summary by province and category
# --------------------------------------------------
gold_sales_summary = (
    orders_enriched
    .groupBy("province", "category", "order_year", "order_month")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").alias("units_sold"),
        F.round(F.sum("sales_amount"), 2).alias("total_sales")
    )
    .orderBy("province", "category", "order_year", "order_month")
)

# --------------------------------------------------
# Gold table 2: Customer metrics
# --------------------------------------------------
gold_customer_metrics = (
    orders_enriched
    .groupBy("customer_id", "customer_name", "province", "segment")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.round(F.sum("sales_amount"), 2).alias("customer_total_sales"),
        F.round(F.avg("sales_amount"), 2).alias("average_order_value")
    )
    .orderBy(F.desc("customer_total_sales"))
)

# --------------------------------------------------
# Gold table 3: Product metrics
# --------------------------------------------------
gold_product_metrics = (
    orders_enriched
    .groupBy("product_id", "product_name", "category")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").alias("total_units_sold"),
        F.round(F.sum("sales_amount"), 2).alias("product_total_sales")
    )
    .orderBy(F.desc("product_total_sales"))
)

# --------------------------------------------------
# Gold table 4: Web activity summary
# --------------------------------------------------
gold_web_activity = (
    silver_web_logs.alias("w")
    .join(silver_customers.alias("c"), "customer_id", "left")
    .withColumn("province", F.coalesce(F.col("province"), F.lit("Unknown")))
    .groupBy("event_type", "device", "province", "visitor_type")
    .agg(
        F.countDistinct("event_id").alias("total_events"),
        F.countDistinct("customer_id").alias("unique_registered_customers")
    )
    .orderBy(F.desc("total_events"))
)
```

---

## Write Gold Delta Tables

```python
def write_delta_table(df, table_name):
    full_table_name = f"dbo.{table_name}"

    spark.sql(f"DROP TABLE IF EXISTS {full_table_name}")

    df.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(full_table_name)
```

```python
write_delta_table(gold_sales_summary, "gold_sales_summary")
write_delta_table(gold_customer_metrics, "gold_customer_metrics")
write_delta_table(gold_product_metrics, "gold_product_metrics")
write_delta_table(gold_web_activity, "gold_web_activity")

print("Gold analytics tables created successfully.")

display(gold_sales_summary)
display(gold_customer_metrics)
display(gold_product_metrics)
display(gold_web_activity)
```

---

## Gold Tables Created

| Gold Table | Purpose |
|---|---|
| `gold_sales_summary` | Sales summary by province, category, year, and month |
| `gold_customer_metrics` | Customer-level sales and order metrics |
| `gold_product_metrics` | Product-level sales and unit performance |
| `gold_web_activity` | Website activity summary by event type, device, province, and visitor type |

---

# Data Validation

## Validation Notebook Code

```python
from pyspark.sql import functions as F

bronze_orders_count = spark.table("dbo.bronze_orders").count()
silver_orders_count = spark.table("dbo.silver_orders").count()

bronze_customers_count = spark.table("dbo.bronze_customers").count()
silver_customers_count = spark.table("dbo.silver_customers").count()

bronze_products_count = spark.table("dbo.bronze_products").count()
silver_products_count = spark.table("dbo.silver_products").count()

validation_data = [
    ("orders", bronze_orders_count, silver_orders_count, bronze_orders_count - silver_orders_count),
    ("customers", bronze_customers_count, silver_customers_count, bronze_customers_count - silver_customers_count),
    ("products", bronze_products_count, silver_products_count, bronze_products_count - silver_products_count)
]

validation_df = spark.createDataFrame(
    validation_data,
    ["table_name", "raw_count", "processed_count", "rejected_or_removed_count"]
)

validation_df = validation_df.withColumn(
    "validation_status",
    F.when(F.col("processed_count") <= F.col("raw_count"), "Passed").otherwise("Failed")
)

validation_df.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("dbo.dq_validation_log")

display(validation_df)
```

---

## Validation Explanation

The validation process compares Bronze row counts with Silver row counts.

| Validation | Purpose |
|---|---|
| Bronze count | Shows raw ingested data count |
| Silver count | Shows cleaned processed data count |
| Rejected count | Shows records removed during cleaning |
| Validation status | Shows whether transformation passed or failed |

---

# Delta Lake Version History

Delta tables store transaction history. This helps verify versioning.

## Code

```python
display(spark.sql("DESCRIBE HISTORY dbo.silver_orders"))
display(spark.sql("DESCRIBE HISTORY dbo.gold_sales_summary"))
```

## Explanation

`DESCRIBE HISTORY` shows the version history of the Delta table, including when it was created, overwritten, or modified.

This proves that Delta Lake versioning is enabled for the Silver and Gold tables.

---

# SQL Analytics Endpoint Validation

After creating tables, the SQL Analytics Endpoint can be used to validate results with T-SQL.

## Row Count Validation Query

```sql
SELECT 
    'bronze_orders' AS table_name,
    COUNT(*) AS row_count
FROM bronze_orders

UNION ALL

SELECT 
    'silver_orders' AS table_name,
    COUNT(*) AS row_count
FROM silver_orders

UNION ALL

SELECT 
    'gold_sales_summary' AS table_name,
    COUNT(*) AS row_count
FROM gold_sales_summary;
```

---

## Top Sales Query

```sql
SELECT TOP 10
    province,
    category,
    order_year,
    order_month,
    total_orders,
    units_sold,
    total_sales
FROM gold_sales_summary
ORDER BY total_sales DESC;
```

---

## Top Customers Query

```sql
SELECT TOP 10
    customer_name,
    province,
    segment,
    total_orders,
    customer_total_sales,
    average_order_value
FROM gold_customer_metrics
ORDER BY customer_total_sales DESC;
```

---

# Power BI Dashboard

A Power BI semantic model was created using only the Gold tables.

## Semantic Model

Semantic model name:

```text
SM_Enterprise_Lakehouse
```

Tables included:

```text
gold_sales_summary
gold_customer_metrics
gold_product_metrics
gold_web_activity
```

## Power BI Report

Report name:

```text
RPT_Enterprise_Lakehouse_Insights
```

---

## Power BI Visuals Created

| Visual | Gold Table Used | Fields |
|---|---|---|
| Total Sales Card | `gold_sales_summary` | `total_sales` |
| Total Orders Card | `gold_sales_summary` | `total_orders` |
| Sales by Category | `gold_sales_summary` | `category`, `total_sales` |
| Sales by Province | `gold_sales_summary` | `province`, `total_sales` |
| Top Customers Table | `gold_customer_metrics` | `customer_name`, `province`, `segment`, `total_orders`, `customer_total_sales`, `average_order_value` |
| Product Performance Table | `gold_product_metrics` | `product_name`, `category`, `total_units_sold`, `product_total_sales` |
| Web Activity by Device | `gold_web_activity` | `device`, `total_events` |

---

## Dashboard Layout

```text
Top Row:
[Total Sales] [Total Orders]

Middle Row:
[Sales by Category] [Sales by Province] [Web Activity by Device]

Bottom Row:
[Top Customers Table] [Product Performance Table]
```

---

# Final Lakehouse Tables

## Raw Files

| Folder | Format |
|---|---|
| `Files/raw/customers` | CSV |
| `Files/raw/products` | CSV |
| `Files/raw/orders` | CSV |
| `Files/raw/web_logs` | JSON |

## Bronze Tables

```text
dbo.bronze_customers
dbo.bronze_products
dbo.bronze_orders
dbo.bronze_web_logs
```

## Silver Tables

```text
dbo.silver_customers
dbo.silver_products
dbo.silver_orders
dbo.silver_web_logs
```

## Gold Tables

```text
dbo.gold_sales_summary
dbo.gold_customer_metrics
dbo.gold_product_metrics
dbo.gold_web_activity
```

---

# End-to-End Process

## Step 1: Create Fabric Workspace

Created workspace:

```text
WS_Enterprise_Lakehouse_Vishnu
```

## Step 2: Create Lakehouse

Created Lakehouse:

```text
LH_EnterpriseRetail
```

## Step 3: Generate Raw Data

Notebook used:

```text
NB_00_Create_Raw_Source_Files
```

Output:

```text
Files/raw/customers
Files/raw/products
Files/raw/orders
Files/raw/web_logs
```

## Step 4: Ingest CSV Data to Bronze

Pipeline copy activities loaded:

```text
customers CSV -> bronze_customers
products CSV -> bronze_products
orders CSV -> bronze_orders
```

## Step 5: Convert Web Logs JSON to Bronze

Notebook created:

```text
web_logs JSON -> bronze_web_logs
```

## Step 6: Transform Bronze to Silver

Notebook used:

```text
NB_01_Bronze_To_Silver
```

Created:

```text
silver_customers
silver_products
silver_orders
silver_web_logs
```

## Step 7: Transform Silver to Gold

Notebook used:

```text
NB_02_Silver_To_Gold
```

Created:

```text
gold_sales_summary
gold_customer_metrics
gold_product_metrics
gold_web_activity
```

## Step 8: Validate Data

Validation completed using:

```text
dq_validation_log
SQL Analytics Endpoint
DESCRIBE HISTORY
```

## Step 9: Create Power BI Dashboard

Power BI report created using Gold tables through a semantic model.

---

# What is a Semantic Model?

A semantic model is a reporting layer between the Lakehouse Gold tables and Power BI visuals.

Project flow:

```text
Gold Delta Tables
        ↓
Semantic Model
        ↓
Power BI Report
```

The semantic model helps Power BI understand which fields are measures, dimensions, and values for reporting.

---

# Key Concepts Used

## Delta Table

A Delta table stores data with transaction logs and version history. In this project, all Bronze, Silver, and Gold tables are Delta tables.

## Partitioning

Partitioning means organizing table data into folders based on column values. In this project, `silver_orders` is partitioned by `order_year` and `order_month`.

## `countDistinct`

`countDistinct()` counts only unique values. It is used to avoid counting duplicate order IDs or event IDs.

Example:

```python
F.countDistinct("order_id").alias("total_orders")
```

## `F.col`

`F.col()` is used to refer to a dataframe column in PySpark.

Example:

```python
F.col("customer_id")
```

## `withColumn`

`withColumn()` is used to create or update a column.

Example:

```python
.withColumn("sales_amount", F.col("quantity") * F.col("unit_price"))
```

---

# Verification and Validation Checklist

| Validation Area | Status |
|---|---|
| Raw files created in OneLake | Completed |
| CSV files loaded into Bronze tables | Completed |
| JSON web logs converted into Bronze table | Completed |
| Bronze to Silver transformation completed | Completed |
| Silver to Gold transformation completed | Completed |
| Delta tables created | Completed |
| Delta history checked | Completed |
| SQL queries executed | Completed |
| Power BI dashboard created | Completed |

---

# Screenshots to Include

Add screenshots in your GitHub repository or project report for:

1. Fabric workspace
2. Lakehouse
3. Raw files under `Files/raw`
4. Bronze tables
5. Silver tables
6. Gold tables
7. Successful pipeline run
8. Notebook output
9. Validation table output
10. Delta history output
11. SQL Analytics Endpoint query result
12. Semantic model
13. Power BI dashboard

---

# Suggested Folder Structure for GitHub

```text
Enterprise-Data-Lakehouse-Fabric-VishnuVarma/
│
├── README.md
│
├── notebooks/
│   ├── NB_00_Create_Raw_Source_Files.ipynb
│   ├── NB_01_Bronze_To_Silver.ipynb
│   └── NB_02_Silver_To_Gold.ipynb
│
├── sql/
│   └── validation_queries.sql
│
├── screenshots/
│   ├── workspace.png
│   ├── lakehouse.png
│   ├── raw_files.png
│   ├── pipeline_success.png
│   ├── bronze_tables.png
│   ├── silver_tables.png
│   ├── gold_tables.png
│   ├── sql_validation.png
│   └── powerbi_dashboard.png
│
└── powerbi/
    └── report_screenshot.png
```

---

# Project Completion Criteria

| Criteria | Completed |
|---|---|
| Fabric Lakehouse implemented | Yes |
| OneLake used for raw data storage | Yes |
| Pipeline created for ingestion and orchestration | Yes |
| Spark notebooks used for transformation | Yes |
| Delta Lake tables created | Yes |
| Bronze, Silver, and Gold layers implemented | Yes |
| Power BI dashboard created | Yes |
| Validation completed | Yes |

---

# Final Project Summary

This project successfully demonstrates a modern enterprise lakehouse architecture using Microsoft Fabric. Raw structured data was stored as CSV files, while semi-structured web activity data was stored as JSON. The data was ingested into Bronze Delta tables, cleaned and standardized into Silver Delta tables, and transformed into Gold business tables for analytics. Data quality validation was performed by comparing raw and processed row counts, and Delta Lake versioning was verified using table history. Finally, a Power BI semantic model and dashboard were created using the Gold tables to provide business insights such as total sales, total orders, sales by category, sales by province, top customers, product performance, and website activity by device.

---

# Author

**Vishnu Varma**

Project: **Enterprise Data Lakehouse using Microsoft Fabric**  
Bootcamp Project - 4
