# E-Commerce Big Data Logistics & SLA Analytics

An end-to-end **Big Data Analytics & Business Intelligence** pipeline built with **Python (Pandas)**, **PySpark**, **MapReduce (Hadoop Streaming style)**, and **Tableau** on the ~100,000-order Brazilian E-Commerce (Olist) dataset. The project transforms raw multi-table JSON/CSV records into cleaned line-item fact tables, distributed machine learning models (`spark.ml`), automated state-level MapReduce KPIs, and interactive executive dashboards for logistics and SLA optimization.

---

## 🏗️ System Architecture & Pipeline Workflow

```text
Raw JSON Sources (Customers, Orders, Order Items)
        │
        ▼
[1. Ingestion & Relational Join — Pandas]
  • Left-joins ~99.4K orders with customer geography & line-item pricing
        │
        ▼
[2. Distributed ETL & Feature Engineering — PySpark]
  • Composite-key deduplication (order_id + order_item_id)
  • Median numerical imputation & domain-aware lag timestamp imputation
  • Order-level feature engineering (freight_share, promised_window_days, num_sellers)
        │
        ├─────────────────────────────────────────────┐
        ▼                                             ▼
[3A. Distributed ML — PySpark MLlib]        [3B. Batch Aggregation — MapReduce]
  • Scenario 1: On-Time vs. Late SLA          • mapper_final.py & reducer_final_.py
    (Logistic Regression & Random Forest)     • Computes state-level avg delivery days
  • Scenario 2: Delivery Duration (Days)      • Outputs avg_delivery_days_by_state.tsv
  • Scenario 3: Freight Cost Estimation
        │                                             │
        └──────────────────────┬──────────────────────┘
                               ▼
          [4. Executive BI Dashboards — Tableau]
            • Headline SLA KPIs, Brazil Geospatial Map,
              Delay Tail Histogram & Monthly Trendlines
```

---

## 📁 Repository Structure

```text
Ecommerce-Big-Data-Logistics-Analytics/
├── assets/
│   ├── mapreduce_cli_output.png         # PowerShell MapReduce execution output
│   ├── tableau_kpi_dashboard.png        # SLA & monthly trend dashboard
│   └── tableau_regional_map.png         # Geospatial Brazil delivery performance map
├── notebooks/
│   └── Big_Data_Analytics_Pipeline.ipynb # Full Pandas + PySpark ETL, EDA & ML notebook
├── mapreduce/
│   ├── mapper_final.py                  # Streaming mapper (emits state, delivery_days, 1)
│   ├── reducer_final_.py                # Streaming reducer (aggregates state averages)
│   └── avg_delivery_days_by_state.tsv   # Generated state-level logistics KPIs
├── docs/
│   └── Technical_Report.md              # Cleaned & structured technical report
└── README.md
```

---

## 🔧 Technical Implementation Details

### 1. Data Preparation & Distributed ETL (`PySpark`)
- **Relational Integration:** Merged `orders_dataset`, `customers_dataset`, and `order_items_dataset` (`99,441` unique orders) into a unified line-item fact table.
- **Deduplication & Integrity:** Removed duplicate records using composite keys (`order_id`, `order_item_id`) and generated deterministic SHA-256 surrogate tokens for missing line-item identifiers to preserve order-level integrity without fabricating entities.
- **Domain-Aware Timestamp Imputation:**
  - Standardized ISO timestamps (`T`/`Z` token stripping) and computed empirical median operational lags (`order_purchase_timestamp` $\rightarrow$ `order_approved_at` $\rightarrow$ `order_delivered_carrier_date` $\rightarrow$ `order_delivered_customer_date`) to impute missing timestamps for delivered orders.
  - Preserved non-delivered order semantics by assigning a sentinel timestamp (`2000-01-01 00:00:00`) to undelivered records rather than dropping them.
- **Order-Level Feature Engineering:** Engineered `order_value`, `freight_share` ($\text{freight} / \text{order\_value}$), `avg_item_price`, `items_count`, `num_sellers`, `promised_handling_hours`, `promised_window_days`, `order_month`, and `order_dow`.

### 2. MapReduce State-Level KPI Automation (`mapreduce/`)
Implemented a portable, Hadoop-Streaming-compatible MapReduce pipeline using Python `stdin`/`stdout` streams:
- **`mapper_final.py`:** Parses cleaned CSV rows and emits `customer_state \t delivery_days \t 1` for valid non-negative delivery durations.
- **`reducer_final_.py`:** Aggregates total delivery days and order counts per state key, outputting `state \t avg_delivery_days \t total_orders` to feed Tableau's geospatial layer.

### 3. Predictive Modeling Scenarios (`PySpark MLlib`)
Built modular `Pipeline` workflows (`StringIndexer` $\rightarrow$ `VectorAssembler` $\rightarrow$ Estimator) across an `80/20` train-test split (`seed=42`):
- **Scenario 1 — On-Time vs. Late Delivery Classification:** Addressed class imbalance via inverse-frequency instance weighting (`cls_weight`). The **Random Forest Classifier** (`100` trees, `maxDepth=10`) achieved **~0.73 AUC** and **~78% accuracy**, identifying multi-seller orders, high freight share, and tight promised delivery windows as primary delay drivers.
- **Scenario 2 — Delivery Duration Regression:** Predicted end-to-end delivery time in days using Linear Regression and Random Forest Regressor (`60` trees, `maxDepth=8`).
- **Scenario 3 — Freight Cost Estimation:** Modeled total order freight charges (`sum_freight`) across item counts, seller counts, order value, and destination state.

---

## 📊 Key Logistics & Business Insights

- **Regional SLA Disparities:** Southeastern hubs such as **São Paulo (`SP`)** achieved the fastest average delivery times, whereas remote northern states—specifically **Amazonas (`AM`, `26.39` days)** and **Amapá (`AP`, `28.21` days)**—experienced severe transit bottlenecks requiring carrier SLA renegotiation.
- **Long-Tail Delay Risk:** While most orders clustered near the median transit window, the delivery-day histogram revealed a pronounced right-skewed tail of extreme delays driving customer dissatisfaction.
- **Seasonality & Proactive Flagging:** Monthly on-time delivery rates dipped consistently during peak holiday volume, demonstrating the value of deploying the Random Forest classifier at order approval to flag high-risk shipments for expedited routing or adjusted delivery estimates.

---

## 🚀 Getting Started

### Prerequisites
```bash
pip install pyspark pandas numpy
```
*(Ensure Java 8/11/17 is installed and `JAVA_HOME` is configured for PySpark.)*

### Running the MapReduce Job Locally
On Linux/macOS (Bash):
```bash
cat final_dataset_big_data.csv | python3 mapreduce/mapper_final.py | sort | python3 mapreduce/reducer_final_.py > mapreduce/avg_delivery_days_by_state.tsv
```

On Windows (PowerShell):
```powershell
Get-Content .\final_dataset_big_data.csv | python .\mapreduce\mapper_final.py | Sort-Object | python .\mapreduce\reducer_final_.py | Out-File -Encoding utf8 .\mapreduce\avg_delivery_days_by_state.tsv
```

### Running the PySpark Notebook
1. Download the public [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (or use the pre-processed dataset).
2. Open `notebooks/Big_Data_Analytics_Pipeline.ipynb` in Jupyter Lab, VS Code, or Google Colab and execute the cells sequentially.
