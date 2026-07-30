# Automated Sales Report Pipeline

> **Scenario:** A restaurant ops team receives three messy CSV exports from their POS system every week. Someone manually cleans them in Excel for two hours, makes mistakes, and emails a report. This pipeline automates the entire process.

## What It Does

```
Raw CSV Exports → Clean → SQLite → Business Analytics → Summary Report
     (messy)        ↓        ↓           ↓                  ↓
   31K rows     standardized  3 tables   9 queries      CSV export
```

### Input: Raw POS Data (messy)

| File | Rows | Problems |
|------|-----:|----------|
| `customers.csv` | 500 | Emails with " AT " instead of @, missing phones, 5 date formats |
| `orders.csv` | 8,050 | Duplicate entries, inconsistent payment methods, mixed-case statuses |
| `order_items.csv` | 23,038 | 39 category variants for 8 real categories, leading-space column names |

### Output: Clean Database + Report

- **SQLite database** with indexed tables and proper data types
- **9 business analytics queries** answering real operational questions
- **Formatted CSV report** ready for management review
- **Cleaned CSVs** for downstream use

## Business Questions Answered

1. **Overall performance** — Total revenue, order count, average order value, total tips
2. **Monthly trends** — Revenue and order volume by month
3. **Day-of-week analysis** — Which days drive the most revenue?
4. **Category breakdown** — Revenue by menu category (wine, food, cocktails, etc.)
5. **Top 10 items** — Best-selling items by revenue
6. **Server performance** — Revenue, order volume, and tip percentage by server
7. **Shift analysis** — Lunch vs dinner performance comparison
8. **Customer segmentation** — One-time vs occasional vs regular vs VIP customers
9. **Payment methods** — Revenue breakdown by payment type

## Tech Stack

- **Python** — Core language
- **Pandas** — Data cleaning, transformation, analysis
- **SQLite** — Relational database with indexed tables
- **SQL** — Joins, aggregations, window functions, CTEs

## How to Run

```bash
# 1. Clone the repo
git clone https://github.com/lanasterling26/sales-pipeline.git
cd sales-pipeline

# 2. Create virtual environment
python3 -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# 3. Install dependencies
pip install pandas faker

# 4. Generate sample data (creates realistic messy CSVs)
python generate_data.py

# 5. Run the pipeline
python etl_pipeline.py
```

### Output Location

```
data/raw/           ← Generated messy CSVs
data/clean/         ← Cleaned CSVs after pipeline
data/mark_restaurant.db  ← SQLite database
reports/            ← Formatted summary report
```

## Data Cleaning Highlights

| Problem | Solution |
|---------|----------|
| 39 category variants (e.g., "btg wine", "BTG-wine", "Wine BTG") | Dictionary mapping → 8 canonical categories |
| 9 payment methods (e.g., " visa", "VISA", "master card") | Case normalization + lookup table → 5 clean values |
| 5 date formats mixed in same column | `pd.to_datetime(format='mixed')` |
| 68 duplicate orders | Deduplication on customer_id + order_date + server_name |
| Emails with " AT " instead of @ | String replacement + lowercasing |
| Mixed-case order statuses | Upper-case normalization |
| Leading spaces in column headers | `columns.str.strip()` |

## Sample Output

```
--- OVERALL ---
total_revenue: $1,550,049
total_orders: 6,773
avg_order_value: $228.86

--- REVENUE BY CATEGORY ---
Bottle Wine:  $875,177  (56%)
Mains:        $222,110  (14%)
Starters:     $120,827  (8%)
BTG Wine:      $96,656  (6%)
Cocktail:      $95,683  (6%)
```

## Key Insights

- Bottle wine accounts for **56% of total revenue** — the wine program is the revenue engine
- Top 7 items by revenue are all bottle wines from the BTG program
- **VIP customers (16+ visits)** represent 29% of revenue despite being only 21% of the customer base
- Tip percentage averages **4.9%** across all servers, ranging from 4.2% to 5.9%

## Project Structure

```
sales-pipeline/
├── generate_data.py      # Synthetic data generator (creates messy CSVs)
├── etl_pipeline.py       # Main ETL pipeline (load → clean → SQL → analytics → report)
├── data/
│   ├── raw/              # Messy input CSVs
│   ├── clean/            # Cleaned output CSVs
│   └── mark_restaurant.db
├── reports/              # Generated summary reports
├── README.md
└── .gitignore
```

## Author

**Rafael Troche** — [GitHub](https://github.com/lanasterling26) · [Portfolio](https://lanasterling.com)
