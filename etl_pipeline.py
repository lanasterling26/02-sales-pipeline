"""
THE MARK RESTAURANT — ETL Pipeline (Full)
Project 2: Automated Sales Report Pipeline

Pipeline: Raw CSVs → Clean → SQLite → Analytics → Report

Author: Rafael Troche
"""

import pandas as pd
import sqlite3
import os
from datetime import datetime

# ── PATHS ─────────────────────────────────────────────────────────────
RAW_DIR = "data/raw"
CLEAN_DIR = "data/clean"
DB_PATH = "data/mark_restaurant.db"
REPORT_DIR = "reports"

os.makedirs(CLEAN_DIR, exist_ok=True)
os.makedirs(REPORT_DIR, exist_ok=True)

# ── HELPERS ───────────────────────────────────────────────────────────
def log(step, msg):
    print(f"  [{step}] {msg}")

# ═══════════════════════════════════════════════════════════════════════
# STEP 1: LOAD
# ═══════════════════════════════════════════════════════════════════════
print("=" * 60)
print("STEP 1: LOAD RAW DATA")
print("=" * 60)

customers_raw = pd.read_csv(f"{RAW_DIR}/customers.csv")
orders_raw = pd.read_csv(f"{RAW_DIR}/orders.csv")
items_raw = pd.read_csv(f"{RAW_DIR}/order_items.csv")

log("load", f"customers={len(customers_raw)}, orders={len(orders_raw)}, items={len(items_raw)}")


# ═══════════════════════════════════════════════════════════════════════
# STEP 2: CLEAN
# ═══════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("STEP 2: CLEAN")
print("=" * 60)

# ── 2a: CUSTOMERS ─────────────────────────────────────────────────────
log("clean", "Processing customers...")
customers = customers_raw.copy()

# Fix emails: replace " AT " with @, lowercase
customers['email'] = customers['email'].str.replace(" AT ", "@", regex=False).str.lower().str.strip()
# Trim whitespace from all text columns
for col in ['name', 'city', 'state']:
    customers[col] = customers[col].astype(str).str.strip()
# Standardize state
customers['state'] = customers['state'].str.upper()

# Parse dates — pd.to_datetime handles multiple formats automatically
customers['signup_date'] = pd.to_datetime(customers['signup_date'], errors='coerce', format='mixed')

# Drop rows where critical fields are null
before = len(customers)
customers = customers.dropna(subset=['customer_id', 'name'])
after = len(customers)
log("clean", f"customers: {before} → {after} (dropped {before - after} null IDs/names)")

# Standardize phone (strip non-numeric, format as XXX-XXX-XXXX)
customers['phone'] = customers['phone'].astype(str).str.replace(r'[^\d]', '', regex=True)
customers.loc[customers['phone'] == '', 'phone'] = None
log("clean", f"customers: phone standardized")

# ── 2b: ORDERS ────────────────────────────────────────────────────────
log("clean", "Processing orders...")
orders = orders_raw.copy()

# Fix dates
orders['order_date'] = pd.to_datetime(orders['order_date'], errors='coerce', format='mixed')
log("clean", f"orders: dates parsed ({orders['order_date'].isna().sum()} unparseable → NaT)")

# Standardize shift
orders['shift'] = orders['shift'].str.upper().str.strip()
orders['shift'] = orders['shift'].replace({'LUNCH': 'Lunch', 'DINNER': 'Dinner'})
log("clean", f"orders: shifts standardized → {orders['shift'].unique().tolist()}")

# Standardize payment_method — canonical mapping
payment_map = {
    'visa': 'Visa', ' visa': 'Visa', 'VISA': 'Visa',
    'mastercard': 'Mastercard', 'mastercard': 'Mastercard', 'master card': 'Mastercard',
    'amex': 'Amex', 'Amex ': 'Amex',
    'discover': 'Discover',
}
orders['payment_method'] = orders['payment_method'].str.strip().str.lower()
orders['payment_method'] = orders['payment_method'].map(payment_map).fillna(orders['payment_method'].str.title())
log("clean", f"orders: payment methods → {orders['payment_method'].dropna().unique().tolist()}")

# Standardize order_status
orders['order_status'] = orders['order_status'].str.strip().str.upper()
log("clean", f"orders: statuses → {orders['order_status'].dropna().unique().tolist()}")

# Deduplicate — same customer + date + server = likely duplicate (POS double-entry)
before = len(orders)
orders = orders.drop_duplicates(subset=['customer_id', 'order_date', 'server_name'], keep='first')
after = len(orders)
log("clean", f"orders: deduplicated {before} → {after} (removed {before - after} duplicates)")

# Drop orders with unparseable dates
before = len(orders)
orders = orders.dropna(subset=['order_date'])
log("clean", f"orders: dropped {before - after} rows with bad dates, {len(orders)} remaining")


# ── 2c: ORDER ITEMS ───────────────────────────────────────────────────
log("clean", "Processing order items...")
items = items_raw.copy()

# Fix column name (leading space)
items.columns = items.columns.str.strip()

# Standardize category — canonical mapping
category_map = {
    # BTG Wine
    'btg wine': 'BTG Wine', 'wine - btg': 'BTG Wine', 'btg-wine': 'BTG Wine',
    # Bottle Wine
    'bottle wine': 'Bottle Wine', 'btb wine': 'Bottle Wine',
    'wine - bottle': 'Bottle Wine', 'bottle Wine': 'Bottle Wine',
    # Beer
    'beer': 'Beer', 'draft beer': 'Beer',
    # Cocktail
    'cocktail': 'Cocktail', 'signature cocktail': 'Cocktail',
    # Starters
    'starters': 'Starters', 'appetizers': 'Starters', 'food - starters': 'Starters',
    # Mains
    'mains': 'Mains', 'entrees': 'Mains', 'food - mains': 'Mains',
    # Dessert
    'dessert': 'Dessert', 'desserts': 'Dessert', 'food - dessert': 'Dessert',
    # Coffee/Tea
    'coffee': 'Coffee/Tea', 'tea': 'Coffee/Tea', 'coffee/tea': 'Coffee/Tea',
}
items['category'] = items['category'].str.strip().str.lower()
items['category'] = items['category'].map(category_map)
log("clean", f"items: categories standardized → {items['category'].unique().tolist()}")

# Drop items with unknown categories (shouldn't be any after mapping)
before = len(items)
items = items.dropna(subset=['category'])
log("clean", f"items: {before} → {len(items)} (dropped {before - len(items)} unmapped)")


# ═══════════════════════════════════════════════════════════════════════
# STEP 3: LOAD TO SQLITE
# ═══════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("STEP 3: LOAD TO SQLITE")
print("=" * 60)

# Remove old DB if exists
if os.path.exists(DB_PATH):
    os.remove(DB_PATH)

conn = sqlite3.connect(DB_PATH)

customers.to_sql('customers', conn, if_exists='replace', index=False)
orders.to_sql('orders', conn, if_exists='replace', index=False)
items.to_sql('order_items', conn, if_exists='replace', index=False)

# Create indexes for join performance
conn.execute("CREATE INDEX idx_orders_customer ON orders(customer_id)")
conn.execute("CREATE INDEX idx_orders_date ON orders(order_date)")
conn.execute("CREATE INDEX idx_items_order ON order_items(order_id)")
conn.commit()

log("db", f"SQLite DB created: {DB_PATH}")
log("db", f"Tables: customers({len(customers)}), orders({len(orders)}), order_items({len(items)})")


# ═══════════════════════════════════════════════════════════════════════
# STEP 4: ANALYTICS
# ═══════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("STEP 4: BUSINESS ANALYTICS")
print("=" * 60)

results = {}

# ── Q1: Total revenue, orders, AOV ────────────────────────────────────
log("query", "Q1: Overall metrics...")
q1 = pd.read_sql_query("""
    SELECT
        COUNT(*) as total_orders,
        ROUND(SUM(subtotal), 2) as total_revenue,
        ROUND(AVG(subtotal), 2) as avg_order_value,
        ROUND(SUM(tip_amount), 2) as total_tips,
        ROUND(AVG(tip_amount), 2) as avg_tip
    FROM orders
    WHERE order_status = 'COMPLETED'
""", conn)
results['overall'] = q1
print(q1.to_string(index=False))

# ── Q2: Revenue by month ──────────────────────────────────────────────
log("query", "Q2: Revenue by month...")
q2 = pd.read_sql_query("""
    SELECT
        strftime('%Y-%m', order_date) as month,
        COUNT(*) as orders,
        ROUND(SUM(subtotal), 2) as revenue,
        ROUND(AVG(subtotal), 2) as avg_order_value
    FROM orders
    WHERE order_status = 'COMPLETED'
    GROUP BY month
    ORDER BY month
""", conn)
results['monthly'] = q2
print(q2.to_string(index=False))

# ── Q3: Revenue by day of week ────────────────────────────────────────
log("query", "Q3: Revenue by day of week...")
q3 = pd.read_sql_query("""
    SELECT
        CASE cast(strftime('%w', order_date) as integer)
            WHEN 0 THEN 'Sunday'
            WHEN 1 THEN 'Monday'
            WHEN 2 THEN 'Tuesday'
            WHEN 3 THEN 'Wednesday'
            WHEN 4 THEN 'Thursday'
            WHEN 5 THEN 'Friday'
            WHEN 6 THEN 'Saturday'
        END as day_of_week,
        COUNT(*) as orders,
        ROUND(SUM(subtotal), 2) as revenue,
        ROUND(AVG(subtotal), 2) as avg_order_value
    FROM orders
    WHERE order_status = 'COMPLETED'
    GROUP BY day_of_week
    ORDER BY revenue DESC
""", conn)
results['dow'] = q3
print(q3.to_string(index=False))

# ── Q4: Revenue by category ───────────────────────────────────────────
log("query", "Q4: Revenue by category...")
q4 = pd.read_sql_query("""
    SELECT
        category,
        COUNT(*) as items_sold,
        SUM(quantity) as total_units,
        ROUND(SUM(line_total), 2) as revenue,
        ROUND(SUM(line_total) / SUM(quantity), 2) as avg_price_per_unit
    FROM order_items oi
    JOIN orders o ON oi.order_id = o.order_id
    WHERE o.order_status = 'COMPLETED'
    GROUP BY category
    ORDER BY revenue DESC
""", conn)
results['category'] = q4
print(q4.to_string(index=False))

# ── Q5: Top 10 items by revenue ───────────────────────────────────────
log("query", "Q5: Top 10 items...")
q5 = pd.read_sql_query("""
    SELECT
        item_name,
        category,
        SUM(quantity) as total_sold,
        ROUND(SUM(line_total), 2) as revenue
    FROM order_items oi
    JOIN orders o ON oi.order_id = o.order_id
    WHERE o.order_status = 'COMPLETED'
    GROUP BY item_name
    ORDER BY revenue DESC
    LIMIT 10
""", conn)
results['top_items'] = q5
print(q5.to_string(index=False))

# ── Q6: Server performance ────────────────────────────────────────────
log("query", "Q6: Server performance...")
q6 = pd.read_sql_query("""
    SELECT
        server_name,
        COUNT(*) as orders_served,
        ROUND(SUM(subtotal), 2) as revenue,
        ROUND(AVG(subtotal), 2) as avg_order_value,
        ROUND(SUM(tip_amount), 2) as total_tips,
        ROUND(SUM(tip_amount) * 100.0 / SUM(subtotal), 1) as tip_pct
    FROM orders
    WHERE order_status = 'COMPLETED'
    GROUP BY server_name
    ORDER BY revenue DESC
""", conn)
results['servers'] = q6
print(q6.to_string(index=False))

# ── Q7: Revenue by shift (lunch vs dinner) ────────────────────────────
log("query", "Q7: Shift analysis...")
q7 = pd.read_sql_query("""
    SELECT
        shift,
        COUNT(*) as orders,
        ROUND(SUM(subtotal), 2) as revenue,
        ROUND(AVG(subtotal), 2) as avg_order_value,
        ROUND(AVG(tip_amount), 2) as avg_tip
    FROM orders
    WHERE order_status = 'COMPLETED'
    GROUP BY shift
    ORDER BY revenue DESC
""", conn)
results['shift'] = q7
print(q7.to_string(index=False))

# ── Q8: Customer segments (one-time vs repeat) ────────────────────────
log("query", "Q8: Customer segments...")
q8 = pd.read_sql_query("""
    WITH customer_orders AS (
        SELECT customer_id, COUNT(*) as order_count,
               ROUND(SUM(subtotal), 2) as total_spent
        FROM orders
        WHERE order_status = 'COMPLETED'
        GROUP BY customer_id
    )
    SELECT
        CASE
            WHEN order_count = 1 THEN 'One-time'
            WHEN order_count BETWEEN 2 AND 5 THEN 'Occasional (2-5)'
            WHEN order_count BETWEEN 6 AND 15 THEN 'Regular (6-15)'
            WHEN order_count > 15 THEN 'VIP (16+)'
        END as segment,
        COUNT(*) as customers,
        ROUND(SUM(total_spent), 2) as revenue,
        ROUND(AVG(total_spent), 2) as avg_customer_value
    FROM customer_orders
    WHERE customer_id IN (SELECT customer_id FROM customers)
    GROUP BY segment
    ORDER BY revenue DESC
""", conn)
results['segments'] = q8
print(q8.to_string(index=False))

# ── Q9: Payment method breakdown ──────────────────────────────────────
log("query", "Q9: Payment methods...")
q9 = pd.read_sql_query("""
    SELECT
        COALESCE(payment_method, 'Unknown') as payment_method,
        COUNT(*) as orders,
        ROUND(SUM(subtotal), 2) as revenue,
        ROUND(AVG(subtotal), 2) as avg_order_value
    FROM orders
    WHERE order_status = 'COMPLETED'
    GROUP BY payment_method
    ORDER BY revenue DESC
""", conn)
results['payments'] = q9
print(q9.to_string(index=False))


# ═════════════════════════════════════════════════════ ================
# STEP 5: EXPORT REPORT
# ═══════════════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("STEP 5: EXPORT REPORT")
print("=" * 60)

report_date = datetime.now().strftime("%Y-%m-%d")
report_path = f"{REPORT_DIR}/sales_report_{report_date}.csv"

# Combine all results into a single CSV with sections
with open(report_path, 'w') as f:
    f.write(f"THE MARK RESTAURANT — WEEKLY SALES REPORT\n")
    f.write(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M')}\n")
    f.write(f"{'='*60}\n\n")

    for name, df in results.items():
        f.write(f"--- {name.upper().replace('_', ' ')} ---\n")
        df.to_csv(f, index=False)
        f.write("\n")

log("report", f"Report saved: {report_path}")

# Also save individual clean CSVs
customers.to_csv(f"{CLEAN_DIR}/customers_clean.csv", index=False)
orders.to_csv(f"{CLEAN_DIR}/orders_clean.csv", index=False)
items.to_csv(f"{CLEAN_DIR}/order_items_clean.csv", index=False)
log("clean", f"Clean CSVs saved to {CLEAN_DIR}/")

conn.close()

print("\n" + "=" * 60)
print("PIPELINE COMPLETE")
print("=" * 60)
print(f"  Raw data:     {RAW_DIR}/")
print(f"  Clean data:   {CLEAN_DIR}/")
print(f"  Database:     {DB_PATH}")
print(f"  Report:       {report_path}")
print("=" * 60)
