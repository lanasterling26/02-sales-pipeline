"""
THE MARK RESTAURANT — Synthetic Sales Data Generator
Generates messy, realistic e-commerce + restaurant POS data for the ETL pipeline project.

This creates the kind of raw CSV exports a business analyst actually receives:
- Inconsistent date formats
- Typos in category names
- Missing values
- Duplicate orders
- Mixed capitalization
- Weird encoding artifacts
"""

import csv
import random
import json
from datetime import datetime, timedelta
from faker import Faker

# ── SEED ──────────────────────────────────────────────────────────────
random.seed(42)
fake = Faker()
Faker.seed(42)

# ── CONFIG ────────────────────────────────────────────────────────────
N_CUSTOMERS = 500
N_ORDERS = 8000
START_DATE = datetime(2026, 1, 1)
END_DATE = datetime(2026, 7, 15)
OUTPUT_DIR = "/home/rafae/data-analyst-portfolio/02-sales-pipeline/data/raw"

# ── REFERENCE DATA ────────────────────────────────────────────────────
# Messy on purpose — this is what real data looks like
PAYMENT_METHODS = ["Visa", "Visa", "Visa", "Mastercard", "Mastercard", "Amex", 
                   "mastercard", "Amex ", " visa", "Discover", "VISA",
                   "master card", "Amex", "Visa", None]  # typos, spacing, nulls

# Category names with intentional inconsistency
CATEGORY_MAP = {
    "BTG Wine": ["BTG Wine", "btg wine", "Wine - BTG", "Btg Wine", "Wine BTG", "BTG-wine"],
    "Bottle Wine": ["Bottle Wine", "bottle wine", "Wine - Bottle", "BTB Wine", "bottle Wine"],
    "Beer": ["Beer", "beer", "Draft Beer", "BEER"],
    "Cocktail": ["Cocktail", "cocktail", "Signature Cocktail", "COCKTAIL"],
    "Food - Starters": ["Starters", "Food - Starters", "starters", "Appetizers", "STARTERS"],
    "Food - Mains": ["Mains", "Food - Mains", "mains", "Entrees", "MAINS"],
    "Food - Dessert": ["Dessert", "Food - Dessert", "dessert", "DESSERT", "Desserts"],
    "Coffee/Tea": ["Coffee/Tea", "coffee/tea", "Coffee", "Tea", "COFFEE"],
}

# Price ranges by category (in dollars)
CATEGORY_PRICES = {
    "BTG Wine": (24, 59),
    "Bottle Wine": (115, 475),
    "Beer": (8, 18),
    "Cocktail": (22, 45),
    "Food - Starters": (27, 54),
    "Food - Mains": (36, 118),
    "Food - Dessert": (19, 21),
    "Coffee/Tea": (4, 12),
}

# Menu items per category
MENU_ITEMS = {
    "BTG Wine": [
        "Pazo das Bruxas Albariño", "Ramey Chardonnay", "Vocoret Chablis 1er Cru",
        "Trimbach Riesling", "Feudi del Pisciotto Grillo", "Minuty Prestige Blanc",
        "Antoine Farge Sancerre",
    ],
    "Bottle Wine": [
        "Familia Torres Pazo das Bruxas BTB", "Ramey Chardonnay BTB", 
        "Vocoret Chablis 1er Cru BTB", "Domaine Trimbach Riesling BTB",
        "Feudi del Pisciotto Grillo BTB", "Chateau Minuty Prestige BTB",
        "Antoine Farge Sancerre BTB",
    ],
    "Beer": [
        "Peroni", "Heineken", "Stella Artois", "Brooklyn Lager", "Corona Extra",
    ],
    "Cocktail": [
        "Mark Martini", "Espresso Martini", "Gin & Tonic", "Old Fashioned",
        "Aperol Spritz", "Negroni", "Margarita", "French 75",
    ],
    "Food - Starters": [
        "Tuna Tartare", "Crispy Calamari", "Burrata", "Shrimp Cocktail",
        "Peekytoe Crab Cake", "Steak Tartare", "Spiced Chicken Samosas",
        "Spring Pea Guacamole", "Oyster on the Half-Shell",
    ],
    "Food - Mains": [
        "The Mark Cheeseburger", "Parmesan Crusted Chicken", "Roasted Branzino",
        "Faroe Island Salmon", "Grilled Black Sea Bass", "Lamb Chops",
        "Veal Piccata", "Prime Beef Tenderloin", "New York Strip",
        "Maine Lobster", "Crispy Fried Chicken Sandwich", "Organic Turkey Burger",
    ],
    "Food - Dessert": [
        "Grand Marnier Soufflé", "Sour Cherry Pie", "Almond Cake",
        "Salted Caramel Sundae", "Warm Chocolate Cake", "Profiteroles",
    ],
    "Coffee/Tea": [
        "La Colombe Coffee", "Cappuccino", "Latte", "Espresso",
        "Palais Des Thés Tea", "Iced Coffee",
    ],
}

# Staff names
SERVERS = ["Sarah", "Mike", "Jessica", "David", "Ashley", "Chris", "Nicole", 
           "Anthony", "Daniela", "Carlos", "Emily", "James"]


# ── DATA GENERATION ───────────────────────────────────────────────────
def random_date(start, end):
    """Random datetime between two dates."""
    delta = end - start
    random_days = random.randint(0, delta.days)
    random_hours = random.randint(6, 23)  # restaurant hours
    random_minutes = random.choice([0, 15, 30, 45])
    return start + timedelta(days=random_days, hours=random_hours - start.hour, 
                              minutes=random_minutes)


def messy_date_format(dt):
    """Return date in one of several inconsistent formats."""
    formats = [
        dt.strftime("%Y-%m-%d %H:%M"),       # 2026-03-15 14:30
        dt.strftime("%m/%d/%Y %I:%M %p"),    # 03/15/2026 02:30 PM
        dt.strftime("%d-Mar-26"),             # 15-Mar-26
        dt.strftime("%m-%d-%Y"),              # 03-15-2026
        dt.strftime("%B %d, %Y"),             # March 15, 2026
    ]
    return random.choice(formats)


def generate_customers():
    """Generate customer records with intentional messiness."""
    customers = []
    for i in range(1, N_CUSTOMERS + 1):
        # Some customers have no email or phone
        email = None
        if random.random() > 0.15:
            email_options = [
                fake.email(),
                fake.email().upper(),  # ALL CAPS email
                fake.email().replace("@", " AT "),  # mangled
            ]
            email = random.choice(email_options)
        
        phone = None
        if random.random() > 0.1:
            phone = random.choice([
                fake.phone_number(),
                fake.phone_number().replace("-", "."),
                fake.phone_number().replace("-", " "),
            ])

        customers.append({
            "customer_id": f"CUST-{str(i).zfill(5)}",
            "name": fake.name(),
            "email": email,
            "phone": phone,
            "city": random.choice(["New York", "Brooklyn", "Queens", "Jersey City", "Hoboken"]),
            "state": "NY" if random.random() > 0.3 else "NJ",
            "signup_date": messy_date_format(fake.date_time_between(START_DATE, END_DATE)),
        })
    return customers


def generate_orders():
    """Generate order records with messiness."""
    orders = []
    for i in range(1, N_ORDERS + 1):
        order_date = random_date(START_DATE, END_DATE)
        customer_id = f"CUST-{str(random.randint(1, N_CUSTOMERS)).zfill(5)}"
        server = random.choice(SERVERS)
        
        # Some orders have no tip (dine-in with no tip, or takeout)
        tip = round(random.choice([0, 0, 0, random.uniform(5, 80)]), 2)
        
        # Payment method messiness
        payment = random.choice(PAYMENT_METHODS)
        
        # Shift logic: lunch (11-4) or dinner (4-close)
        hour = order_date.hour
        if hour < 16:
            shift = random.choice(["Lunch", "lunch", "LUNCH"])
        else:
            shift = random.choice(["Dinner", "dinner", "DINNER"])
        
        orders.append({
            "order_id": f"ORD-{str(i).zfill(6)}",
            "customer_id": customer_id,
            "order_date": messy_date_format(order_date),
            "server_name": server,
            "shift": shift,
            "payment_method": payment,
            "subtotal": 0,  # will be calculated from line items
            "tip_amount": tip,
            "order_status": random.choices(
                ["Completed", "completed", "COMPLETED", "Refunded", "cancelled", ""],
                weights=[50, 20, 15, 5, 5, 5], k=1
            )[0],
        })
    
    # Inject ~50 duplicate orders (the exact same order twice)
    dup_count = 0
    for _ in range(50):
        dup_idx = random.randint(0, len(orders) - 1)
        dup_order = orders[dup_idx].copy()
        # New order_id but same customer, same date, same everything else
        dup_order["order_id"] = f"ORD-{str(N_ORDERS + dup_count + 1).zfill(6)}"
        orders.append(dup_order)
        dup_count += 1
    
    return orders


def generate_order_items(orders):
    """Generate line items for each order."""
    items = []
    item_id = 1
    for order in orders:
        # Each order has 1-6 items
        n_items = random.choices([1, 2, 3, 4, 5, 6], weights=[15, 25, 30, 20, 7, 3])[0]
        
        category_keys = list(CATEGORY_MAP.keys())
        for _ in range(n_items):
            category_key = random.choice(category_keys)
            
            # Pick a messy category name
            category = random.choice(CATEGORY_MAP[category_key])
            
            # Pick an item from that category
            item_name = random.choice(MENU_ITEMS[category_key])
            
            # Price within range + small random variation
            min_price, max_price = CATEGORY_PRICES[category_key]
            base_price = random.uniform(min_price, max_price)
            price = round(base_price, 2)
            
            quantity = random.choices([1, 1, 1, 1, 2, 3], weights=[40, 20, 15, 10, 10, 5])[0]
            
            items.append({
                "item_id": f"ITEM-{str(item_id).zfill(8)}",
                "order_id": order["order_id"],
                "item_name": item_name,
                "category": category,
                "quantity": quantity,
                " unit_price": round(price, 2),  # leading space — intentional messiness
                "line_total": round(price * quantity, 2),
            })
            item_id += 1
    
    return items


# ── WRITE CSVs ────────────────────────────────────────────────────────
def write_csv(filepath, data, fieldnames):
    """Write list of dicts to CSV."""
    with open(filepath, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)
    print(f"  Wrote {len(data)} rows → {filepath}")


# ── MAIN ──────────────────────────────────────────────────────────────
print("=" * 60)
print("THE MARK RESTAURANT — Sales Data Generator")
print("=" * 60)
print()

import os
os.makedirs(OUTPUT_DIR, exist_ok=True)

print("Generating customers...")
customers = generate_customers()
write_csv(f"{OUTPUT_DIR}/customers.csv", customers, 
          ["customer_id", "name", "email", "phone", "city", "state", "signup_date"])
print()

print("Generating orders...")
orders = generate_orders()
write_csv(f"{OUTPUT_DIR}/orders.csv", orders,
          ["order_id", "customer_id", "order_date", "server_name", "shift",
           "payment_method", "subtotal", "tip_amount", "order_status"])
print()

print("Generating order_items...")
items = generate_order_items(orders)
write_csv(f"{OUTPUT_DIR}/order_items.csv", items,
          ["item_id", "order_id", "item_name", "category", "quantity",
           " unit_price", "line_total"])
print()

# Fix the subtotal field in orders based on line items
print("Calculating order subtotals...")
order_totals = {}
for item in items:
    oid = item["order_id"]
    if oid not in order_totals:
        order_totals[oid] = 0
    order_totals[oid] += item["line_total"]

for order in orders:
    oid = order["order_id"]
    order["subtotal"] = round(order_totals.get(oid, 0), 2)

# Re-write orders with correct subtotals
write_csv(f"{OUTPUT_DIR}/orders.csv", orders,
          ["order_id", "customer_id", "order_date", "server_name", "shift",
           "payment_method", "subtotal", "tip_amount", "order_status"])

print()
print("=" * 60)
print("DONE! Raw data created in:")
print(f"  {OUTPUT_DIR}/")
print(f"  customers.csv     ({len(customers)} rows)")
print(f"  orders.csv        ({len(orders)} rows, ~50 duplicates)")
print(f"  order_items.csv   ({len(items)} rows)")
print("=" * 60)
print()
print("MESSY DATA FEATURES:")
print("  • Inconsistent date formats (5 different formats)")
print("  • Category names with typos/inconsistencies")
print("  • Payment methods with spacing/case issues")
print("  • ~50 duplicate orders")
print("  • Missing emails/phones (~15% null)")
print("  • Mixed capitalization throughout")
print("  • Leading spaces in column headers")
print("  • Inconsistent status values")
print("  • Shift names in different cases")
print("  • Email addresses with @ replaced by ' AT '")
print()
print("Your job: Clean this into a SQLite database, run analytics,")
print("and export a clean summary report.")
