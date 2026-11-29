"""
Generates data/sales_data.csv for Assignment 2 (Sales Data Processing using Spark DataFrames).

Columns: Transaction_ID, Product_Name, Category, Store_Location,
         Quantity_Sold, Unit_Price, Transaction_Date

~2% of rows intentionally contain missing / invalid values so that the
"identify missing or invalid values" task has something to find.
Run:  python generate_sales_data.py
"""
import csv
import random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)

PRODUCTS = {  # name: (category, base unit price in INR)
    "Laptop":            ("Electronics", 55000), "Smartphone":       ("Electronics", 22000),
    "Bluetooth Speaker": ("Electronics", 2500),  "Headphones":       ("Electronics", 1800),
    "Smart Watch":       ("Electronics", 6500),  "LED TV":           ("Electronics", 32000),
    "Refrigerator":      ("Home Appliances", 28000), "Washing Machine": ("Home Appliances", 24000),
    "Microwave Oven":    ("Home Appliances", 9500),  "Mixer Grinder":   ("Home Appliances", 3200),
    "Air Purifier":      ("Home Appliances", 12000),
    "Men's T-Shirt":     ("Clothing", 599),  "Women's Kurti": ("Clothing", 899),
    "Denim Jeans":       ("Clothing", 1499), "Running Shoes": ("Clothing", 2999),
    "Winter Jacket":     ("Clothing", 3499),
    "Basmati Rice 5kg":  ("Groceries", 650), "Cooking Oil 1L": ("Groceries", 180),
    "Tea 500g":          ("Groceries", 260), "Dry Fruits 1kg": ("Groceries", 1100),
    "Office Chair":      ("Furniture", 7500), "Study Table":   ("Furniture", 6200),
    "Bookshelf":         ("Furniture", 4800), "Sofa Set":      ("Furniture", 38000),
    "Cricket Bat":       ("Sports", 2200),   "Yoga Mat":      ("Sports", 799),
    "Football":          ("Sports", 650),    "Dumbbell Set":  ("Sports", 3500),
}
STORES = ["Mumbai", "Delhi", "Bengaluru", "Chennai", "Kolkata", "Hyderabad", "Pune", "Jammu"]
QTY_RANGE = {"Electronics": (1, 4), "Home Appliances": (1, 3), "Clothing": (1, 10),
             "Groceries": (2, 25), "Furniture": (1, 3), "Sports": (1, 8)}

N_ROWS = 1000
start = date(2025, 1, 1)
rows = []
for i in range(1, N_ROWS + 1):
    product = random.choice(list(PRODUCTS))
    category, base = PRODUCTS[product]
    qty = random.randint(*QTY_RANGE[category])
    price = round(base * random.uniform(0.9, 1.1), 2)
    d = start + timedelta(days=random.randint(0, 364))
    rows.append([f"TXN{i:05d}", product, category, random.choice(STORES), qty, price, d.isoformat()])

# ---- inject a few missing / invalid values (data-quality issues) ----
bad_idx = random.sample(range(N_ROWS), 20)
for k, idx in enumerate(bad_idx):
    r = rows[idx]
    kind = k % 5
    if kind == 0:   r[1] = ""                 # missing product name
    elif kind == 1: r[4] = ""                 # missing quantity
    elif kind == 2: r[4] = -abs(int(r[4]))    # invalid negative quantity
    elif kind == 3: r[5] = ""                 # missing unit price
    else:           r[3] = ""                 # missing store location

out = Path(__file__).with_name("sales_data.csv")
with out.open("w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["Transaction_ID", "Product_Name", "Category", "Store_Location",
                "Quantity_Sold", "Unit_Price", "Transaction_Date"])
    w.writerows(rows)
print(f"Wrote {len(rows)} rows to {out}")
