"""Generate sample CSV files for testing the pipeline."""

import os
import pandas as pd
from datetime import datetime, timedelta
import random

OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "landing")
os.makedirs(OUTPUT_DIR, exist_ok=True)

random.seed(42)

# ── Customers ──
customers = []
for i in range(1, 51):
    customers.append({
        "customer_id": f"CUST-{i:04d}",
        "first_name": random.choice(["Alice", "Bob", "Charlie", "Diana", "Eve", "Frank", "Grace", "Hank", "Ivy", "Jack"]),
        "last_name": random.choice(["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Wilson", "Moore"]),
        "email": f"customer{i}@example.com",
        "phone": f"+1-555-{random.randint(1000,9999)}",
        "city": random.choice(["New York", "Los Angeles", "Chicago", "Houston", "Seattle", "Denver", "Miami", "Boston"]),
        "state": random.choice(["NY", "CA", "IL", "TX", "WA", "CO", "FL", "MA"]),
        "country": "US",
        "created_at": (datetime(2024, 1, 1) + timedelta(days=random.randint(0, 400))).isoformat(),
        "updated_at": (datetime(2025, 6, 1) + timedelta(days=random.randint(0, 200))).isoformat(),
    })

# ── Products ──
products = []
categories = {
    "electronics": ["Laptop", "Phone", "Tablet", "Headphones", "Monitor"],
    "clothing": ["T-Shirt", "Jeans", "Jacket", "Sneakers", "Hat"],
    "home": ["Lamp", "Pillow", "Blanket", "Mug", "Vase"],
}
pid = 1
for cat, items in categories.items():
    for item in items:
        price = round(random.uniform(15, 500), 2)
        products.append({
            "product_id": f"PROD-{pid:04d}",
            "product_name": item,
            "category": cat,
            "sub_category": f"{cat}_general",
            "price": str(price),
            "cost": str(round(price * random.uniform(0.3, 0.7), 2)),
            "is_active": random.choice(["true", "true", "true", "false"]),
            "created_at": datetime(2024, 1, 1).isoformat(),
        })
        pid += 1

# ── Orders ──
orders = []
order_items = []
oiid = 1
for i in range(1, 101):
    cust = random.choice(customers)
    order_date = datetime(2025, 1, 1) + timedelta(days=random.randint(0, 300))
    num_items = random.randint(1, 4)

    items_total = 0
    for j in range(num_items):
        prod = random.choice(products)
        qty = random.randint(1, 5)
        unit_price = float(prod["price"])
        discount = random.choice([0, 0, 0, 5, 10, 15])
        line_total = round(qty * unit_price * (1 - discount / 100), 2)
        items_total += line_total

        order_items.append({
            "order_item_id": f"OI-{oiid:05d}",
            "order_id": f"ORD-{i:04d}",
            "product_id": prod["product_id"],
            "quantity": str(qty),
            "unit_price": str(unit_price),
            "discount_pct": str(discount),
        })
        oiid += 1

    orders.append({
        "order_id": f"ORD-{i:04d}",
        "customer_id": cust["customer_id"],
        "order_date": order_date.strftime("%Y-%m-%d"),
        "status": random.choice(["pending", "processing", "shipped", "delivered", "delivered", "delivered", "cancelled"]),
        "total_amount": str(round(items_total, 2)),
        "currency": "USD",
        "payment_method": random.choice(["credit_card", "debit_card", "paypal", "bank_transfer"]),
        "created_at": order_date.isoformat(),
        "updated_at": (order_date + timedelta(days=random.randint(0, 10))).isoformat(),
    })

# ── Write CSVs ──
pd.DataFrame(customers).to_csv(os.path.join(OUTPUT_DIR, "customers_2026_03.csv"), index=False)
pd.DataFrame(products).to_csv(os.path.join(OUTPUT_DIR, "products_2026_03.csv"), index=False)
pd.DataFrame(orders).to_csv(os.path.join(OUTPUT_DIR, "orders_2026_03.csv"), index=False)
pd.DataFrame(order_items).to_csv(os.path.join(OUTPUT_DIR, "order_items_2026_03.csv"), index=False)

print(f"Generated:")
print(f"  - {len(customers)} customers")
print(f"  - {len(products)} products")
print(f"  - {len(orders)} orders")
print(f"  - {len(order_items)} order items")
print(f"Files saved to: {OUTPUT_DIR}")