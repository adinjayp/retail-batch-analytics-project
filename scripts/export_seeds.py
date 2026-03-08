"""
Export raw PostgreSQL tables to CSV files for dbt seed.
Runs inside Airflow container — writes to the mounted dbt_pipeline/seeds/ directory.
"""

import os
import psycopg2
import csv

SEED_DIR = "/opt/dbt/batch_pipeline/seeds"

EXPORTS = {
    "raw_orders": "SELECT order_id, customer_id, order_date, status, total_amount, currency, payment_method, created_at, updated_at FROM raw.orders",
    "raw_customers": "SELECT customer_id, first_name, last_name, email, phone, city, state, country, created_at, updated_at FROM raw.customers",
    "raw_products": "SELECT product_id, product_name, category, sub_category, price, cost, is_active, created_at FROM raw.products",
    "raw_order_items": "SELECT order_item_id, order_id, product_id, quantity, unit_price, discount_pct FROM raw.order_items",
}


def export_seeds():
    conn = psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", 5432)),
        user=os.environ.get("POSTGRES_USER", "pipeline_user"),
        password=os.environ.get("POSTGRES_PASSWORD", "pipeline_pass"),
        dbname=os.environ.get("POSTGRES_DB", "batch_pipeline"),
    )

    os.makedirs(SEED_DIR, exist_ok=True)

    for seed_name, query in EXPORTS.items():
        filepath = os.path.join(SEED_DIR, f"{seed_name}.csv")
        with conn.cursor() as cur:
            cur.execute(query)
            columns = [desc[0] for desc in cur.description]
            rows = cur.fetchall()

        with open(filepath, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(columns)
            writer.writerows(rows)

        print(f"Exported {seed_name}: {len(rows)} rows -> {filepath}")

    conn.close()
    print("All seeds exported successfully.")


if __name__ == "__main__":
    export_seeds()
