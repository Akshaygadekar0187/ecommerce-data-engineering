
from pathlib import Path
import pandas as pd

SILVER_DIR = Path("storage/lake/silver")
GOLD_DIR = Path("storage/lake/gold")

orders = pd.read_parquet(SILVER_DIR / "orders")
items = pd.read_parquet(SILVER_DIR / "order_items")

# Customer-level sales summary
customer_sales = (
    orders.groupby("customer_id", as_index=False)
    .agg(
        total_orders=("order_id", "nunique"),
        total_revenue=("order_total", "sum")
    )
)

# Product-level sales summary
product_sales = (
    items.groupby(["product_id", "product_title"], as_index=False)
    .agg(
        total_quantity_sold=("quantity", "sum"),
        total_revenue=("line_total", "sum")
    )
    .sort_values("total_revenue", ascending=False)
)

GOLD_DIR.mkdir(parents=True, exist_ok=True)

customer_sales.to_parquet(
    GOLD_DIR / "customer_sales.parquet",
    index=False
)

product_sales.to_parquet(
    GOLD_DIR / "product_sales.parquet",
    index=False
)

print("Gold layer created successfully!")
print("\nCustomer sales:")
print(customer_sales.head())

print("\nTop products:")
print(product_sales.head())
