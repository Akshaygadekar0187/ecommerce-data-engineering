
from pathlib import Path
import math
import sys
import pandas as pd
import pyarrow.dataset as ds


ROOT = Path(__file__).resolve().parent.parent
SILVER = ROOT / "storage/lake/silver"
GOLD = ROOT / "storage/lake/gold"
SPARK_GOLD = ROOT / "storage/lake/gold_spark"

passed = 0
failed = 0


def check(name, condition, details=""):
    global passed, failed

    if condition:
        passed += 1
        print(f"[PASS] {name}")
    else:
        failed += 1
        print(f"[FAIL] {name} - {details}")


def read_parquet(path):
    if not path.exists():
        raise FileNotFoundError(f"Dataset not found: {path}")

    return ds.dataset(
        str(path),
        format="parquet",
        exclude_invalid_files=True
    ).to_table().to_pandas()


def compare_aggregates(expected, actual, keys, columns, name):
    expected = expected.copy()
    actual = actual.copy()

    if expected.duplicated(keys).any():
        check(f"{name}: expected keys unique", False)
        return

    if actual.duplicated(keys).any():
        check(f"{name}: actual keys unique", False)
        return

    merged = expected.merge(
        actual,
        on=keys,
        how="outer",
        suffixes=("_expected", "_actual"),
        indicator=True
    )

    keys_match = (
        len(merged) == len(expected)
        and len(merged) == len(actual)
        and (merged["_merge"] == "both").all()
    )

    check(
        f"{name}: matching business keys",
        keys_match,
        "Missing or unexpected records"
    )

    if not keys_match:
        return

    for column in columns:
        left = merged[f"{column}_expected"]
        right = merged[f"{column}_actual"]

        valid = all(
            math.isclose(
                float(a),
                float(b),
                rel_tol=1e-9,
                abs_tol=0.01
            )
            for a, b in zip(left, right)
        )

        check(
            f"{name}: {column} reconciliation",
            valid,
            f"Values differ in {column}"
        )


def validate():
    print("=" * 65)
    print("ECOMMERCE GOLD DATA QUALITY VALIDATION")
    print("=" * 65)

    orders = read_parquet(SILVER / "orders")
    items = read_parquet(SILVER / "order_items")

    customer_gold = read_parquet(
        GOLD / "customer_sales.parquet"
    )

    product_gold = read_parquet(
        GOLD / "product_sales.parquet"
    )

    spark_customer = read_parquet(
        SPARK_GOLD / "customer_sales"
    )

    spark_product = read_parquet(
        SPARK_GOLD / "product_sales"
    )

    optimized_orders = read_parquet(
        SPARK_GOLD / "optimized_customer_orders"
    )

    print("\n1. DATASET ROW COUNTS")

    check("Silver orders contains records", len(orders) > 0)
    check("Silver order items contains records", len(items) > 0)

    check("Customer Gold has 208 records", len(customer_gold) == 208)
    check("Product Gold has 189 records", len(product_gold) == 189)

    check("Spark customer sales has 208 records", len(spark_customer) == 208)
    check("Spark product sales has 189 records", len(spark_product) == 189)

    print("\n2. CUSTOMER GOLD VALIDATION")

    for column in ["customer_id", "total_orders", "total_revenue"]:
        check(
            f"Customer Gold column exists: {column}",
            column in customer_gold.columns
        )

    check(
        "Customer IDs are not null",
        customer_gold["customer_id"].notna().all()
    )

    check(
        "Customer IDs are unique",
        not customer_gold["customer_id"].duplicated().any()
    )

    check(
        "Customer revenue is non-negative",
        (customer_gold["total_revenue"] >= 0).all()
    )

    check(
        "Customer order count is positive",
        (customer_gold["total_orders"] > 0).all()
    )

    expected_customers = (
        orders.groupby("customer_id", as_index=False)
        .agg(
            total_orders=("order_id", "nunique"),
            total_revenue=("order_total", "sum")
        )
    )

    compare_aggregates(
        expected_customers,
        customer_gold,
        ["customer_id"],
        ["total_orders", "total_revenue"],
        "Python customer Gold"
    )

    compare_aggregates(
        expected_customers,
        spark_customer,
        ["customer_id"],
        ["total_orders", "total_revenue"],
        "Spark customer Gold"
    )

    print("\n3. PRODUCT GOLD VALIDATION")

    for column in [
        "product_id",
        "product_title",
        "total_quantity_sold",
        "total_revenue"
    ]:
        check(
            f"Product Gold column exists: {column}",
            column in product_gold.columns
        )

    check(
        "Product IDs are not null",
        product_gold["product_id"].notna().all()
    )

    check(
        "Product IDs are unique",
        not product_gold["product_id"].duplicated().any()
    )

    check(
        "Product revenue is non-negative",
        (product_gold["total_revenue"] >= 0).all()
    )

    check(
        "Product quantities are positive",
        (product_gold["total_quantity_sold"] > 0).all()
    )

    expected_products = (
        items.groupby(
            ["product_id", "product_title"],
            as_index=False
        )
        .agg(
            total_quantity_sold=("quantity", "sum"),
            total_revenue=("line_total", "sum")
        )
    )

    compare_aggregates(
        expected_products,
        product_gold,
        ["product_id", "product_title"],
        ["total_quantity_sold", "total_revenue"],
        "Python product Gold"
    )

    spark_products_normalized = spark_product.rename(
        columns={"total_sales": "total_revenue"}
    )

    compare_aggregates(
        expected_products,
        spark_products_normalized,
        ["product_id", "product_title"],
        ["total_quantity_sold", "total_revenue"],
        "Spark product Gold"
    )

    print("\n4. SPARK OPTIMIZED ORDERS VALIDATION")

    check(
        "Optimized orders count matches Silver",
        len(optimized_orders) == len(orders)
    )

    check(
        "Optimized order IDs are unique",
        not optimized_orders["order_id"].duplicated().any()
    )

    check(
        "Optimized order IDs are not null",
        optimized_orders["order_id"].notna().all()
    )

    compare_aggregates(
        orders,
        optimized_orders,
        ["order_id"],
        ["customer_id", "order_total"],
        "Spark optimized orders"
    )

    print("\n5. REVENUE RECONCILIATION")

    source_customer_revenue = orders["order_total"].sum()
    gold_customer_revenue = customer_gold["total_revenue"].sum()

    source_product_revenue = items["line_total"].sum()
    gold_product_revenue = product_gold["total_revenue"].sum()

    print(f"Silver customer revenue: {source_customer_revenue:.2f}")
    print(f"Gold customer revenue:   {gold_customer_revenue:.2f}")

    print(f"Silver product revenue:  {source_product_revenue:.2f}")
    print(f"Gold product revenue:    {gold_product_revenue:.2f}")

    check(
        "Customer revenue total reconciles",
        math.isclose(
            source_customer_revenue,
            gold_customer_revenue,
            abs_tol=0.01
        )
    )

    check(
        "Product revenue total reconciles",
        math.isclose(
            source_product_revenue,
            gold_product_revenue,
            abs_tol=0.01
        )
    )

    print("\n" + "=" * 65)
    print("VALIDATION SUMMARY")
    print("=" * 65)

    print(f"Total Passed: {passed}")
    print(f"Total Failed: {failed}")
    print(f"Total Checks: {passed + failed}")

    if failed:
        print("\nRESULT: FAILED - Data quality issues detected.")
        return 1

    print("\nRESULT: SUCCESS - All data quality checks passed.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(validate())
    except Exception as error:
        print(f"\nVALIDATION ERROR: {error}")
        sys.exit(1)
