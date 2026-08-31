import os
import pandas as pd

PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(PROJECT_ROOT, "archive")
RESULTS_DIR = os.path.join(PROJECT_ROOT, "results")

os.makedirs(RESULTS_DIR, exist_ok=True)

ORDERS_FILE = os.path.join(DATA_DIR, "olist_orders_dataset.csv")
ORDER_ITEMS_FILE = os.path.join(DATA_DIR, "olist_order_items_dataset.csv")
CUSTOMERS_FILE = os.path.join(DATA_DIR, "olist_customers_dataset.csv")
PAYMENTS_FILE = os.path.join(DATA_DIR, "olist_order_payments_dataset.csv")
REVIEWS_FILE = os.path.join(DATA_DIR, "olist_order_reviews_dataset.csv")
PRODUCTS_FILE = os.path.join(DATA_DIR, "olist_products_dataset.csv")


def load_dataset(file_path):
    if not os.path.exists(file_path):
        raise FileNotFoundError(
            f"Dataset not found: {file_path}"
        )
    return pd.read_csv(file_path)


orders = load_dataset(ORDERS_FILE)
order_items = load_dataset(ORDER_ITEMS_FILE)
customers = load_dataset(CUSTOMERS_FILE)
payments = load_dataset(PAYMENTS_FILE)
reviews = load_dataset(REVIEWS_FILE)
products = load_dataset(PRODUCTS_FILE)

orders["order_purchase_timestamp"] = pd.to_datetime(
    orders["order_purchase_timestamp"],
    errors="coerce"
)

orders["order_delivered_customer_date"] = pd.to_datetime(
    orders["order_delivered_customer_date"],
    errors="coerce"
)

orders["order_estimated_delivery_date"] = pd.to_datetime(
    orders["order_estimated_delivery_date"],
    errors="coerce"
)

print("=" * 60)
print("DATA QUALITY REPORT — OLIST E-COMMERCE DATASET")
print("=" * 60)

print(f"\nProject directory: {PROJECT_ROOT}")
print(f"Dataset directory: {DATA_DIR}")
print(f"Results directory: {RESULTS_DIR}")

print("\n--- 1. DATASET SIZES ---")

datasets = {
    "Orders": orders,
    "Order Items": order_items,
    "Customers": customers,
    "Payments": payments,
    "Reviews": reviews,
    "Products": products
}

for name, dataset in datasets.items():
    print(
        f"{name}: {len(dataset):,} rows, "
        f"{dataset.shape[1]} columns"
    )

print("\n--- 2. MISSING VALUES ---")

missing_report = []

for name, dataset in datasets.items():
    missing = dataset.isnull().sum()
    missing_cols = missing[missing > 0]

    if len(missing_cols) > 0:
        for column, count in missing_cols.items():
            percentage = (count / len(dataset)) * 100

            print(
                f"{name} — {column}: "
                f"{count:,} missing "
                f"({percentage:.1f}%)"
            )

            missing_report.append({
                "dataset": name,
                "column": column,
                "missing_count": int(count),
                "missing_percentage": round(
                    percentage,
                    2
                )
            })
    else:
        print(f"{name}: No missing values")

print("\n--- 3. DUPLICATE ORDERS ---")

duplicates = orders["order_id"].duplicated().sum()

print(f"Duplicate order IDs: {duplicates}")

if duplicates == 0:
    print("No duplicates found")

print("\n--- 4. IMPOSSIBLE DATES ---")

impossible = orders[
    orders["order_delivered_customer_date"]
    < orders["order_purchase_timestamp"]
].dropna(
    subset=[
        "order_delivered_customer_date",
        "order_purchase_timestamp"
    ]
)

print(
    f"Orders delivered before purchase date: "
    f"{len(impossible):,}"
)

if len(impossible) == 0:
    print("No impossible dates found")

print("\n--- 5. DELIVERY TIME OUTLIERS ---")

orders["delivery_days"] = (
    orders["order_delivered_customer_date"]
    - orders["order_purchase_timestamp"]
).dt.total_seconds() / 86400

delivered = orders.dropna(
    subset=["delivery_days"]
)

very_fast = delivered[
    delivered["delivery_days"] <= 1
]

very_slow = delivered[
    delivered["delivery_days"] > 60
]

print(
    f"Deliveries within 1 day: "
    f"{len(very_fast):,}"
)

print(
    f"Deliveries over 60 days: "
    f"{len(very_slow):,}"
)

if len(delivered) > 0:
    print(
        f"Average delivery time: "
        f"{delivered['delivery_days'].mean():.1f} days"
    )

    print(
        f"Maximum delivery time: "
        f"{delivered['delivery_days'].max():.1f} days"
    )

print("\n--- 6. PAYMENT ANOMALIES ---")

zero_payments = payments[
    payments["payment_value"] == 0
]

negative_payments = payments[
    payments["payment_value"] < 0
]

print(
    f"Zero value payments: "
    f"{len(zero_payments):,}"
)

print(
    f"Negative payments: "
    f"{len(negative_payments):,}"
)

print("\n--- 7. PRICE OUTLIERS IN ORDER ITEMS ---")

print(
    f"Minimum price: "
    f"R${order_items['price'].min():.2f}"
)

print(
    f"Maximum price: "
    f"R${order_items['price'].max():.2f}"
)

print(
    f"Average price: "
    f"R${order_items['price'].mean():.2f}"
)

outlier_prices = order_items[
    order_items["price"] > 5000
]

print(
    f"Items with price over R$5000: "
    f"{len(outlier_prices):,}"
)

print("\n--- 8. ORDER STATUS DISTRIBUTION ---")

status_dist = orders["order_status"].value_counts()

for status, count in status_dist.items():
    percentage = (count / len(orders)) * 100

    print(
        f"{status}: "
        f"{count:,} "
        f"({percentage:.1f}%)"
    )

print("\n--- 9. DATA QUALITY SCORE ---")

total_checks = 7
passed = 0

if duplicates == 0:
    passed += 1

if len(impossible) == 0:
    passed += 1

if len(zero_payments) == 0:
    passed += 1

if len(negative_payments) == 0:
    passed += 1

if len(delivered) == 0 or delivered["delivery_days"].max() < 365:
    passed += 1

if order_items["price"].min() >= 0:
    passed += 1

if len(missing_report) < 10:
    passed += 1

score = (passed / total_checks) * 100

print(
    f"Checks passed: "
    f"{passed}/{total_checks}"
)

print(
    f"Data Quality Score: "
    f"{score:.0f}%"
)

missing_df = pd.DataFrame(
    missing_report
)

output_file = os.path.join(
    RESULTS_DIR,
    "data_quality_report.csv"
)

missing_df.to_csv(
    output_file,
    index=False
)

print(
    f"\nData quality report saved to:"
)

print(output_file)

print("\n" + "=" * 60)
print("DATA QUALITY CHECK COMPLETE")
print("=" * 60)