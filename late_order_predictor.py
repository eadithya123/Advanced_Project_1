import os
import pandas as pd
import matplotlib.pyplot as plt
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score, classification_report
from sklearn.preprocessing import LabelEncoder

PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(PROJECT_ROOT, "archive")
RESULTS_DIR = os.path.join(PROJECT_ROOT, "results")
CHARTS_DIR = os.path.join(RESULTS_DIR, "charts")

os.makedirs(RESULTS_DIR, exist_ok=True)
os.makedirs(CHARTS_DIR, exist_ok=True)

ORDERS_FILE = os.path.join(DATA_DIR, "olist_orders_dataset.csv")
ORDER_ITEMS_FILE = os.path.join(DATA_DIR, "olist_order_items_dataset.csv")
PRODUCTS_FILE = os.path.join(DATA_DIR, "olist_products_dataset.csv")
SELLERS_FILE = os.path.join(DATA_DIR, "olist_sellers_dataset.csv")
CUSTOMERS_FILE = os.path.join(DATA_DIR, "olist_customers_dataset.csv")
PAYMENTS_FILE = os.path.join(DATA_DIR, "olist_order_payments_dataset.csv")

orders = pd.read_csv(ORDERS_FILE)
order_items = pd.read_csv(ORDER_ITEMS_FILE)
products = pd.read_csv(PRODUCTS_FILE)
sellers = pd.read_csv(SELLERS_FILE)
customers = pd.read_csv(CUSTOMERS_FILE)
payments = pd.read_csv(PAYMENTS_FILE)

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

orders = orders[
    orders["order_status"] == "delivered"
].dropna(
    subset=[
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ]
).copy()

orders["is_late"] = (
    orders["order_delivered_customer_date"]
    > orders["order_estimated_delivery_date"]
).astype(int)

orders["purchase_hour"] = (
    orders["order_purchase_timestamp"].dt.hour
)

orders["purchase_dayofweek"] = (
    orders["order_purchase_timestamp"].dt.dayofweek
)

orders["purchase_month"] = (
    orders["order_purchase_timestamp"].dt.month
)

orders["estimated_days"] = (
    orders["order_estimated_delivery_date"]
    - orders["order_purchase_timestamp"]
).dt.total_seconds() / 86400

items_agg = (
    order_items
    .groupby("order_id")
    .agg(
        total_price=("price", "sum"),
        total_freight=("freight_value", "sum"),
        item_count=("order_item_id", "count")
    )
    .reset_index()
)

payments_agg = (
    payments
    .groupby("order_id")
    .agg(
        payment_value=("payment_value", "sum"),
        payment_installments=("payment_installments", "mean")
    )
    .reset_index()
)

df = orders.merge(
    items_agg,
    on="order_id",
    how="left"
)

df = df.merge(
    payments_agg,
    on="order_id",
    how="left"
)

df = df.merge(
    customers[["customer_id", "customer_state"]],
    on="customer_id",
    how="left"
)

le = LabelEncoder()

df["customer_state_encoded"] = le.fit_transform(
    df["customer_state"].fillna("Unknown")
)

features = [
    "purchase_hour",
    "purchase_dayofweek",
    "purchase_month",
    "estimated_days",
    "total_price",
    "total_freight",
    "item_count",
    "payment_value",
    "payment_installments",
    "customer_state_encoded"
]

df = df.dropna(subset=features).copy()

X = df[features]
y = df["is_late"]

X_train, X_test, y_train, y_test = train_test_split(
    X,
    y,
    test_size=0.2,
    random_state=42,
    stratify=y
)

print("=" * 60)
print("LATE ORDER PREDICTOR — RANDOM FOREST MODEL")
print("=" * 60)

print(f"\nTotal orders for modelling: {len(df):,}")
print(f"Late orders: {y.sum():,} ({y.mean() * 100:.1f}%)")
print(
    f"On-time orders: {(y == 0).sum():,} "
    f"({(y == 0).mean() * 100:.1f}%)"
)

print(f"\nTraining set: {len(X_train):,} orders")
print(f"Test set: {len(X_test):,} orders")

model = RandomForestClassifier(
    n_estimators=100,
    random_state=42,
    class_weight="balanced",
    n_jobs=-1
)

model.fit(X_train, y_train)

y_pred = model.predict(X_test)

accuracy = accuracy_score(y_test, y_pred)

print("\n--- MODEL RESULTS ---")
print(f"Model Accuracy: {accuracy * 100:.1f}%")

print("\nDetailed Classification Report:")
print(
    classification_report(
        y_test,
        y_pred,
        target_names=["On-Time", "Late"],
        zero_division=0
    )
)

results = pd.DataFrame(
    {
        "metric": [
            "accuracy",
            "late_orders",
            "ontime_orders",
            "training_size",
            "test_size"
        ],
        "value": [
            accuracy,
            int(y.sum()),
            int((y == 0).sum()),
            len(X_train),
            len(X_test)
        ]
    }
)

results.to_csv(
    os.path.join(RESULTS_DIR, "model_accuracy.csv"),
    index=False
)

print(
    "\nModel results saved to "
    "results/model_accuracy.csv"
)

feature_importance = (
    pd.DataFrame(
        {
            "feature": features,
            "importance": model.feature_importances_
        }
    )
    .sort_values("importance", ascending=True)
)

fig, ax = plt.subplots(figsize=(10, 6))

bars = ax.barh(
    feature_importance["feature"],
    feature_importance["importance"]
)

ax.set_xlabel(
    "Feature Importance Score",
    fontsize=12
)

ax.set_title(
    "Random Forest Feature Importance for Late Delivery Detection",
    fontsize=14,
    fontweight="bold"
)

for bar, value in zip(
    bars,
    feature_importance["importance"]
):
    ax.text(
        bar.get_width() + 0.001,
        bar.get_y() + bar.get_height() / 2,
        f"{value:.3f}",
        va="center",
        fontsize=9
    )

ax.grid(
    axis="x",
    alpha=0.3
)

plt.tight_layout()

plt.savefig(
    os.path.join(
        CHARTS_DIR,
        "feature_importance.png"
    ),
    dpi=150,
    bbox_inches="tight"
)

plt.close()

print(
    "Feature importance chart saved to "
    "results/charts/feature_importance.png"
)

print("\n" + "=" * 60)
print("PREDICTION COMPLETE")
print("=" * 60)