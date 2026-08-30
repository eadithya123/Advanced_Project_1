import os
import sqlite3
from datetime import datetime

import pandas as pd

from airflow import DAG
from airflow.operators.python import PythonOperator


PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..")
)

DATA_DIR = os.path.join(
    PROJECT_ROOT,
    "archive",
)

RESULTS_DIR = os.path.join(
    PROJECT_ROOT,
    "results",
)

ORDERS_FILE = os.path.join(
    DATA_DIR,
    "olist_orders_dataset.csv",
)

DATABASE_FILE = os.path.join(
    RESULTS_DIR,
    "batch_results.db",
)


os.makedirs(RESULTS_DIR, exist_ok=True)


def load_orders():
    orders = pd.read_csv(
        ORDERS_FILE
    )

    orders[
        "order_purchase_timestamp"
    ] = pd.to_datetime(
        orders["order_purchase_timestamp"],
        errors="coerce",
    )

    orders[
        "order_delivered_customer_date"
    ] = pd.to_datetime(
        orders["order_delivered_customer_date"],
        errors="coerce",
    )

    orders[
        "order_estimated_delivery_date"
    ] = pd.to_datetime(
        orders["order_estimated_delivery_date"],
        errors="coerce",
    )

    return orders


def extract_data(**context):

    orders = load_orders()

    print(
        f"Extracted {len(orders):,} orders"
    )

    return len(orders)


def validate_data(**context):

    orders = load_orders()

    duplicates = (
        orders["order_id"]
        .duplicated()
        .sum()
    )

    missing_order_ids = (
        orders["order_id"]
        .isna()
        .sum()
    )

    print("Validation results:")
    print(
        f"  Duplicate order IDs: {duplicates}"
    )
    print(
        f"  Missing order IDs: {missing_order_ids}"
    )

    if duplicates > 0:
        raise ValueError(
            f"Found {duplicates} duplicate order IDs"
        )

    if missing_order_ids > 0:
        raise ValueError(
            f"Found {missing_order_ids} missing order IDs"
        )

    print("Validation passed")


def transform_data(**context):

    orders = load_orders()

    orders[
        "delivery_time_days"
    ] = (
        orders[
            "order_delivered_customer_date"
        ]
        - orders[
            "order_purchase_timestamp"
        ]
    ).dt.total_seconds() / 86400

    delivered_mask = (
        orders["order_status"].eq("delivered")
        & orders[
            "order_delivered_customer_date"
        ].notna()
        & orders[
            "order_estimated_delivery_date"
        ].notna()
    )

    orders["is_late"] = (
        delivered_mask
        & (
            orders[
                "order_delivered_customer_date"
            ]
            > orders[
                "order_estimated_delivery_date"
            ]
        )
    ).astype(int)

    orders[
        "purchase_hour"
    ] = orders[
        "order_purchase_timestamp"
    ].dt.hour

    orders[
        "purchase_day"
    ] = orders[
        "order_purchase_timestamp"
    ].dt.day_name()

    print(
        f"Transformed {len(orders):,} orders"
    )

    print(
        "New columns added: "
        "delivery_time_days, "
        "is_late, "
        "purchase_hour, "
        "purchase_day"
    )


def analyse_data(**context):

    orders = load_orders()

    orders[
        "delivery_time_days"
    ] = (
        orders[
            "order_delivered_customer_date"
        ]
        - orders[
            "order_purchase_timestamp"
        ]
    ).dt.total_seconds() / 86400

    delivered_mask = (
        orders["order_status"].eq("delivered")
        & orders[
            "order_delivered_customer_date"
        ].notna()
        & orders[
            "order_estimated_delivery_date"
        ].notna()
    )

    late_mask = (
        delivered_mask
        & (
            orders[
                "order_delivered_customer_date"
            ]
            > orders[
                "order_estimated_delivery_date"
            ]
        )
    )

    total = len(orders)
    delivered = int(
        orders["order_status"]
        .eq("delivered")
        .sum()
    )
    late = int(late_mask.sum())

    late_percentage = (
        (late / delivered) * 100
        if delivered > 0
        else 0
    )

    average_delivery = (
        orders["delivery_time_days"]
        .mean()
    )

    print(
        "=== BATCH PIPELINE ANALYSIS RESULTS ==="
    )

    print(
        f"Total Orders: {total:,}"
    )

    print(
        f"Delivered Orders: {delivered:,}"
    )

    print(
        f"Late Orders: {late:,}"
    )

    print(
        f"Late Percentage Among Delivered: "
        f"{late_percentage:.1f}%"
    )

    print(
        f"Average Delivery Time: "
        f"{average_delivery:.1f} days"
    )


def load_results(**context):

    orders = load_orders()

    orders[
        "delivery_time_days"
    ] = (
        orders[
            "order_delivered_customer_date"
        ]
        - orders[
            "order_purchase_timestamp"
        ]
    ).dt.total_seconds() / 86400

    delivered_mask = (
        orders["order_status"].eq("delivered")
        & orders[
            "order_delivered_customer_date"
        ].notna()
        & orders[
            "order_estimated_delivery_date"
        ].notna()
    )

    orders["is_late"] = (
        delivered_mask
        & (
            orders[
                "order_delivered_customer_date"
            ]
            > orders[
                "order_estimated_delivery_date"
            ]
        )
    ).astype(int)

    conn = sqlite3.connect(
        DATABASE_FILE
    )

    orders[
        [
            "order_id",
            "order_status",
            "delivery_time_days",
            "is_late",
        ]
    ].to_sql(
        "processed_orders",
        conn,
        if_exists="replace",
        index=False,
    )

    conn.close()

    print(
        f"Loaded {len(orders):,} "
        "processed orders to database"
    )


with DAG(
    dag_id="olist_batch_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=[
        "olist",
        "batch",
        "ecommerce",
    ],
) as dag:

    extract = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data,
    )

    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
    )

    analyse = PythonOperator(
        task_id="analyse_data",
        python_callable=analyse_data,
    )

    load = PythonOperator(
        task_id="load_results",
        python_callable=load_results,
    )

    extract >> validate >> transform >> analyse >> load