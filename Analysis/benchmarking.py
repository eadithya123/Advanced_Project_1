import pandas as pd
import json
import time
import sqlite3
import numpy as np
import os
from confluent_kafka import Producer, Consumer

PROJECT_ROOT = os.path.abspath(os.path.dirname(__file__))
DATA_DIR = os.path.join(PROJECT_ROOT, "archive")
RESULTS_DIR = os.path.join(PROJECT_ROOT, "results")

os.makedirs(RESULTS_DIR, exist_ok=True)

ORDERS_FILE = os.path.join(DATA_DIR, "olist_orders_dataset.csv")
DATABASE_FILE = os.path.join(RESULTS_DIR, "benchmark_results.db")
SUMMARY_FILE = os.path.join(RESULTS_DIR, "benchmark_results_repeated.csv")

KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "olist-benchmark"

DATA_SIZES = [1000, 5000, 10000]
RUNS = 5


def setup_database():
    conn = sqlite3.connect(DATABASE_FILE)
    cursor = conn.cursor()

    cursor.execute("DROP TABLE IF EXISTS benchmark_results")

    cursor.execute("""
        CREATE TABLE benchmark_results (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pipeline_type TEXT,
            data_size INTEGER,
            run_number INTEGER,
            processing_time_seconds REAL,
            total_orders INTEGER,
            delivered_orders INTEGER,
            late_orders INTEGER,
            late_percentage REAL,
            timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """)

    conn.commit()
    return conn


def prepare_orders(data_size):
    orders = pd.read_csv(ORDERS_FILE).head(data_size).copy()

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

    return orders


def run_batch_pipeline(data_size):
    start_time = time.perf_counter()

    orders = prepare_orders(data_size)

    orders["delivery_time_days"] = (
        orders["order_delivered_customer_date"]
        - orders["order_purchase_timestamp"]
    ).dt.total_seconds() / 86400

    orders["is_late"] = (
        orders["order_delivered_customer_date"]
        > orders["order_estimated_delivery_date"]
    )

    total = len(orders)

    delivered = int(
        (orders["order_status"] == "delivered").sum()
    )

    late = int(
        (
            orders["is_late"]
            & (orders["order_status"] == "delivered")
        ).sum()
    )

    processing_time = time.perf_counter() - start_time

    late_percentage = (
        (late / delivered) * 100
        if delivered > 0
        else 0
    )

    return {
        "pipeline_type": "batch",
        "data_size": data_size,
        "processing_time_seconds": processing_time,
        "total_orders": total,
        "delivered_orders": delivered,
        "late_orders": late,
        "late_percentage": round(late_percentage, 2)
    }


def create_consumer(group_id):
    return Consumer({
        "bootstrap.servers": KAFKA_SERVER,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    })


def run_realtime_pipeline(data_size):
    orders = prepare_orders(data_size)

    producer = Producer({
        "bootstrap.servers": KAFKA_SERVER
    })

    consumer = create_consumer(
        f"benchmark-{data_size}-{time.time_ns()}"
    )

    consumer.subscribe([KAFKA_TOPIC])

    producer_start = time.perf_counter()

    for _, row in orders.iterrows():
        order = {
            "order_id": row["order_id"],
            "order_status": row["order_status"],
            "order_purchase_timestamp": (
                str(row["order_purchase_timestamp"])
            ),
            "order_delivered_customer_date": (
                str(row["order_delivered_customer_date"])
            ),
            "order_estimated_delivery_date": (
                str(row["order_estimated_delivery_date"])
            )
        }

        producer.produce(
            KAFKA_TOPIC,
            value=json.dumps(order).encode("utf-8")
        )

        producer.poll(0)

    producer.flush()

    total = 0
    delivered = 0
    late = 0

    processing_start = time.perf_counter()

    while total < data_size:
        msg = consumer.poll(0.5)

        if msg is None:
            continue

        if msg.error():
            continue

        try:
            order = json.loads(
                msg.value().decode("utf-8")
            )
        except (json.JSONDecodeError, UnicodeDecodeError):
            continue

        total += 1

        if order["order_status"] == "delivered":
            delivered += 1

            delivered_date = pd.to_datetime(
                order["order_delivered_customer_date"],
                errors="coerce"
            )

            estimated_date = pd.to_datetime(
                order["order_estimated_delivery_date"],
                errors="coerce"
            )

            if (
                pd.notna(delivered_date)
                and pd.notna(estimated_date)
                and delivered_date > estimated_date
            ):
                late += 1

    processing_time = time.perf_counter() - processing_start

    consumer.close()

    total_time = time.perf_counter() - producer_start

    late_percentage = (
        (late / delivered) * 100
        if delivered > 0
        else 0
    )

    return {
        "pipeline_type": "realtime",
        "data_size": data_size,
        "processing_time_seconds": total_time,
        "processing_only_seconds": processing_time,
        "total_orders": total,
        "delivered_orders": delivered,
        "late_orders": late,
        "late_percentage": round(late_percentage, 2)
    }


def save_result(cursor, result, run_number):
    cursor.execute(
        """
        INSERT INTO benchmark_results
        (
            pipeline_type,
            data_size,
            run_number,
            processing_time_seconds,
            total_orders,
            delivered_orders,
            late_orders,
            late_percentage
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            result["pipeline_type"],
            result["data_size"],
            run_number,
            result["processing_time_seconds"],
            result["total_orders"],
            result["delivered_orders"],
            result["late_orders"],
            result["late_percentage"]
        )
    )


def run_all_benchmarks():
    conn = setup_database()
    cursor = conn.cursor()

    print("=" * 70)
    print("BENCHMARKING: BATCH vs REAL-TIME")
    print("5 runs per configuration")
    print("=" * 70)

    summary = []

    for size in DATA_SIZES:
        print(f"\n--- Testing with {size:,} orders ---")

        batch_times = []
        batch_late_percentages = []

        for run in range(1, RUNS + 1):
            result = run_batch_pipeline(size)

            batch_times.append(
                result["processing_time_seconds"]
            )

            batch_late_percentages.append(
                result["late_percentage"]
            )

            save_result(cursor, result, run)
            conn.commit()

            print(
                f"  Batch run {run}: "
                f"{result['processing_time_seconds']:.4f}s"
            )

        batch_mean = float(np.mean(batch_times))
        batch_std = float(np.std(batch_times, ddof=1))
        batch_median = float(np.median(batch_times))

        print(
            f"  Batch Mean: {batch_mean:.4f}s | "
            f"Std: {batch_std:.4f}s"
        )

        realtime_times = []
        realtime_late_percentages = []

        for run in range(1, RUNS + 1):
            result = run_realtime_pipeline(size)

            realtime_times.append(
                result["processing_time_seconds"]
            )

            realtime_late_percentages.append(
                result["late_percentage"]
            )

            save_result(cursor, result, run)
            conn.commit()

            print(
                f"  Real-time run {run}: "
                f"{result['processing_time_seconds']:.4f}s"
            )

        realtime_mean = float(np.mean(realtime_times))
        realtime_std = float(
            np.std(realtime_times, ddof=1)
        )
        realtime_median = float(
            np.median(realtime_times)
        )

        print(
            f"  Real-time Mean: {realtime_mean:.4f}s | "
            f"Std: {realtime_std:.4f}s"
        )

        summary.append({
            "data_size": size,
            "batch_mean": round(batch_mean, 4),
            "batch_std": round(batch_std, 4),
            "batch_median": round(batch_median, 4),
            "realtime_mean": round(realtime_mean, 4),
            "realtime_std": round(realtime_std, 4),
            "realtime_median": round(realtime_median, 4),
            "batch_late_percentage": round(
                float(np.mean(batch_late_percentages)), 2
            ),
            "realtime_late_percentage": round(
                float(np.mean(realtime_late_percentages)), 2
            )
        })

    print("\n" + "=" * 70)
    print("FINAL SUMMARY")
    print("=" * 70)

    print(
        f"{'Size':<10}"
        f"{'Batch Mean':<14}"
        f"{'Batch Std':<12}"
        f"{'RT Mean':<14}"
        f"{'RT Std':<12}"
    )

    print("-" * 70)

    for result in summary:
        print(
            f"{result['data_size']:<10}"
            f"{result['batch_mean']:<14.4f}"
            f"{result['batch_std']:<12.4f}"
            f"{result['realtime_mean']:<14.4f}"
            f"{result['realtime_std']:<12.4f}"
        )

    df = pd.DataFrame(summary)
    df.to_csv(SUMMARY_FILE, index=False)

    conn.close()

    print("\nResults saved to:")
    print(SUMMARY_FILE)


if __name__ == "__main__":
    run_all_benchmarks()