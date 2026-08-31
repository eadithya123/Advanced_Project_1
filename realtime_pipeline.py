import json
import os
import time

import pandas as pd
from confluent_kafka import Consumer, Producer


PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..")
)

DATA_DIR = os.path.join(
    PROJECT_ROOT,
    "archive",
)

ORDERS_FILE = os.path.join(
    DATA_DIR,
    "olist_orders_dataset.csv",
)

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "olist-orders"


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
        orders[
            "order_delivered_customer_date"
        ],
        errors="coerce",
    )

    orders[
        "order_estimated_delivery_date"
    ] = pd.to_datetime(
        orders[
            "order_estimated_delivery_date"
        ],
        errors="coerce",
    )

    return orders


def run_producer(data_size=1000):

    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP
        }
    )

    orders = load_orders().head(
        data_size
    )

    print(
        f"Starting to stream "
        f"{len(orders):,} orders to Kafka..."
    )

    start_time = time.perf_counter()

    for _, row in orders.iterrows():

        order = {
            "order_id": row["order_id"],
            "customer_id": row["customer_id"],
            "order_status": row["order_status"],
            "order_purchase_timestamp": (
                str(
                    row[
                        "order_purchase_timestamp"
                    ]
                )
                if pd.notna(
                    row[
                        "order_purchase_timestamp"
                    ]
                )
                else None
            ),
            "order_delivered_customer_date": (
                str(
                    row[
                        "order_delivered_customer_date"
                    ]
                )
                if pd.notna(
                    row[
                        "order_delivered_customer_date"
                    ]
                )
                else None
            ),
            "order_estimated_delivery_date": (
                str(
                    row[
                        "order_estimated_delivery_date"
                    ]
                )
                if pd.notna(
                    row[
                        "order_estimated_delivery_date"
                    ]
                )
                else None
            ),
        }

        producer.produce(
            TOPIC,
            value=json.dumps(
                order
            ).encode("utf-8"),
        )

        producer.poll(0)

    producer.flush()

    end_time = time.perf_counter()

    print(
        f"Streamed {len(orders):,} orders in "
        f"{end_time - start_time:.2f} seconds"
    )


def run_consumer(expected_orders=1000):

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": (
                f"olist-group-{time.time_ns()}"
            ),
            "auto.offset.reset": "latest",
        }
    )

    consumer.subscribe(
        [TOPIC]
    )

    print(
        "Starting real-time consumer..."
    )

    total = 0
    delivered = 0
    late = 0

    start_time = time.perf_counter()

    while total < expected_orders:

        msg = consumer.poll(
            timeout=5.0
        )

        if msg is None:
            continue

        if msg.error():
            print(
                f"Kafka error: {msg.error()}"
            )
            continue

        order = json.loads(
            msg.value().decode("utf-8")
        )

        total += 1

        if (
            order["order_status"]
            == "delivered"
        ):

            delivered += 1

            delivered_date = pd.to_datetime(
                order[
                    "order_delivered_customer_date"
                ],
                errors="coerce",
            )

            estimated_date = pd.to_datetime(
                order[
                    "order_estimated_delivery_date"
                ],
                errors="coerce",
            )

            if (
                pd.notna(delivered_date)
                and pd.notna(estimated_date)
                and delivered_date
                > estimated_date
            ):
                late += 1

    end_time = time.perf_counter()

    processing_time = (
        end_time - start_time
    )

    consumer.close()

    late_percentage = (
        (late / delivered) * 100
        if delivered > 0
        else 0
    )

    print(
        "\n=== REAL-TIME PIPELINE RESULTS ==="
    )

    print(
        f"Total Orders Processed: {total:,}"
    )

    print(
        f"Delivered Orders: {delivered:,}"
    )

    print(
        f"Late Orders: {late:,}"
    )

    print(
        f"Late Order Detection Rate: "
        f"{late_percentage:.1f}%"
    )

    print(
        f"Real-Time Processing Time: "
        f"{processing_time:.2f} seconds"
    )


if __name__ == "__main__":

    DATA_SIZE = 1000

    print(
        "=== STEP 1: PRODUCING ORDERS TO KAFKA ==="
    )

    run_producer(
        data_size=DATA_SIZE
    )

    print(
        "\n=== STEP 2: CONSUMING AND PROCESSING ORDERS ==="
    )

    run_consumer(
        expected_orders=DATA_SIZE
    )