import json
import os
import time

from kafka import KafkaConsumer
from pymongo import MongoClient

from db_logic import process_event_batch


MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017/ecommerce?replicaSet=rs0&w=majority"
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "stationaere-kaeufe")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "2500"))
METRIC_INTERVAL_SECONDS = int(os.getenv("METRIC_INTERVAL_SECONDS", "60"))
WRITE_MODE = os.getenv("WRITE_MODE", "bulk")

mongo = MongoClient(
    MONGO_URI,
    maxPoolSize=50,
    serverSelectionTimeoutMS=30000
)

db = mongo["ecommerce"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),

    group_id="mongo-consumer",

    auto_offset_reset="earliest",
    enable_auto_commit=False,

    max_poll_records=BATCH_SIZE,
    fetch_min_bytes=1,
    fetch_max_wait_ms=500,

    session_timeout_ms=30000,
    heartbeat_interval_ms=10000
)

print(
    f"Consumer gestartet. Batchgröße: {BATCH_SIZE}, WRITE_MODE={WRITE_MODE}",
    flush=True
)

total_orders = 0
total_returns = 0
total_rejected = 0
total_skipped = 0
total_batches = 0
start_time = time.time()
stationary_metric_window = {
    "minute": 1,
    "window_start": start_time,
    "orders": 0,
    "returns": 0,
    "rejected": 0,
    "skipped": 0
}


def emit_stationary_metric_if_due(force=False):
    global stationary_metric_window

    now = time.time()
    elapsed = now - stationary_metric_window["window_start"]

    while elapsed >= METRIC_INTERVAL_SECONDS or (force and (
        stationary_metric_window["orders"] > 0
        or stationary_metric_window["returns"] > 0
        or stationary_metric_window["rejected"] > 0
        or stationary_metric_window["skipped"] > 0
    )):
        processed_in_window = (
            stationary_metric_window["orders"]
            + stationary_metric_window["returns"]
            + stationary_metric_window["rejected"]
            + stationary_metric_window["skipped"]
        )
        throughput = int(processed_in_window * 60 / METRIC_INTERVAL_SECONDS)

        print(
            f"ZEITREIHE stationaer minute={stationary_metric_window['minute']} "
            f"durchsatz={throughput}/min "
            f"orders={stationary_metric_window['orders']} "
            f"returns={stationary_metric_window['returns']} "
            f"rejected={stationary_metric_window['rejected']} "
            f"skipped={stationary_metric_window['skipped']}",
            flush=True
        )

        stationary_metric_window = {
            "minute": stationary_metric_window["minute"] + 1,
            "window_start": stationary_metric_window["window_start"] + METRIC_INTERVAL_SECONDS,
            "orders": 0,
            "returns": 0,
            "rejected": 0,
            "skipped": 0
        }
        elapsed = now - stationary_metric_window["window_start"]

while True:
    records = consumer.poll(
        timeout_ms=1000,
        max_records=BATCH_SIZE
    )

    batch = []

    for partition_records in records.values():
        for msg in partition_records:
            batch.append(msg.value)

    if not batch:
        continue

    try:
        result = process_event_batch(db, batch)

        consumer.commit()

        total_orders += result["orders"]
        total_returns += result["returns"]
        total_rejected += result["rejected"]
        total_skipped += result["skipped"]
        total_batches += 1
        stationary_metric_window["orders"] += result["orders"]
        stationary_metric_window["returns"] += result["returns"]
        stationary_metric_window["rejected"] += result["rejected"]
        stationary_metric_window["skipped"] += result["skipped"]

        elapsed = time.time() - start_time
        total_processed = total_orders + total_returns + total_rejected + total_skipped
        throughput = int(total_processed / elapsed * 60) if elapsed > 0 else 0

        print(
            f"Batch verarbeitet: "
            f"events={len(batch)}, "
            f"orders={result['orders']}, "
            f"returns={result['returns']}, "
            f"rejected={result['rejected']}, "
            f"skipped={result['skipped']}, "
            f"gesamt={total_processed}, "
            f"durchsatz={throughput}/min",
            flush=True
        )

        emit_stationary_metric_if_due()

    except Exception as e:
        print(f"Fehler beim Verarbeiten des Batches: {e}", flush=True)
        raise
