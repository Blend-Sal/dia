import ast
import csv
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer
from pymongo import MongoClient

from db_logic import process_event_batch


MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017/ecommerce?replicaSet=rs0&w=majority"
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "stationaere-kaeufe")
CSV_DIR = Path(os.getenv("CSV_DIR", "data"))

RESET_DB = os.getenv("RESET_DB", "true").lower() == "true"
IMPORT_LIMIT = int(os.getenv("IMPORT_LIMIT", "0"))

ONLINE_BATCH_SIZE = int(os.getenv("ONLINE_BATCH_SIZE", "2500"))
METRIC_INTERVAL_SECONDS = int(os.getenv("METRIC_INTERVAL_SECONDS", "60"))
WRITE_MODE = os.getenv("WRITE_MODE", "bulk")

mongo = MongoClient(
    MONGO_URI,
    maxPoolSize=50,
    serverSelectionTimeoutMS=30000
)

db = mongo["ecommerce"]

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
    key_serializer=lambda v: str(v).encode("utf-8"),
    linger_ms=100,
    batch_size=65536,
    compression_type="gzip",
    acks=1,
    retries=5,
    max_block_ms=60000
)


def to_int(value, default=None):
    try:
        if value is None or value == "":
            return default

        return int(float(value))

    except Exception:
        return default


def to_float(value, default=0.0):
    try:
        if value is None or value == "":
            return default

        return float(str(value).replace(",", "."))

    except Exception:
        return default


def parse_items(value):
    if isinstance(value, list):
        return value

    try:
        return ast.literal_eval(value)

    except Exception:
        return []


def load_kategorien():
    result = []

    with open(CSV_DIR / "kategorie.csv", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row in reader:
            result.append({
                "_id": to_int(row["ID_Category"]),
                "name": row["Category"]
            })

    return result


def load_artikel():
    result = []

    with open(CSV_DIR / "artikel.csv", newline="", encoding="cp1252") as f:
        reader = csv.DictReader(f)

        for row in reader:
            result.append({
                "_id": str(row["Artikel_Code"]),
                "beschreibung": row["Beschreibung"],
                "preis": to_float(row["Preis"]),
                "bestand": to_int(row["Bestand"], 0),
                "kategorie": to_int(row["Kategorie"])
            })

    return result


def load_kunden():
    result = []

    with open(CSV_DIR / "kunden.csv", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row in reader:
            customer_id = to_int(row["CustomerID"])

            if customer_id is None:
                continue

            result.append({
                "_id": customer_id,
                "name": row["Name"],
                "budget": to_float(row["budget"]),
                "praferenz_kategorie": to_int(row["kategorie"]),
                "passworthash": row["Password_hashed"]
            })

    return result


def load_orders():
    orders = {}

    with open(CSV_DIR / "orders.csv", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row in reader:
            order_id = to_int(row["orderID"])

            if order_id is None:
                continue

            items = parse_items(row["items"])

            positionen = [
                {
                    "position": index + 1,
                    "artikel": str(item),
                    "preis": None,
                    "kategorie": None,
                    "retour": False
                }
                for index, item in enumerate(items)
            ]

            orders[order_id] = {
                "_id": order_id,
                "kunde": to_int(row["customer"]),
                "online": bool(to_int(row["online"], 0)),
                "datum": datetime.fromtimestamp(
                    to_int(row["date"], 0),
                    timezone.utc
                ).isoformat(),
                "total": to_float(row["total"]),
                "positionen": positionen
            }

    return orders


def load_returns():
    returns = []

    with open(CSV_DIR / "returns.csv", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row in reader:
            return_id = to_int(row["returnID"])
            order_id = to_int(row["orderID"])

            if return_id is None or order_id is None:
                continue

            returns.append({
                "_id": return_id,
                "order_id": order_id,
                "datum": datetime.fromtimestamp(
                    to_int(row["date"], 0),
                    timezone.utc
                ).isoformat()
            })

    return returns


def reset_database():
    print("Datenbank wird zurückgesetzt...", flush=True)

    collections = [
        "kunden",
        "artikel",
        "bestellungen",
        "kategorien",
        "retouren",
        "processed_events",
        "rejected_orders",
        "rejected_returns",
        "sales_events"
    ]

    for collection in collections:
        db.drop_collection(collection)

    print("Collections gelöscht.", flush=True)


def insert_master_data():
    kategorien = load_kategorien()
    artikel = load_artikel()
    kunden = load_kunden()

    if kategorien:
        db.kategorien.insert_many(kategorien, ordered=False)

    if artikel:
        db.artikel.insert_many(artikel, ordered=False)

    if kunden:
        db.kunden.insert_many(kunden, ordered=False)

    print(f"{len(kategorien)} Kategorien geladen.", flush=True)
    print(f"{len(artikel)} Artikel geladen.", flush=True)
    print(f"{len(kunden)} Kunden geladen.", flush=True)


def build_events(orders, returns):
    events = []

    for order in orders.values():
        events.append({
            "date": order["datum"],
            "type": "order",
            "online": order["online"],
            "payload": order
        })

    for retour in returns:
        order = orders.get(retour["order_id"])

        if not order:
            continue

        retour["online"] = order["online"]

        events.append({
            "date": retour["datum"],
            "type": "return",
            "online": order["online"],
            "payload": retour
        })

    events.sort(key=lambda e: e["date"])

    if IMPORT_LIMIT > 0:
        events = events[:IMPORT_LIMIT]

    return events


start_time = time.time()

if RESET_DB:
    reset_database()

insert_master_data()

print("Orders und Returns werden geladen...", flush=True)

orders = load_orders()
returns = load_returns()
events = build_events(orders, returns)

print(f"{len(events)} Events vorbereitet.", flush=True)
print(f"WRITE_MODE={WRITE_MODE}", flush=True)

online_orders = 0
online_returns = 0
online_rejected = 0
online_skipped = 0

stationary_orders = 0
stationary_returns = 0

processed_total = 0
online_batch = []
stationary_sent_total = 0
total_events = len(events)
online_metric_window = {
    "minute": 1,
    "window_start": start_time,
    "orders": 0,
    "returns": 0,
    "rejected": 0,
    "skipped": 0
}


def emit_online_metric_if_due(force=False):
    global online_metric_window

    now = time.time()
    elapsed = now - online_metric_window["window_start"]

    while elapsed >= METRIC_INTERVAL_SECONDS or (force and (
        online_metric_window["orders"] > 0
        or online_metric_window["returns"] > 0
        or online_metric_window["rejected"] > 0
        or online_metric_window["skipped"] > 0
    )):
        processed_in_window = (
            online_metric_window["orders"]
            + online_metric_window["returns"]
            + online_metric_window["rejected"]
            + online_metric_window["skipped"]
        )
        throughput = int(processed_in_window * 60 / METRIC_INTERVAL_SECONDS)

        print(
            f"ZEITREIHE online minute={online_metric_window['minute']} "
            f"durchsatz={throughput}/min "
            f"orders={online_metric_window['orders']} "
            f"returns={online_metric_window['returns']} "
            f"rejected={online_metric_window['rejected']} "
            f"skipped={online_metric_window['skipped']}",
            flush=True
        )

        online_metric_window = {
            "minute": online_metric_window["minute"] + 1,
            "window_start": online_metric_window["window_start"] + METRIC_INTERVAL_SECONDS,
            "orders": 0,
            "returns": 0,
            "rejected": 0,
            "skipped": 0
        }
        elapsed = now - online_metric_window["window_start"]


def flush_online_batch():
    global online_orders
    global online_returns
    global online_rejected
    global online_skipped
    global online_batch

    if not online_batch:
        return

    result = process_event_batch(db, online_batch)

    online_orders += result["orders"]
    online_returns += result["returns"]
    online_rejected += result["rejected"]
    online_skipped += result["skipped"]
    online_metric_window["orders"] += result["orders"]
    online_metric_window["returns"] += result["returns"]
    online_metric_window["rejected"] += result["rejected"]
    online_metric_window["skipped"] += result["skipped"]

    print(
        f"Online-Batch verarbeitet: "
        f"events={len(online_batch)}, "
        f"orders={result['orders']}, "
        f"returns={result['returns']}, "
        f"rejected={result['rejected']}, "
        f"skipped={result['skipped']}",
        flush=True
    )

    emit_online_metric_if_due()

    online_batch = []


for event in events:
    processed_total += 1

    if event["type"] == "order":
        order = event["payload"]

        if order["online"]:
            online_batch.append({
                "event_type": "order",
                "order": order
            })

            if len(online_batch) >= ONLINE_BATCH_SIZE:
                flush_online_batch()

        else:
            producer.send(
                TOPIC,
                key=order["_id"],
                value={
                    "event_type": "order",
                    "order": order
                }
            )

            stationary_orders += 1
            stationary_sent_total += 1

    elif event["type"] == "return":
        retour = event["payload"]

        if event["online"]:
            online_batch.append({
                "event_type": "return",
                "return": retour
            })

            if len(online_batch) >= ONLINE_BATCH_SIZE:
                flush_online_batch()

        else:
            producer.send(
                TOPIC,
                key=retour["order_id"],
                value={
                    "event_type": "return",
                    "return": retour
                }
            )

            stationary_returns += 1
            stationary_sent_total += 1

    if processed_total % 10000 == 0:
        elapsed = time.time() - start_time
        per_minute = int(processed_total / elapsed * 60) if elapsed > 0 else 0

        print(
            f"Fortschritt gesamt: {processed_total}/{total_events} Events vorbereitet/gesendet "
            f"({per_minute} Events/min, online verarbeitet={online_orders + online_returns + online_rejected + online_skipped}, "
            f"stationaer an Kafka gesendet={stationary_sent_total})",
            flush=True
        )


flush_online_batch()
emit_online_metric_if_due(force=True)

print("Warte auf Kafka Producer Flush...", flush=True)
producer.flush()
producer.close()

duration = time.time() - start_time
events_per_minute = int(processed_total / duration * 60) if duration > 0 else 0

print("Import abgeschlossen.", flush=True)
print(f"Dauer Sekunden: {duration:.2f}", flush=True)
print(f"Durchsatz gesamt: {events_per_minute} Events/min", flush=True)
print(f"Events gesamt: {processed_total}/{total_events}", flush=True)
print("Online-Zusammenfassung:", flush=True)
print(f"  Bestellungen direkt gespeichert: {online_orders}", flush=True)
print(f"  Retouren direkt verarbeitet: {online_returns}", flush=True)
print(f"  Rejected: {online_rejected}", flush=True)
print(f"  Skipped: {online_skipped}", flush=True)
print(
    f"  Online gesamt verarbeitet: "
    f"{online_orders + online_returns + online_rejected + online_skipped}",
    flush=True
)
print("Stationär-Zusammenfassung:", flush=True)
print(f"  Bestellungen an Kafka gesendet: {stationary_orders}", flush=True)
print(f"  Retouren an Kafka gesendet: {stationary_returns}", flush=True)
print(f"  Stationär gesamt an Kafka gesendet: {stationary_sent_total}", flush=True)
print(
    "Hinweis: Für die Zeitreihe wird stationär erst im Consumer gezählt, "
    "wenn die Daten im DBS angekommen sind.",
    flush=True
)
