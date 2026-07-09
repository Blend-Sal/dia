import os
import statistics
import time
from datetime import timedelta

from pymongo import MongoClient


MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017/ecommerce?replicaSet=rs0&w=majority"
)

SAMPLE_SIZE = int(os.getenv("SAMPLE_SIZE", "50000"))
RUNS = int(os.getenv("RUNS", "5"))

DEMO_ORDERS = "live_demo_bestellungen"
DEMO_SALES = "live_demo_sales_events"

mongo = MongoClient(MONGO_URI, serverSelectionTimeoutMS=30000)
db = mongo["ecommerce"]


def measure(name, func):
    times = []
    result = None

    print("  Aufwärmlauf (nicht gemessen) ...")
    func()

    for run in range(1, RUNS + 1):
        start = time.perf_counter()
        result = func()
        duration_ms = (time.perf_counter() - start) * 1000
        times.append(duration_ms)
        print(f"  Lauf {run}: {duration_ms:.2f} ms")

    deviation = statistics.stdev(times) if len(times) > 1 else 0.0
    print(f"  Mittelwert: {statistics.mean(times):.2f} ms")
    print(f"  Standardabweichung: {deviation:.2f} ms")
    print(f"  Ergebniszeilen: {len(result)}")
    print("")

    return statistics.mean(times), result


def create_order_sample():
    db.drop_collection(DEMO_ORDERS)
    db.bestellungen.aggregate([
        {"$sort": {"datum": -1}},
        {"$limit": SAMPLE_SIZE},
        {"$out": DEMO_ORDERS}
    ], allowDiskUse=True)


def create_flat_sales_collection():
    db.drop_collection(DEMO_SALES)
    db[DEMO_ORDERS].aggregate([
        {"$unwind": "$positionen"},
        {
            "$project": {
                "_id": {
                    "$concat": [
                        {"$toString": "$_id"},
                        ":",
                        {"$toString": "$positionen.position"}
                    ]
                },
                "order_id": "$_id",
                "position": "$positionen.position",
                "kunde": 1,
                "datum": 1,
                "artikel": "$positionen.artikel",
                "kategorie": "$positionen.kategorie",
                "preis": "$positionen.preis",
                "online": 1
            }
        },
        {"$out": DEMO_SALES}
    ], allowDiskUse=True)


def select_category():
    result = list(db[DEMO_ORDERS].aggregate([
        {"$unwind": "$positionen"},
        {"$match": {"positionen.kategorie": {"$ne": None}}},
        {"$group": {"_id": "$positionen.kategorie", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
        {"$limit": 1}
    ]))

    if not result:
        raise RuntimeError("Keine Kategorie in der Demo-Stichprobe gefunden.")

    return result[0]["_id"]


def nested_query(category, since):
    return list(db[DEMO_ORDERS].aggregate([
        {
            "$match": {
                "datum": {"$gte": since},
                "positionen.kategorie": category
            }
        },
        {"$unwind": "$positionen"},
        {"$match": {"positionen.kategorie": category}},
        {
            "$group": {
                "_id": "$kunde",
                "umsatz": {"$sum": "$positionen.preis"},
                "anzahl": {"$sum": 1}
            }
        },
        {"$sort": {"umsatz": -1, "_id": 1}},
        {"$limit": 10}
    ], allowDiskUse=True))


def flat_query(category, since):
    return list(db[DEMO_SALES].aggregate([
        {"$match": {"kategorie": category, "datum": {"$gte": since}}},
        {
            "$group": {
                "_id": "$kunde",
                "umsatz": {"$sum": "$preis"},
                "anzahl": {"$sum": 1}
            }
        },
        {"$sort": {"umsatz": -1, "_id": 1}},
        {"$limit": 10}
    ], allowDiskUse=True))


def normalize_result(result):
    return [
        (row["_id"], round(float(row["umsatz"]), 2), row["anzahl"])
        for row in result
    ]


def main():
    if RUNS < 1:
        raise ValueError("RUNS muss mindestens 1 sein.")

    print("=== Live-Demo: Datenmodellierung und Compound-Index ===")
    print(f"Stichprobe: {SAMPLE_SIZE} Bestellungen, Messläufe je Zustand: {RUNS}")
    print("Produktive Collections und Indizes werden nicht verändert.\n")

    print("Vorbereitung: Erzeuge verschachtelte Demo-Collection ohne Performance-Indizes ...")
    create_order_sample()
    order_count = db[DEMO_ORDERS].count_documents({})
    max_date = db[DEMO_ORDERS].find_one(
        sort=[("datum", -1)], projection={"datum": 1}
    )["datum"]
    since = max_date - timedelta(days=60)
    category = select_category()
    print(f"  Dokumente: {order_count}, Kategorie: {category}, Zeitraum ab: {since}\n")

    print("Zustand 1: Verschachtelte bestellungen-Struktur, ohne Performance-Index")
    nested_mean, nested_result = measure(
        "Verschachtelte Struktur",
        lambda: nested_query(category, since)
    )

    print("Massnahme 1: Verkaufspositionen werden live in eine flache Collection umstrukturiert ...")
    transform_start = time.perf_counter()
    create_flat_sales_collection()
    transform_seconds = time.perf_counter() - transform_start
    sales_count = db[DEMO_SALES].count_documents({})
    print(f"  {sales_count} sales_events-Dokumente in {transform_seconds:.2f} s erzeugt.\n")

    print("Zustand 2: Flache sales_events-Struktur, noch ohne Performance-Index")
    flat_mean, flat_result = measure(
        "Flache Struktur ohne Index",
        lambda: flat_query(category, since)
    )

    if normalize_result(nested_result) != normalize_result(flat_result):
        raise RuntimeError(
            "Die verschachtelte und die flache Abfrage liefern unterschiedliche Ergebnisse."
    )
    print("  Fachliche Kontrolle: Beide Datenmodelle liefern dasselbe Top-10-Ergebnis.\n")

    print("Massnahme 2: Compound-Index für sales_events wird live angelegt ...")
    sales_index_start = time.perf_counter()
    index_name = db[DEMO_SALES].create_index([
        ("kategorie", 1),
        ("datum", -1),
        ("kunde", 1)
    ])
    sales_index_seconds = time.perf_counter() - sales_index_start
    print(f"  Index erstellt: {index_name} in {sales_index_seconds:.2f} s")
    print(f"  Vorhandene Indizes: {[index['name'] for index in db[DEMO_SALES].list_indexes()]}\n")

    print("Zustand 3: Flache sales_events-Struktur mit Compound-Index")
    indexed_mean, indexed_result = measure(
        "Flache Struktur mit Index",
        lambda: flat_query(category, since)
    )

    if normalize_result(flat_result) != normalize_result(indexed_result):
        raise RuntimeError("Die Indexierung hat das fachliche Abfrageergebnis verändert.")

    print("=== Zusammenfassung ===")
    print(f"Verschachtelt, ohne Index: {nested_mean:.2f} ms")
    print(f"Flach, ohne Index:        {flat_mean:.2f} ms")
    print(f"Flach, mit Index:         {indexed_mean:.2f} ms")
    if indexed_mean > 0:
        print(f"Gesamtverbesserung:        Faktor {nested_mean / indexed_mean:.2f}")
    print(f"Demo-Collections bleiben zur Kontrolle erhalten: {DEMO_ORDERS}, {DEMO_SALES}")


if __name__ == "__main__":
    main()
