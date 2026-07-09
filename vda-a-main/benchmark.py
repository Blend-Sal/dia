import os
import random
import statistics
import time
from datetime import datetime, timezone, timedelta

from pymongo import MongoClient


MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017/ecommerce?replicaSet=rs0&w=majority"
)

RUNS = int(os.getenv("RUNS", "100"))

mongo = MongoClient(MONGO_URI)
db = mongo["ecommerce"]


def measure(name, func):
    times = []

    for i in range(RUNS):
        start = time.perf_counter()
        result = func()
        end = time.perf_counter()

        duration_ms = (end - start) * 1000
        times.append(duration_ms)

        print(f"{name} Lauf {i + 1}: {duration_ms:.2f} ms")

    print("")
    print(f"=== {name} Ergebnis ===")
    print(f"Durchläufe: {RUNS}")
    print(f"Mittelwert: {statistics.mean(times):.2f} ms")
    print(f"Standardabweichung: {statistics.stdev(times):.2f} ms")
    print(f"Minimum: {min(times):.2f} ms")
    print(f"Maximum: {max(times):.2f} ms")
    print("")

    return times


def get_random_categories():
    return db.sales_events.distinct("kategorie")


def get_random_customers():
    return db.bestellungen.distinct("kunde")


categories = get_random_categories()
customers = [c for c in get_random_customers() if c is not None]

if not categories:
    raise RuntimeError("Keine Kategorien in sales_events gefunden.")

if not customers:
    raise RuntimeError("Keine Kunden in bestellungen gefunden.")


max_date_doc = db.sales_events.find_one(
    sort=[("datum", -1)],
    projection={"datum": 1}
)

max_date = max_date_doc["datum"]
since = max_date - timedelta(days=60)


def benchmark_top_customers():
    category = random.choice(categories)

    pipeline = [
        {
            "$match": {
                "kategorie": category,
                "datum": {"$gte": since}
            }
        },
        {
            "$group": {
                "_id": "$kunde",
                "umsatz": {"$sum": "$preis"},
                "anzahl": {"$sum": 1}
            }
        },
        {
            "$sort": {
                "umsatz": -1
            }
        },
        {
            "$limit": 10
        }
    ]

    return list(db.sales_events.aggregate(pipeline))


def benchmark_recommendations():
    customer = random.choice(customers)

    bought_articles = db.sales_events.distinct(
        "artikel",
        {"kunde": customer}
    )

    if not bought_articles:
        return []

    bought_article_docs = list(db.artikel.find(
        {"_id": {"$in": bought_articles}},
        {"beschreibung": 1}
    ))

    if not bought_article_docs:
        return []

    search_text = " ".join(
        article.get("beschreibung", "")
        for article in bought_article_docs
        if article.get("beschreibung")
    )

    if not search_text.strip():
        return []

    recommendations = list(db.artikel.find(
        {
            "$text": {"$search": search_text},
            "_id": {"$nin": bought_articles},
            "bestand": {"$gt": 0}
        },
        {
            "score": {"$meta": "textScore"},
            "beschreibung": 1,
            "preis": 1,
            "kategorie": 1
        }
    ).sort(
        [("score", {"$meta": "textScore"})]
    ).limit(5))

    return recommendations


if __name__ == "__main__":
    print("Starte Benchmark...")
    print(f"RUNS={RUNS}")
    print("")

    measure("Top 10 Kunden je Kategorie letzte 60 Tage", benchmark_top_customers)
    measure("5 Artikel-Empfehlungen je Kunde", benchmark_recommendations)

    print("Benchmark abgeschlossen.")