import os
import random
import statistics
import time
from datetime import timedelta

from pymongo import MongoClient


MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017/ecommerce?replicaSet=rs0"
)

RUNS = int(os.getenv("RUNS", "100"))

mongo = MongoClient(MONGO_URI)
db = mongo["ecommerce"]


def measure(name, func):
    times = []

    for i in range(RUNS):
        start = time.perf_counter()
        func()
        end = time.perf_counter()

        duration_ms = (end - start) * 1000
        times.append(duration_ms)

        print(f"{name} Lauf {i + 1}: {duration_ms:.2f} ms")

    print("")
    print(f"=== {name} Ergebnis ===")
    print(f"Mittelwert: {statistics.mean(times):.2f} ms")
    print(f"Standardabweichung: {statistics.stdev(times):.2f} ms")
    print(f"Minimum: {min(times):.2f} ms")
    print(f"Maximum: {max(times):.2f} ms")
    print("")


def get_random_categories():
    return db.bestellungen.distinct("positionen.kategorie")


def get_random_customers():
    return db.bestellungen.distinct("kunde")


categories = [c for c in get_random_categories() if c is not None]
customers = [c for c in get_random_customers() if c is not None]

if not categories:
    raise RuntimeError("Keine Kategorien gefunden.")

if not customers:
    raise RuntimeError("Keine Kunden in bestellungen gefunden.")


max_date_doc = db.bestellungen.find_one(
    sort=[("datum", -1)],
    projection={"datum": 1}
)

max_date = max_date_doc["datum"]
since = max_date - timedelta(days=60)


def benchmark_top_customers_without_sales_events():
    category = random.choice(categories)

    pipeline = [
        {
            "$match": {
                "datum": {"$gte": since}
            }
        },
        {
            "$unwind": "$positionen"
        },
        {
            "$match": {
                "positionen.kategorie": category
            }
        },
        {
            "$group": {
                "_id": "$kunde",
                "umsatz": {
                    "$sum": "$positionen.preis"
                },
                "anzahl": {
                    "$sum": 1
                }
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

    return list(db.bestellungen.aggregate(pipeline))


def benchmark_recommendations_without_sales_events():
    customer = random.choice(customers)

    bought_articles = db.bestellungen.distinct(
        "positionen.artikel",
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
    print("Benchmark OHNE sales_events")
    print(f"RUNS={RUNS}")
    print("")

    measure(
        "Top 10 Kunden je Kategorie letzte 60 Tage",
        benchmark_top_customers_without_sales_events
    )

    measure(
        "5 Artikel-Empfehlungen je Kunde",
        benchmark_recommendations_without_sales_events
    )
