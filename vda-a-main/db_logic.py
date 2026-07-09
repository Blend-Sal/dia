import os
from datetime import datetime, timezone, timedelta

from pymongo import InsertOne, UpdateOne


FAST_IMPORT = os.getenv("FAST_IMPORT", "true").lower() == "true"
BULK_CHUNK_SIZE = int(os.getenv("BULK_CHUNK_SIZE", "2000"))
WRITE_MODE = os.getenv("WRITE_MODE", "bulk").lower()


def parse_datetime(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)

        return value.astimezone(timezone.utc)

    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, timezone.utc)

    if isinstance(value, str):
        if value.isdigit():
            return datetime.fromtimestamp(int(value), timezone.utc)

        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))

        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)

        return dt.astimezone(timezone.utc)

    return datetime.now(timezone.utc)


def normalize_event(event):
    event_type = event.get("event_type")

    if event_type == "order":
        return "order", event["order"]

    if event_type == "return":
        return "return", event["return"]

    return "order", event


def bulk_write_chunked(collection, operations):
    if not operations:
        return

    if WRITE_MODE == "single":
        for operation in operations:
            if isinstance(operation, UpdateOne):
                collection.update_one(
                    operation._filter,
                    operation._doc,
                    upsert=bool(operation._upsert)
                )
            elif isinstance(operation, InsertOne):
                collection.insert_one(operation._doc)
        return

    for i in range(0, len(operations), BULK_CHUNK_SIZE):
        collection.bulk_write(
            operations[i:i + BULK_CHUNK_SIZE],
            ordered=False
        )


def insert_many_chunked(collection, documents):
    if not documents:
        return

    if WRITE_MODE == "single":
        for document in documents:
            collection.insert_one(document)
        return

    for i in range(0, len(documents), BULK_CHUNK_SIZE):
        collection.insert_many(
            documents[i:i + BULK_CHUNK_SIZE],
            ordered=False
        )


def process_event_batch(db, events):
    stats = {
        "orders": 0,
        "returns": 0,
        "rejected": 0,
        "skipped": 0
    }

    if not events:
        return stats

    normalized_events = [normalize_event(e) for e in events]

    artikel_ids = set()
    order_ids_for_returns = set()
    event_ids = []

    for event_type, payload in normalized_events:
        if event_type == "order":
            event_ids.append(f"order:{payload['_id']}")

            for pos in payload.get("positionen", []):
                artikel_ids.add(pos["artikel"])

        elif event_type == "return":
            event_ids.append(f"return:{payload['_id']}")
            order_ids_for_returns.add(payload["order_id"])

    artikel_map = {}

    if artikel_ids:
        artikel_map = {
            artikel["_id"]: artikel
            for artikel in db.artikel.find(
                {"_id": {"$in": list(artikel_ids)}},
                {
                    "bestand": 1,
                    "preis": 1,
                    "kategorie": 1
                }
            )
        }

    order_map = {}

    if order_ids_for_returns:
        order_map = {
            order["_id"]: order
            for order in db.bestellungen.find(
                {"_id": {"$in": list(order_ids_for_returns)}}
            )
        }

    processed_ids = set()

    if not FAST_IMPORT and event_ids:
        processed_ids = {
            e["_id"]
            for e in db.processed_events.find(
                {"_id": {"$in": event_ids}},
                {"_id": 1}
            )
        }

    order_insert_docs = []
    order_update_ops = []

    artikel_ops = []

    retour_insert_docs = []
    retour_update_ops = []

    rejected_order_docs = []
    rejected_order_ops = []

    rejected_return_docs = []
    rejected_return_ops = []

    sales_insert_docs = []
    sales_update_ops = []

    processed_ops = []

    local_orders = {}

    for event_type, payload in normalized_events:

        if event_type == "order":
            order_id = payload["_id"]
            event_id = f"order:{order_id}"

            if not FAST_IMPORT and event_id in processed_ids:
                stats["skipped"] += 1
                continue

            positionen = payload.get("positionen", [])
            valid = True
            invalid_artikel = None

            for pos in positionen:
                artikel_id = pos["artikel"]
                artikel = artikel_map.get(artikel_id)

                if not artikel or artikel.get("bestand", 0) <= 0:
                    valid = False
                    invalid_artikel = artikel_id
                    break

                artikel["bestand"] = artikel.get("bestand", 0) - 1

                pos["preis"] = artikel.get("preis", 0)
                pos["kategorie"] = artikel.get("kategorie")

            if not valid:
                rejected_doc = {
                    "_id": f"rejected:{order_id}",
                    "order_id": order_id,
                    "reason": "Artikel nicht verfügbar",
                    "artikel": invalid_artikel,
                    "datum": datetime.now(timezone.utc)
                }

                if FAST_IMPORT:
                    rejected_order_docs.append(rejected_doc)
                else:
                    rejected_order_ops.append(UpdateOne(
                        {"_id": rejected_doc["_id"]},
                        {"$set": rejected_doc},
                        upsert=True
                    ))

                    processed_ops.append(UpdateOne(
                        {"_id": event_id},
                        {"$set": {"processed_at": datetime.now(timezone.utc)}},
                        upsert=True
                    ))

                stats["rejected"] += 1
                continue

            payload["datum"] = parse_datetime(payload["datum"])
            payload["retourniert"] = False

            local_orders[order_id] = payload

            if FAST_IMPORT:
                order_insert_docs.append(payload)
            else:
                order_update_ops.append(UpdateOne(
                    {"_id": order_id},
                    {"$set": payload},
                    upsert=True
                ))

            for pos in positionen:
                artikel_ops.append(UpdateOne(
                    {
                        "_id": pos["artikel"],
                        "bestand": {"$gt": 0}
                    },
                    {
                        "$inc": {"bestand": -1}
                    }
                ))

                sales_doc = {
                    "_id": f"{order_id}:{pos['position']}",
                    "order_id": order_id,
                    "position": pos["position"],
                    "kunde": payload.get("kunde"),
                    "datum": payload["datum"],
                    "artikel": pos["artikel"],
                    "kategorie": pos.get("kategorie"),
                    "preis": pos.get("preis", 0),
                    "online": payload.get("online", False)
                }

                if FAST_IMPORT:
                    sales_insert_docs.append(sales_doc)
                else:
                    sales_update_ops.append(UpdateOne(
                        {
                            "order_id": order_id,
                            "position": pos["position"]
                        },
                        {"$set": sales_doc},
                        upsert=True
                    ))

            if not FAST_IMPORT:
                processed_ops.append(UpdateOne(
                    {"_id": event_id},
                    {"$set": {"processed_at": datetime.now(timezone.utc)}},
                    upsert=True
                ))

            stats["orders"] += 1

        elif event_type == "return":
            return_id = payload["_id"]
            order_id = payload["order_id"]
            event_id = f"return:{return_id}"

            if not FAST_IMPORT and event_id in processed_ids:
                stats["skipped"] += 1
                continue

            order = local_orders.get(order_id) or order_map.get(order_id)

            if not order:
                rejected_doc = {
                    "_id": f"rejected-return:{return_id}",
                    "return_id": return_id,
                    "order_id": order_id,
                    "reason": "Bestellung nicht gefunden",
                    "datum": datetime.now(timezone.utc)
                }

                if FAST_IMPORT:
                    rejected_return_docs.append(rejected_doc)
                else:
                    rejected_return_ops.append(UpdateOne(
                        {"_id": rejected_doc["_id"]},
                        {"$set": rejected_doc},
                        upsert=True
                    ))

                    processed_ops.append(UpdateOne(
                        {"_id": event_id},
                        {"$set": {"processed_at": datetime.now(timezone.utc)}},
                        upsert=True
                    ))

                stats["rejected"] += 1
                continue

            if order.get("retourniert"):
                if not FAST_IMPORT:
                    processed_ops.append(UpdateOne(
                        {"_id": event_id},
                        {"$set": {"processed_at": datetime.now(timezone.utc)}},
                        upsert=True
                    ))

                stats["skipped"] += 1
                continue

            order_date = parse_datetime(order["datum"])
            return_date = parse_datetime(payload["datum"])

            if return_date > order_date + timedelta(days=14):
                rejected_doc = {
                    "_id": f"rejected-return:{return_id}",
                    "return_id": return_id,
                    "order_id": order_id,
                    "reason": "Widerrufsfrist überschritten",
                    "datum": return_date
                }

                if FAST_IMPORT:
                    rejected_return_docs.append(rejected_doc)
                else:
                    rejected_return_ops.append(UpdateOne(
                        {"_id": rejected_doc["_id"]},
                        {"$set": rejected_doc},
                        upsert=True
                    ))

                    processed_ops.append(UpdateOne(
                        {"_id": event_id},
                        {"$set": {"processed_at": datetime.now(timezone.utc)}},
                        upsert=True
                    ))

                stats["rejected"] += 1
                continue

            for pos in order.get("positionen", []):
                artikel_id = pos["artikel"]

                artikel_ops.append(UpdateOne(
                    {"_id": artikel_id},
                    {"$inc": {"bestand": 1}}
                ))

                if artikel_id in artikel_map:
                    artikel_map[artikel_id]["bestand"] = artikel_map[artikel_id].get("bestand", 0) + 1

            if order_id in local_orders:
                order["retourniert"] = True
                order["retour_datum"] = return_date
            else:
                order_update_ops.append(UpdateOne(
                    {"_id": order_id},
                    {
                        "$set": {
                            "retourniert": True,
                            "retour_datum": return_date
                        }
                    }
                ))

            retour_doc = {
                "_id": return_id,
                "order_id": order_id,
                "datum": return_date,
                "positionen": order.get("positionen", [])
            }

            if FAST_IMPORT:
                retour_insert_docs.append(retour_doc)
            else:
                retour_update_ops.append(UpdateOne(
                    {"_id": return_id},
                    {"$set": retour_doc},
                    upsert=True
                ))

                processed_ops.append(UpdateOne(
                    {"_id": event_id},
                    {"$set": {"processed_at": datetime.now(timezone.utc)}},
                    upsert=True
                ))

            stats["returns"] += 1

    if order_insert_docs:
        insert_many_chunked(db.bestellungen, order_insert_docs)

    bulk_write_chunked(db.bestellungen, order_update_ops)

    bulk_write_chunked(db.artikel, artikel_ops)

    if retour_insert_docs:
        insert_many_chunked(db.retouren, retour_insert_docs)

    bulk_write_chunked(db.retouren, retour_update_ops)

    if rejected_order_docs:
        insert_many_chunked(db.rejected_orders, rejected_order_docs)

    bulk_write_chunked(db.rejected_orders, rejected_order_ops)

    if rejected_return_docs:
        insert_many_chunked(db.rejected_returns, rejected_return_docs)

    bulk_write_chunked(db.rejected_returns, rejected_return_ops)

    if sales_insert_docs:
        insert_many_chunked(db.sales_events, sales_insert_docs)

    bulk_write_chunked(db.sales_events, sales_update_ops)

    bulk_write_chunked(db.processed_events, processed_ops)

    return stats
