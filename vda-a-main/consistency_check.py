import json
import os
import time

from pymongo import MongoClient
from pymongo.read_preferences import ReadPreference


MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017/ecommerce?replicaSet=rs0&w=majority"
)
NODE_HOSTS = os.getenv(
    "NODE_HOSTS",
    "mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017"
).split(",")
RUN_ID = os.getenv("RUN_ID")
WAIT_SECONDS = int(os.getenv("WAIT_SECONDS", "120"))

primary_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=30000)
db = primary_client["ecommerce"]


def latest_run():
    if RUN_ID:
        return db.load_test_runs.find_one({"_id": RUN_ID})

    return db.load_test_runs.find_one(
        {"status": "completed"},
        sort=[("completed_at", -1)]
    )


def node_snapshot(host, run_id):
    uri = f"mongodb://{host}/ecommerce?directConnection=true&readPreference=secondaryPreferred"
    client = MongoClient(
        uri,
        serverSelectionTimeoutMS=10000,
        read_preference=ReadPreference.SECONDARY_PREFERRED
    )
    node_db = client["ecommerce"]
    aggregate = list(node_db.load_test_documents.aggregate([
        {"$match": {"run_id": run_id}},
        {
            "$group": {
                "_id": "$kind",
                "documents": {"$sum": 1},
                "value_sum": {"$sum": "$value"},
                "update_count_sum": {"$sum": "$update_count"}
            }
        },
        {"$sort": {"_id": 1}}
    ]))
    repl = client.admin.command("replSetGetStatus")
    member = next(
        item for item in repl["members"]
        if item["name"].startswith(host.split(":")[0])
    )
    return {
        "host": host,
        "state": member["stateStr"],
        "aggregates": aggregate
    }


def normalized(snapshot):
    return {
        row["_id"]: {
            "documents": row["documents"],
            "value_sum": row.get("value_sum", 0),
            "update_count_sum": row.get("update_count_sum", 0)
        }
        for row in snapshot["aggregates"]
    }


def main():
    run = latest_run()
    if not run:
        raise RuntimeError("Kein abgeschlossener Lasttest gefunden.")

    run_id = run["_id"]
    expected = run.get("expected_consistency", {})
    deadline = time.time() + WAIT_SECONDS

    while True:
        snapshots = [node_snapshot(host, run_id) for host in NODE_HOSTS]
        normalized_nodes = [normalized(snapshot) for snapshot in snapshots]
        all_equal = all(item == normalized_nodes[0] for item in normalized_nodes[1:])

        primary_values = normalized_nodes[0]
        inserts_ok = (
            primary_values.get("insert", {}).get("documents", 0)
            == expected.get("insert_documents", 0)
        )
        updates_ok = (
            primary_values.get("seed", {}).get("update_count_sum", 0)
            == expected.get("update_increments", 0)
        )

        if all_equal and inserts_ok and updates_ok:
            result = {
                "run_id": run_id,
                "consistent": True,
                "expected": expected,
                "nodes": snapshots
            }
            print("KONSISTENZ_OK " + json.dumps(result, default=str, indent=2))
            return

        if time.time() >= deadline:
            result = {
                "run_id": run_id,
                "consistent": False,
                "expected": expected,
                "all_nodes_equal": all_equal,
                "inserts_ok": inserts_ok,
                "updates_ok": updates_ok,
                "nodes": snapshots
            }
            print("KONSISTENZ_FEHLER " + json.dumps(result, default=str, indent=2))
            raise SystemExit(1)

        print("Warte auf Replikation ...", flush=True)
        time.sleep(5)


if __name__ == "__main__":
    main()
