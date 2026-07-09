import os

from pymongo import MongoClient


MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017/ecommerce?replicaSet=rs0&w=majority"
)
RUN_ID = os.getenv("RUN_ID")

client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=30000)
db = client["ecommerce"]


def latency(metric, operation, field):
    return metric.get("latency", {}).get(operation, {}).get(field, 0)


def main():
    query = {"_id": RUN_ID} if RUN_ID else {"status": "completed"}
    run = db.load_test_runs.find_one(query, sort=[("completed_at", -1)])
    if not run:
        raise RuntimeError("Kein abgeschlossener Lasttest gefunden.")

    print(f"Lasttest: `{run['_id']}`")
    print("")
    print(
        "| Minute | Phase | Clients | Ops/s | Insert p95 | Update p95 | "
        "Read p95 | Aggregate p95 | Fehler | Max. Repl.-Lag | Pod-CPU | Pod-RAM |"
    )
    print("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")

    for metric in run.get("minute_metrics", []):
        errors = sum(metric.get("errors", {}).values())
        lags = [
            node.get("replication_lag_seconds", 0)
            for node in metric.get("cluster", [])
            if "error" not in node
        ]
        pods = metric.get("kubernetes", {}).get("pods", [])
        pod_cpu = sum(pod.get("cpu_millicores", 0) for pod in pods)
        pod_memory = sum(pod.get("memory_mib", 0) for pod in pods)
        print(
            f"| {metric['minute']} | {metric['phase']} | {metric['active_clients']} | "
            f"{metric['throughput_ops_per_second']:.2f} | "
            f"{latency(metric, 'insert', 'p95_ms'):.2f} ms | "
            f"{latency(metric, 'update', 'p95_ms'):.2f} ms | "
            f"{latency(metric, 'read', 'p95_ms'):.2f} ms | "
            f"{latency(metric, 'aggregate', 'p95_ms'):.2f} ms | "
            f"{errors} | {max(lags, default=0):.2f} s | "
            f"{pod_cpu:.2f} m | {pod_memory:.2f} MiB |"
        )

    print("")
    print("Gesamtoperationen:", run.get("totals", {}))
    print("Fehler:", run.get("errors", {}))


if __name__ == "__main__":
    main()
