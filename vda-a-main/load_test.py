import json
import math
import os
import random
import signal
import statistics
import threading
import time
import uuid
import urllib.error
import urllib.request
from collections import defaultdict, deque
from datetime import datetime, timezone

from pymongo import InsertOne, MongoClient
from pymongo.read_preferences import ReadPreference


MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017/ecommerce?replicaSet=rs0&w=majority"
)
NODE_HOSTS = os.getenv(
    "NODE_HOSTS",
    "mongodb-0.mongodb:27017,mongodb-1.mongodb:27017,mongodb-2.mongodb:27017"
).split(",")

CLIENTS = int(os.getenv("CLIENTS", "200"))
RAMP_UP_SECONDS = int(os.getenv("RAMP_UP_SECONDS", "180"))
STEADY_SECONDS = int(os.getenv("STEADY_SECONDS", "540"))
RAMP_DOWN_SECONDS = int(os.getenv("RAMP_DOWN_SECONDS", "180"))
METRIC_INTERVAL_SECONDS = int(os.getenv("METRIC_INTERVAL_SECONDS", "60"))
SEED_DOCUMENTS = int(os.getenv("SEED_DOCUMENTS", "10000"))
LATENCY_SAMPLE_SIZE = int(os.getenv("LATENCY_SAMPLE_SIZE", "20000"))
OUTPUT_FORMAT = os.getenv("OUTPUT_FORMAT", "json").lower()
RUN_ID = os.getenv("RUN_ID", f"load-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:6]}")

TOTAL_SECONDS = RAMP_UP_SECONDS + STEADY_SECONDS + RAMP_DOWN_SECONDS
COLLECTION_NAME = "load_test_documents"
RUNS_COLLECTION_NAME = "load_test_runs"
KUBERNETES_SERVICE_HOST = os.getenv("KUBERNETES_SERVICE_HOST")
KUBERNETES_SERVICE_PORT = os.getenv("KUBERNETES_SERVICE_PORT_HTTPS", "443")
SERVICE_ACCOUNT_PATH = "/var/run/secrets/kubernetes.io/serviceaccount"

write_client = MongoClient(MONGO_URI, maxPoolSize=CLIENTS + 50, serverSelectionTimeoutMS=30000)
read_client = MongoClient(
    MONGO_URI,
    maxPoolSize=CLIENTS + 50,
    serverSelectionTimeoutMS=30000,
    read_preference=ReadPreference.SECONDARY_PREFERRED
)
db = write_client["ecommerce"]
read_db = read_client["ecommerce"]
collection = db[COLLECTION_NAME]
read_collection = read_db[COLLECTION_NAME]
runs_collection = db[RUNS_COLLECTION_NAME]

stop_event = threading.Event()
operation_lock = threading.Lock()
operation_sequence = 0


class Metrics:
    def __init__(self):
        self.lock = threading.Lock()
        self.total = defaultdict(int)
        self.window = defaultdict(int)
        self.errors = defaultdict(int)
        self.window_errors = defaultdict(int)
        self.latencies = defaultdict(lambda: deque(maxlen=LATENCY_SAMPLE_SIZE))

    def record(self, operation, latency_ms, error=False):
        with self.lock:
            if error:
                self.errors[operation] += 1
                self.window_errors[operation] += 1
                return

            self.total[operation] += 1
            self.window[operation] += 1
            self.latencies[operation].append(latency_ms)

    def snapshot(self):
        with self.lock:
            snapshot = {
                "counts": dict(self.window),
                "errors": dict(self.window_errors),
                "latencies": {
                    operation: list(values)
                    for operation, values in self.latencies.items()
                }
            }
            self.window.clear()
            self.window_errors.clear()
            self.latencies.clear()
            return snapshot

    def totals(self):
        with self.lock:
            return dict(self.total), dict(self.errors)


metrics = Metrics()


def percentile(values, percentile_value):
    if not values:
        return 0.0

    ordered = sorted(values)
    index = min(len(ordered) - 1, int((len(ordered) - 1) * percentile_value))
    return ordered[index]


def next_operation():
    global operation_sequence

    with operation_lock:
        slot = operation_sequence % 10
        operation_sequence += 1

    if slot < 3:
        return "insert"
    if slot < 6:
        return "update"
    if slot < 9:
        return "read"
    return "aggregate"


def active_clients(elapsed):
    if elapsed < RAMP_UP_SECONDS:
        if RAMP_UP_SECONDS == 0:
            return CLIENTS
        return max(1, int(CLIENTS * elapsed / RAMP_UP_SECONDS))

    elapsed -= RAMP_UP_SECONDS
    if elapsed <= STEADY_SECONDS:
        return CLIENTS

    elapsed -= STEADY_SECONDS
    if RAMP_DOWN_SECONDS == 0:
        return 0
    return max(0, int(CLIENTS * (1 - elapsed / RAMP_DOWN_SECONDS)))


def seed_data():
    collection.delete_many({"run_id": RUN_ID})
    operations = []

    for slot in range(SEED_DOCUMENTS):
        operations.append(InsertOne({
            "_id": f"{RUN_ID}:seed:{slot}",
            "run_id": RUN_ID,
            "kind": "seed",
            "slot": slot,
            "category": slot % 20,
            "value": 0,
            "update_count": 0,
            "created_at": datetime.now(timezone.utc)
        }))

        if len(operations) == 1000:
            collection.bulk_write(operations, ordered=False)
            operations = []

    if operations:
        collection.bulk_write(operations, ordered=False)


def prepare_collections():
    collection.create_index([("run_id", 1), ("category", 1)])
    collection.create_index([("run_id", 1), ("slot", 1)])
    runs_collection.create_index([("started_at", -1)])
    seed_data()

    runs_collection.replace_one(
        {"_id": RUN_ID},
        {
            "_id": RUN_ID,
            "status": "running",
            "started_at": datetime.now(timezone.utc),
            "configuration": {
                "clients": CLIENTS,
                "ramp_up_seconds": RAMP_UP_SECONDS,
                "steady_seconds": STEADY_SECONDS,
                "ramp_down_seconds": RAMP_DOWN_SECONDS,
                "metric_interval_seconds": METRIC_INTERVAL_SECONDS,
                "seed_documents": SEED_DOCUMENTS,
                "workload": {"write": 60, "read": 30, "aggregate": 10}
            }
        },
        upsert=True
    )


def execute_operation(operation, worker_id, rng):
    if operation == "insert":
        document_id = f"{RUN_ID}:insert:{worker_id}:{uuid.uuid4().hex}"
        collection.insert_one({
            "_id": document_id,
            "run_id": RUN_ID,
            "kind": "insert",
            "worker": worker_id,
            "category": rng.randrange(20),
            "value": rng.randint(1, 100),
            "created_at": datetime.now(timezone.utc)
        })
        return

    slot = rng.randrange(SEED_DOCUMENTS)

    if operation == "update":
        result = collection.update_one(
            {"_id": f"{RUN_ID}:seed:{slot}"},
            {
                "$inc": {"value": 1, "update_count": 1},
                "$set": {"updated_at": datetime.now(timezone.utc)}
            }
        )
        if result.matched_count != 1:
            raise RuntimeError(f"Seed-Dokument {slot} nicht gefunden.")
        return

    if operation == "read":
        read_collection.find_one(
            {"_id": f"{RUN_ID}:seed:{slot}"},
            {"value": 1, "update_count": 1}
        )
        return

    category = rng.randrange(20)
    list(read_collection.aggregate([
        {"$match": {"run_id": RUN_ID, "category": category}},
        {
            "$group": {
                "_id": "$kind",
                "anzahl": {"$sum": 1},
                "summe": {"$sum": "$value"}
            }
        },
        {"$sort": {"anzahl": -1}},
        {"$limit": 10}
    ]))


def worker(worker_id, start_time):
    rng = random.Random(f"{RUN_ID}:{worker_id}")

    while not stop_event.is_set():
        elapsed = time.monotonic() - start_time
        if elapsed >= TOTAL_SECONDS:
            return

        if worker_id >= active_clients(elapsed):
            stop_event.wait(0.1)
            continue

        operation = next_operation()
        started = time.perf_counter()

        try:
            execute_operation(operation, worker_id, rng)
            metrics.record(operation, (time.perf_counter() - started) * 1000)
        except Exception as error:
            metrics.record(operation, 0.0, error=True)
            print(
                f"FEHLER worker={worker_id} operation={operation}: {error}",
                flush=True
            )


class ClusterMonitor:
    def __init__(self):
        self.clients = {}
        self.previous_opcounters = {}
        self.previous_repl_opcounters = {}

        for host in NODE_HOSTS:
            uri = f"mongodb://{host}/ecommerce?directConnection=true&readPreference=secondaryPreferred"
            self.clients[host] = MongoClient(uri, serverSelectionTimeoutMS=5000)

    def snapshot(self):
        nodes = []

        for host, client in self.clients.items():
            try:
                admin = client.admin
                status = admin.command("serverStatus")
                repl = admin.command("replSetGetStatus")
                member = next(
                    item for item in repl["members"]
                    if item["name"].startswith(host.split(":")[0])
                )
                primary = next(
                    (item for item in repl["members"] if item["stateStr"] == "PRIMARY"),
                    None
                )
                lag_seconds = 0.0
                if primary and member["stateStr"] != "PRIMARY":
                    lag_seconds = max(
                        0.0,
                        (primary["optimeDate"] - member["optimeDate"]).total_seconds()
                    )

                opcounters = status.get("opcounters", {})
                previous = self.previous_opcounters.get(host, {})
                delta = {
                    key: opcounters.get(key, 0) - previous.get(key, opcounters.get(key, 0))
                    for key in ("insert", "query", "update", "delete", "getmore", "command")
                }
                self.previous_opcounters[host] = opcounters
                repl_opcounters = status.get("opcountersRepl", {})
                previous_repl = self.previous_repl_opcounters.get(host, {})
                repl_delta = {
                    key: repl_opcounters.get(key, 0) - previous_repl.get(
                        key, repl_opcounters.get(key, 0)
                    )
                    for key in ("insert", "query", "update", "delete", "getmore", "command")
                }
                self.previous_repl_opcounters[host] = repl_opcounters

                nodes.append({
                    "host": host,
                    "state": member["stateStr"],
                    "replication_lag_seconds": lag_seconds,
                    "connections_current": status.get("connections", {}).get("current", 0),
                    "memory_resident_mb": status.get("mem", {}).get("resident", 0),
                    "opcounters_delta": delta,
                    "replicated_opcounters_delta": repl_delta
                })
            except Exception as error:
                nodes.append({"host": host, "error": str(error)})

        return nodes


def cpu_to_millicores(value):
    units = {"n": 0.000001, "u": 0.001, "m": 1.0}
    for suffix, factor in units.items():
        if value.endswith(suffix):
            return round(float(value[:-1]) * factor, 3)
    return round(float(value) * 1000, 3)


def memory_to_mib(value):
    units = {
        "Ki": 1 / 1024,
        "Mi": 1,
        "Gi": 1024,
        "K": 1000 / 1024 / 1024,
        "M": 1000 * 1000 / 1024 / 1024,
        "G": 1000 * 1000 * 1000 / 1024 / 1024,
    }
    for suffix, factor in units.items():
        if value.endswith(suffix):
            return round(float(value[:-len(suffix)]) * factor, 2)
    return round(float(value) / 1024 / 1024, 2)


class KubernetesMonitor:
    def __init__(self):
        self.enabled = bool(KUBERNETES_SERVICE_HOST)
        if not self.enabled:
            return

        with open(f"{SERVICE_ACCOUNT_PATH}/namespace", encoding="utf-8") as namespace_file:
            self.namespace = namespace_file.read().strip()
        with open(f"{SERVICE_ACCOUNT_PATH}/token", encoding="utf-8") as token_file:
            self.token = token_file.read().strip()
        self.ssl_context = __import__("ssl").create_default_context(
            cafile=f"{SERVICE_ACCOUNT_PATH}/ca.crt"
        )

    def snapshot(self):
        if not self.enabled:
            return {"error": "Kubernetes Metrics API ist außerhalb eines Pods nicht verfügbar."}

        url = (
            f"https://{KUBERNETES_SERVICE_HOST}:{KUBERNETES_SERVICE_PORT}"
            f"/apis/metrics.k8s.io/v1beta1/namespaces/{self.namespace}/pods"
        )
        request = urllib.request.Request(
            url,
            headers={"Authorization": f"Bearer {self.token}", "Accept": "application/json"}
        )
        try:
            with urllib.request.urlopen(request, context=self.ssl_context, timeout=10) as response:
                payload = json.load(response)
        except (OSError, urllib.error.URLError, json.JSONDecodeError) as error:
            return {"error": str(error)}

        pods = []
        for item in payload.get("items", []):
            containers = []
            total_cpu = 0.0
            total_memory = 0.0
            for container in item.get("containers", []):
                cpu = cpu_to_millicores(container["usage"]["cpu"])
                memory = memory_to_mib(container["usage"]["memory"])
                total_cpu += cpu
                total_memory += memory
                containers.append({
                    "name": container["name"],
                    "cpu_millicores": cpu,
                    "memory_mib": memory
                })
            pods.append({
                "pod": item["metadata"]["name"],
                "cpu_millicores": round(total_cpu, 3),
                "memory_mib": round(total_memory, 2),
                "containers": containers
            })
        return {"namespace": self.namespace, "pods": pods}


def format_latencies(values):
    if not values:
        return {"avg_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0}

    return {
        "avg_ms": round(statistics.mean(values), 2),
        "p50_ms": round(percentile(values, 0.50), 2),
        "p95_ms": round(percentile(values, 0.95), 2),
        "p99_ms": round(percentile(values, 0.99), 2)
    }


def phase_for_elapsed(elapsed):
    if elapsed < RAMP_UP_SECONDS:
        return "ramp_up"
    if elapsed <= RAMP_UP_SECONDS + STEADY_SECONDS:
        return "steady"
    return "ramp_down"


def print_human_metric(report):
    error_count = sum(report["errors"].values())
    print("", flush=True)
    print(
        f"=== Minute {report['minute']} | Phase: {report['phase']} | "
        f"Clients: {report['active_clients']} ===",
        flush=True
    )
    print(
        f"Durchsatz: {report['throughput_ops_per_second']:.2f} Ops/s | "
        f"Fehler: {error_count}",
        flush=True
    )
    print("", flush=True)
    print("Operation       Anzahl    Mittel      p95      p99", flush=True)
    print("--------------------------------------------------", flush=True)
    for operation in ("insert", "update", "read", "aggregate"):
        latency = report["latency"].get(operation, {})
        print(
            f"{operation:<12} {report['operations'].get(operation, 0):>8} "
            f"{latency.get('avg_ms', 0):>8.2f} ms "
            f"{latency.get('p95_ms', 0):>8.2f} ms "
            f"{latency.get('p99_ms', 0):>8.2f} ms",
            flush=True
        )

    pod_metrics = {
        pod["pod"]: pod
        for pod in report.get("kubernetes", {}).get("pods", [])
    }
    print("", flush=True)
    print("Knoten       Rolle          CPU       RAM  Verb.  Lag", flush=True)
    print("------------------------------------------------------", flush=True)
    for node in report["cluster"]:
        if "error" in node:
            print(f"{node['host']:<12} FEHLER: {node['error']}", flush=True)
            continue
        pod_name = node["host"].split(".")[0]
        pod = pod_metrics.get(pod_name, {})
        print(
            f"{pod_name:<12} {node['state']:<10} "
            f"{pod.get('cpu_millicores', 0):>6.0f} m "
            f"{pod.get('memory_mib', 0):>7.0f} MiB "
            f"{node['connections_current']:>5} "
            f"{node['replication_lag_seconds']:>4.1f} s",
            flush=True
        )
    load_generator = next(
        (
            pod for pod in pod_metrics.values()
            if pod["pod"].startswith("mongodb-load-test")
        ),
        None
    )
    if load_generator:
        print(
            f"Lastgenerator: CPU {load_generator['cpu_millicores']:.0f} m | "
            f"RAM {load_generator['memory_mib']:.0f} MiB",
            flush=True
        )
    print("", flush=True)


def print_human_summary(summary):
    totals = summary["totals"]
    total_operations = sum(totals.values())
    print("=== Lasttest abgeschlossen ===", flush=True)
    print(
        f"Dauer: {summary['duration_seconds']:.2f} s | "
        f"Operationen: {total_operations} | "
        f"Fehler: {sum(summary['errors'].values())}",
        flush=True
    )
    print(
        f"Insert: {totals.get('insert', 0)} | "
        f"Update: {totals.get('update', 0)} | "
        f"Read: {totals.get('read', 0)} | "
        f"Aggregation: {totals.get('aggregate', 0)}",
        flush=True
    )


def emit_metrics(start_time, monitor, kubernetes_monitor):
    report_count = math.ceil(TOTAL_SECONDS / METRIC_INTERVAL_SECONDS)

    for minute in range(1, report_count + 1):
        next_emit = min(
            start_time + minute * METRIC_INTERVAL_SECONDS,
            start_time + TOTAL_SECONDS
        )
        remaining = next_emit - time.monotonic()
        while remaining > 0:
            if stop_event.wait(min(remaining, 1.0)):
                return
            remaining = next_emit - time.monotonic()

        elapsed = min(time.monotonic() - start_time, TOTAL_SECONDS)
        snapshot = metrics.snapshot()
        counts = snapshot["counts"]
        total_operations = sum(counts.values())
        interval_seconds = min(
            METRIC_INTERVAL_SECONDS,
            TOTAL_SECONDS - (minute - 1) * METRIC_INTERVAL_SECONDS
        )
        report = {
            "type": "minute_metric",
            "run_id": RUN_ID,
            "minute": minute,
            "phase": phase_for_elapsed(max(0, elapsed - interval_seconds / 2)),
            "active_clients": active_clients(elapsed),
            "operations": counts,
            "errors": snapshot["errors"],
            "throughput_ops_per_second": round(total_operations / interval_seconds, 2),
            "latency": {
                operation: format_latencies(values)
                for operation, values in snapshot["latencies"].items()
            },
            "cluster": monitor.snapshot(),
            "kubernetes": kubernetes_monitor.snapshot()
        }
        if OUTPUT_FORMAT in ("human", "both"):
            print_human_metric(report)
        if OUTPUT_FORMAT in ("json", "both"):
            print("LASTTEST_METRIK " + json.dumps(report, default=str), flush=True)
        runs_collection.update_one(
            {"_id": RUN_ID},
            {"$push": {"minute_metrics": report}}
        )


def finish_run(started_at, completed):
    totals, errors = metrics.totals()
    summary = {
        "status": "completed" if completed else "interrupted",
        "completed_at": datetime.now(timezone.utc),
        "duration_seconds": round(time.monotonic() - started_at, 2),
        "totals": totals,
        "errors": errors,
        "expected_consistency": {
            "insert_documents": totals.get("insert", 0),
            "update_increments": totals.get("update", 0)
        }
    }
    runs_collection.update_one({"_id": RUN_ID}, {"$set": summary})
    if OUTPUT_FORMAT in ("human", "both"):
        print_human_summary(summary)
    if OUTPUT_FORMAT in ("json", "both"):
        print("LASTTEST_SUMMARY " + json.dumps({"run_id": RUN_ID, **summary}, default=str), flush=True)


def handle_signal(signum, frame):
    print(f"Signal {signum} empfangen, Lasttest wird beendet.", flush=True)
    stop_event.set()


def main():
    if CLIENTS < 1 or TOTAL_SECONDS < 1 or SEED_DOCUMENTS < 1:
        raise ValueError("CLIENTS, Gesamtdauer und SEED_DOCUMENTS müssen größer als 0 sein.")

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    print(
        f"Starte MongoDB-Lasttest run_id={RUN_ID}, clients={CLIENTS}, "
        f"Dauer={TOTAL_SECONDS}s (ramp-up={RAMP_UP_SECONDS}s, "
        f"steady={STEADY_SECONDS}s, ramp-down={RAMP_DOWN_SECONDS}s)",
        flush=True
    )
    print("Workload: 60% Schreiben, 30% Lesen, 10% Aggregation", flush=True)

    prepare_collections()
    write_client.admin.command("ping")
    start_time = time.monotonic()
    monitor = ClusterMonitor()
    kubernetes_monitor = KubernetesMonitor()
    monitor.snapshot()

    workers = [
        threading.Thread(target=worker, args=(worker_id, start_time), daemon=True)
        for worker_id in range(CLIENTS)
    ]
    reporter = threading.Thread(
        target=emit_metrics,
        args=(start_time, monitor, kubernetes_monitor),
        daemon=True
    )

    for thread in workers:
        thread.start()
    reporter.start()

    while not stop_event.is_set() and time.monotonic() - start_time < TOTAL_SECONDS:
        time.sleep(0.5)

    completed = not stop_event.is_set()
    for thread in workers:
        thread.join(timeout=10)
    if completed:
        reporter.join(timeout=METRIC_INTERVAL_SECONDS + 10)
    stop_event.set()
    reporter.join(timeout=10)
    finish_run(start_time, completed)


if __name__ == "__main__":
    main()
