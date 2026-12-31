
import time
import logging
from pathlib import Path
from http.server import HTTPServer, BaseHTTPRequestHandler
from threading import Thread, Lock

# ==========================================
# CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

HOST = "127.0.0.1"
PORT = 9200
REFRESH_INTERVAL = 60

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logger = logging.getLogger("FreshnessExporter")

# SLA values are in seconds.
# Initial operational targets; adjust to your DAG schedule.

DATASETS = {
    "silver_orders": {
        "path": PROJECT_ROOT / "storage/lake/silver/orders",
        "sla": 3600
    },
    "silver_order_items": {
        "path": PROJECT_ROOT / "storage/lake/silver/order_items",
        "sla": 3600
    },
    "python_gold_customer_sales": {
        "path": PROJECT_ROOT / "storage/lake/gold/customer_sales.parquet",
        "sla": 7200
    },
    "python_gold_product_sales": {
        "path": PROJECT_ROOT / "storage/lake/gold/product_sales.parquet",
        "sla": 7200
    },
    "spark_gold_customer_sales": {
        "path": PROJECT_ROOT / "storage/lake/gold_spark/customer_sales",
        "sla": 7200
    },
    "spark_gold_product_sales": {
        "path": PROJECT_ROOT / "storage/lake/gold_spark/product_sales",
        "sla": 7200
    },
    "spark_gold_order_analytics": {
        "path": PROJECT_ROOT / "storage/lake/gold_spark/order_analytics",
        "sla": 7200
    }
}

metrics_lock = Lock()
metrics_cache = ""


# ==========================================
# PROMETHEUS METRIC FORMAT
# ==========================================

def metric(name, help_text, metric_type, samples):

    output = [
        f"# HELP {name} {help_text}",
        f"# TYPE {name} {metric_type}"
    ]

    output.extend(samples)

    return "\n".join(output)


# ==========================================
# DATASET SCANNER
# ==========================================

def get_parquet_files(path):

    if not path.exists():
        return []

    if path.is_file():
        return [path] if path.suffix == ".parquet" else []

    return list(path.rglob("*.parquet"))


def inspect_dataset(dataset_name, config):

    path = config["path"]
    sla = config["sla"]

    files = get_parquet_files(path)

    if not files:

        logger.warning(
            "Dataset missing or empty: %s", dataset_name
        )

        return {
            "timestamp": 0,
            "age": -1,
            "status": 0,
            "files": 0,
            "sla": sla
        }

    latest_timestamp = max(
        file.stat().st_mtime
        for file in files
    )

    current_time = time.time()

    age = max(0, current_time - latest_timestamp)

    status = 1 if age <= sla else 0

    logger.info(
        "%s | files=%s | age=%.0fs | SLA=%ss | status=%s",
        dataset_name,
        len(files),
        age,
        sla,
        status
    )

    return {
        "timestamp": latest_timestamp,
        "age": age,
        "status": status,
        "files": len(files),
        "sla": sla
    }


# ==========================================
# METRICS COLLECTION
# ==========================================

def collect_metrics():

    global metrics_cache

    results = {}

    for name, config in DATASETS.items():

        try:
            results[name] = inspect_dataset(name, config)

        except Exception:

            logger.exception(
                "Failed to inspect dataset: %s", name
            )

            results[name] = {
                "timestamp": 0,
                "age": -1,
                "status": 0,
                "files": 0,
                "sla": config["sla"]
            }

        field_mapping = {
        "last_modified_timestamp": "timestamp",
        "freshness_seconds": "age",
        "freshness_status": "status",
        "file_count": "files",
        "freshness_sla_seconds": "sla"
    }

    def samples(field):
        source_field = field_mapping[field]

        return [
            f'ecommerce_dataset_{field}{{dataset="{name}"}} {values[source_field]}'
            for name, values in results.items()
        ]

    output = []

    definitions = [
        (
            "last_modified_timestamp",
            "Latest Parquet file modification time in Unix seconds",
            "gauge"
        ),
        (
            "freshness_seconds",
            "Age of the latest Parquet file in seconds. -1 means missing",
            "gauge"
        ),
        (
            "freshness_status",
            "1 means fresh, 0 means stale or missing",
            "gauge"
        ),
        (
            "file_count",
            "Number of Parquet files in the dataset",
            "gauge"
        ),
        (
            "freshness_sla_seconds",
            "Configured dataset freshness SLA in seconds",
            "gauge"
        )
    ]

    for field, description, metric_type in definitions:

        output.append(
            metric(
                f"ecommerce_dataset_{field}",
                description,
                metric_type,
                samples(field)
            )
        )

    output.append("")

    with metrics_lock:
        metrics_cache = "\n\n".join(output)


# ==========================================
# BACKGROUND REFRESH
# ==========================================

def refresh_loop():

    while True:

        try:
            collect_metrics()

        except Exception:
            logger.exception("Metrics refresh failed")

        time.sleep(REFRESH_INTERVAL)


# ==========================================
# HTTP SERVER
# ==========================================

class MetricsHandler(BaseHTTPRequestHandler):

    def do_GET(self):

        if self.path == "/health":

            body = b"Freshness exporter is healthy\n"

            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(body)

            return

        if self.path == "/metrics":

            with metrics_lock:
                body = metrics_cache.encode("utf-8")

            self.send_response(200)
            self.send_header(
                "Content-Type",
                "text/plain; version=0.0.4; charset=utf-8"
            )
            self.end_headers()
            self.wfile.write(body)

            return

        self.send_response(404)
        self.end_headers()

    def log_message(self, format, *args):
        logger.info(format, *args)


# ==========================================
# MAIN
# ==========================================

if __name__ == "__main__":

    logger.info("Starting Ecommerce Freshness Exporter")

    collect_metrics()

    Thread(
        target=refresh_loop,
        daemon=True
    ).start()

    server = HTTPServer((HOST, PORT), MetricsHandler)

    logger.info(
        "Exporter listening on http://%s:%s/metrics",
        HOST,
        PORT
    )

    server.serve_forever()
