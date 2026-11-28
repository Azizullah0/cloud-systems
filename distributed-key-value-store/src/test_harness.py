import argparse
import json
import logging
import os
import subprocess
import sys
import time
from datetime import datetime

from http_client import request_json
from storage_client import StorageClient
from workload import run_workload


def parse_args():
    parser = argparse.ArgumentParser(description="Test harness for distributed storage.")
    parser.add_argument("--bucket-count", type=int, default=4, help="Number of buckets")
    parser.add_argument("--base-port", type=int, default=5001, help="Base port for buckets")
    parser.add_argument("--directory-port", type=int, default=5000, help="Directory port")
    parser.add_argument("--host", default="127.0.0.1", help="Host for servers")
    parser.add_argument("--data-file", required=True, help="CSV data file path")
    parser.add_argument("--key-field", required=True, help="CSV column used as key")
    parser.add_argument(
        "--value-fields",
        default="",
        help="Comma-separated CSV columns to store as value (default: full row)",
    )
    parser.add_argument("--max-rows", type=int, default=None, help="Optional max rows to insert")
    parser.add_argument("--sample-size", type=int, default=500, help="Keys kept for reads/deletes")
    parser.add_argument("--random-reads", type=int, default=10, help="Random reads target")
    parser.add_argument("--min-buckets", type=int, default=3, help="Buckets to reach")
    parser.add_argument("--delete-count", type=int, default=2, help="Keys to delete")
    parser.add_argument("--range-start", default=None, help="Range query start key")
    parser.add_argument("--range-end", default=None, help="Range query end key")
    parser.add_argument("--log-file", default=None, help="Log file path")
    return parser.parse_args()


def ensure_dir(path):
    os.makedirs(path, exist_ok=True)


def build_bucket_config(root, host, bucket_count, base_port):
    data_dir = os.path.join(root, "data")
    ensure_dir(data_dir)
    buckets = []
    for bucket_id in range(bucket_count):
        db_path = os.path.abspath(os.path.join(data_dir, "bucket_{0}.db".format(bucket_id)))
        buckets.append(
            {
                "id": bucket_id,
                "host": host,
                "port": base_port + bucket_id,
                "db_path": db_path,
            }
        )
    config_dir = os.path.join(root, "config")
    ensure_dir(config_dir)
    config_path = os.path.join(config_dir, "buckets.json")
    with open(config_path, "w", encoding="utf-8") as handle:
        json.dump({"buckets": buckets}, handle, indent=2)
    return config_path, buckets


def setup_logger(root, log_path):
    logs_dir = os.path.join(root, "logs")
    ensure_dir(logs_dir)
    if not log_path:
        stamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        log_path = os.path.join(logs_dir, "run_{0}.log".format(stamp))
    logger = logging.getLogger("test_harness")
    logger.setLevel(logging.INFO)
    handler = logging.FileHandler(log_path, encoding="utf-8")
    formatter = logging.Formatter("%(asctime)s | %(message)s", "%Y-%m-%dT%H:%M:%SZ")
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    return logger, log_path


def wait_for_ready(url, endpoint, timeout=20):
    start = time.time()
    while time.time() - start < timeout:
        status, _ = request_json("GET", url + endpoint)
        if status == 200:
            return True
        time.sleep(0.5)
    return False


def start_bucket_servers(root, buckets, logger):
    processes = []
    for bucket in buckets:
        command = [
            sys.executable,
            os.path.join(root, "src", "bucket_server.py"),
            "--bucket-id",
            str(bucket["id"]),
            "--host",
            bucket["host"],
            "--port",
            str(bucket["port"]),
            "--db-path",
            bucket["db_path"],
        ]
        proc = subprocess.Popen(command, cwd=root)
        processes.append(proc)
        logger.info(
            "PROCESS_START bucket_id={0} pid={1} port={2} db_path={3}".format(
                bucket["id"], proc.pid, bucket["port"], bucket["db_path"]
            )
        )
    for bucket in buckets:
        url = "http://{0}:{1}".format(bucket["host"], bucket["port"])
        if not wait_for_ready(url, "/stats"):
            logger.info("PROCESS_NOT_READY bucket_id={0}".format(bucket["id"]))
        logger.info(
            "STORAGE_FILE bucket_id={0} db_path={1}".format(
                bucket["id"], bucket["db_path"]
            )
        )
    return processes


def start_directory_server(root, host, port, config_path, logger):
    command = [
        sys.executable,
        os.path.join(root, "src", "directory_server.py"),
        "--host",
        host,
        "--port",
        str(port),
        "--buckets-config",
        config_path,
    ]
    proc = subprocess.Popen(command, cwd=root)
    logger.info("PROCESS_START directory pid={0} port={1}".format(proc.pid, port))
    url = "http://{0}:{1}".format(host, port)
    if not wait_for_ready(url, "/status"):
        logger.info("PROCESS_NOT_READY directory")
    return proc


def shutdown_servers(buckets, directory_url, bucket_procs, directory_proc, logger):
    request_json("POST", directory_url + "/shutdown")
    for bucket in buckets:
        request_json("POST", "http://{0}:{1}/shutdown".format(bucket["host"], bucket["port"]))
    for proc in bucket_procs:
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.terminate()
    try:
        directory_proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        directory_proc.terminate()
    logger.info("PROCESS_STOP completed")


def log_bucket_stats(buckets, logger):
    for bucket in buckets:
        url = "http://{0}:{1}/stats".format(bucket["host"], bucket["port"])
        status, payload = request_json("GET", url)
        if status == 200:
            logger.info(
                "BUCKET_STATUS bucket_id={0} db_path={1} count={2} size_bytes={3}".format(
                    payload.get("bucket_id"),
                    payload.get("db_path"),
                    payload.get("count"),
                    payload.get("size_bytes"),
                )
            )
        else:
            logger.info("BUCKET_STATUS_ERROR bucket_id={0}".format(bucket["id"]))


def main():
    args = parse_args()
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    logger, log_path = setup_logger(root, args.log_file)
    config_path, buckets = build_bucket_config(root, args.host, args.bucket_count, args.base_port)

    bucket_procs = start_bucket_servers(root, buckets, logger)
    directory_proc = start_directory_server(root, args.host, args.directory_port, config_path, logger)
    directory_url = "http://{0}:{1}".format(args.host, args.directory_port)

    client = StorageClient(directory_url)
    value_fields = [field for field in args.value_fields.split(",") if field] or None

    def on_insert_complete(inserted, min_key, max_key):
        logger.info("INSERT_COMPLETE rows={0}".format(inserted))
        log_bucket_stats(buckets, logger)

    results = run_workload(
        client,
        args.data_file,
        args.key_field,
        value_fields=value_fields,
        max_rows=args.max_rows,
        sample_size=args.sample_size,
        random_reads=args.random_reads,
        min_buckets=args.min_buckets,
        delete_count=args.delete_count,
        range_start=args.range_start,
        range_end=args.range_end,
        logger=logger.info,
        on_insert_complete=on_insert_complete,
    )

    for item in results["reads"]:
        bucket = item.get("bucket", {})
        logger.info(
            "DATA_ACCESS bucket_id={0} db_path={1} key={2} value={3}".format(
                bucket.get("id"),
                bucket.get("db_path"),
                item.get("key"),
                item.get("value"),
            )
        )

    for item in results["deletions"]:
        bucket = item.get("bucket", {})
        response = item.get("response", {})
        logger.info(
            "DATA_DELETE bucket_id={0} db_path={1} key={2} value={3} deleted={4}".format(
                bucket.get("id"),
                bucket.get("db_path"),
                item.get("key"),
                response.get("value"),
                response.get("deleted"),
            )
        )

    range_result = results.get("range_result") or {}
    if range_result:
        logger.info(
            "RANGE_QUERY buckets_queried={0} items={1}".format(
                range_result.get("buckets_queried"), len(range_result.get("items", []))
            )
        )

    shutdown_servers(buckets, directory_url, bucket_procs, directory_proc, logger)
    print("Log written to {0}".format(log_path))


if __name__ == "__main__":
    main()
