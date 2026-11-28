import argparse
import hashlib
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from http_client import request_json
from server_utils import read_json_body, send_json, split_path_and_query, suppress_log_message


class BucketDirectory:
    def __init__(self, buckets):
        self.buckets = buckets
        self.bucket_count = len(buckets)

    def bucket_for_key(self, key):
        digest = hashlib.md5(str(key).encode("utf-8")).hexdigest()
        index = int(digest, 16) % self.bucket_count
        return self.buckets[index]


class DirectoryHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        suppress_log_message(self, fmt, *args)

    def do_POST(self):
        path, _ = split_path_and_query(self.path)
        if path == "/insert":
            self._handle_insert()
            return
        if path == "/delete":
            self._handle_delete()
            return
        if path == "/shutdown":
            self._handle_shutdown()
            return
        send_json(self, 404, {"error": "unknown endpoint"})

    def do_GET(self):
        path, query = split_path_and_query(self.path)
        if path == "/search":
            self._handle_search(query)
            return
        if path == "/range":
            self._handle_range(query)
            return
        if path == "/status":
            send_json(self, 200, {"ok": True, "buckets": self.server.directory.buckets})
            return
        send_json(self, 404, {"error": "unknown endpoint"})

    def _handle_insert(self):
        data = read_json_body(self)
        if data is None:
            send_json(self, 400, {"error": "invalid JSON"})
            return
        key = data.get("key")
        value = data.get("value")
        if key is None or value is None:
            send_json(self, 400, {"error": "key and value required"})
            return
        bucket = self.server.directory.bucket_for_key(key)
        status, resp = request_json("POST", bucket["url"] + "/insert", {"key": key, "value": value})
        payload = {"bucket": bucket, "response": resp}
        send_json(self, status, payload)

    def _handle_delete(self):
        data = read_json_body(self)
        if data is None:
            send_json(self, 400, {"error": "invalid JSON"})
            return
        key = data.get("key")
        if key is None:
            send_json(self, 400, {"error": "key required"})
            return
        bucket = self.server.directory.bucket_for_key(key)
        status, resp = request_json("POST", bucket["url"] + "/delete", {"key": key})
        payload = {"bucket": bucket, "response": resp}
        send_json(self, status, payload)

    def _handle_search(self, query):
        key = query.get("key")
        if key is None:
            send_json(self, 400, {"error": "key required"})
            return
        bucket = self.server.directory.bucket_for_key(key)
        status, resp = request_json("GET", bucket["url"] + "/search?key=" + str(key))
        payload = {"bucket": bucket, "response": resp}
        send_json(self, status, payload)

    def _handle_range(self, query):
        start_key = query.get("start")
        end_key = query.get("end")
        if start_key is None or end_key is None:
            send_json(self, 400, {"error": "start and end required"})
            return
        all_items = []
        for bucket in self.server.directory.buckets:
            status, resp = request_json(
                "GET",
                bucket["url"] + "/range?start=" + str(start_key) + "&end=" + str(end_key),
            )
            if status != 200:
                send_json(self, status, {"error": resp.get("error", "bucket error"), "bucket": bucket})
                return
            all_items.extend(resp.get("items", []))
        all_items.sort(key=lambda item: item["key"])
        send_json(
            self,
            200,
            {
                "ok": True,
                "items": all_items,
                "buckets_queried": len(self.server.directory.buckets),
            },
        )

    def _handle_shutdown(self):
        send_json(self, 200, {"ok": True})
        threading.Thread(target=self.server.shutdown, daemon=True).start()


def parse_args():
    parser = argparse.ArgumentParser(description="Directory server for hash-based storage.")
    parser.add_argument("--host", default="127.0.0.1", help="Host to bind")
    parser.add_argument("--port", type=int, required=True, help="Port to bind")
    parser.add_argument("--buckets-config", required=True, help="Path to buckets JSON config")
    return parser.parse_args()


def load_buckets(config_path):
    with open(config_path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    buckets = data["buckets"]
    for bucket in buckets:
        bucket["url"] = "http://{host}:{port}".format(**bucket)
    return buckets


def main():
    args = parse_args()
    buckets = load_buckets(args.buckets_config)
    server = ThreadingHTTPServer((args.host, args.port), DirectoryHandler)
    server.directory = BucketDirectory(buckets)
    server.serve_forever()


if __name__ == "__main__":
    main()
