import argparse
import json
import os
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from server_utils import read_json_body, send_json, split_path_and_query, suppress_log_message


class BucketStore:
    def __init__(self, db_path):
        self.db_path = db_path
        self._init_db()

    def _connect(self):
        return sqlite3.connect(self.db_path, timeout=30)

    def _init_db(self):
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)
        with self._connect() as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT)"
            )

    def insert(self, key, value):
        with self._connect() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO kv (key, value) VALUES (?, ?)",
                (key, value),
            )

    def delete(self, key):
        with self._connect() as conn:
            cur = conn.execute("SELECT value FROM kv WHERE key = ?", (key,))
            row = cur.fetchone()
            if not row:
                return False, None
            value = row[0]
            conn.execute("DELETE FROM kv WHERE key = ?", (key,))
            return True, value

    def get(self, key):
        with self._connect() as conn:
            cur = conn.execute("SELECT value FROM kv WHERE key = ?", (key,))
            row = cur.fetchone()
            return row[0] if row else None

    def range_query(self, start_key, end_key):
        with self._connect() as conn:
            cur = conn.execute(
                "SELECT key, value FROM kv WHERE key BETWEEN ? AND ? ORDER BY key",
                (start_key, end_key),
            )
            return [{"key": key, "value": value} for key, value in cur.fetchall()]

    def count(self):
        with self._connect() as conn:
            cur = conn.execute("SELECT COUNT(*) FROM kv")
            return cur.fetchone()[0]


class BucketHandler(BaseHTTPRequestHandler):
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
        if path == "/stats":
            self._handle_stats()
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
        self.server.store.insert(str(key), json.dumps(value) if not isinstance(value, str) else value)
        send_json(self, 200, {"ok": True, "bucket_id": self.server.bucket_id})

    def _handle_delete(self):
        data = read_json_body(self)
        if data is None:
            send_json(self, 400, {"error": "invalid JSON"})
            return
        key = data.get("key")
        if key is None:
            send_json(self, 400, {"error": "key required"})
            return
        deleted, value = self.server.store.delete(str(key))
        send_json(
            self,
            200,
            {
                "ok": True,
                "deleted": deleted,
                "value": value,
                "bucket_id": self.server.bucket_id,
            },
        )

    def _handle_search(self, query):
        key = query.get("key")
        if key is None:
            send_json(self, 400, {"error": "key required"})
            return
        value = self.server.store.get(str(key))
        if value is None:
            send_json(self, 404, {"error": "not found", "bucket_id": self.server.bucket_id})
            return
        send_json(self, 200, {"ok": True, "key": key, "value": value, "bucket_id": self.server.bucket_id})

    def _handle_range(self, query):
        start_key = query.get("start")
        end_key = query.get("end")
        if start_key is None or end_key is None:
            send_json(self, 400, {"error": "start and end required"})
            return
        items = self.server.store.range_query(str(start_key), str(end_key))
        send_json(
            self,
            200,
            {"ok": True, "items": items, "bucket_id": self.server.bucket_id},
        )

    def _handle_stats(self):
        db_path = self.server.db_path
        try:
            size_bytes = os.path.getsize(db_path)
        except OSError:
            size_bytes = 0
        send_json(
            self,
            200,
            {
                "ok": True,
                "bucket_id": self.server.bucket_id,
                "db_path": db_path,
                "count": self.server.store.count(),
                "size_bytes": size_bytes,
            },
        )

    def _handle_shutdown(self):
        send_json(self, 200, {"ok": True})
        threading.Thread(target=self.server.shutdown, daemon=True).start()


def parse_args():
    parser = argparse.ArgumentParser(description="Bucket server for hash-based storage.")
    parser.add_argument("--bucket-id", type=int, required=True, help="Bucket identifier")
    parser.add_argument("--host", default="127.0.0.1", help="Host to bind")
    parser.add_argument("--port", type=int, required=True, help="Port to bind")
    parser.add_argument("--db-path", required=True, help="SQLite DB path for this bucket")
    return parser.parse_args()


def main():
    args = parse_args()
    server = ThreadingHTTPServer((args.host, args.port), BucketHandler)
    server.bucket_id = args.bucket_id
    server.db_path = args.db_path
    server.store = BucketStore(args.db_path)
    server.serve_forever()


if __name__ == "__main__":
    main()
