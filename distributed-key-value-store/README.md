# Distributed key-value store

Hash-partitioned storage service. A directory process routes each key to one bucket process. Each bucket is its own process and its own SQLite file. Clients use a dictionary-style API over HTTP.

On the full dataset (1,547,896 Instagram usage records, key `user_id`, 4 buckets) the hash split was 25.02%, 24.97%, 24.99%, and 25.01%.

The CSV is not in git (about 420 MB). Put it at `data/instagram_usage_lifestyle.csv` before a full run. A short demo recording is in `demo.mp4`. The write-up is `report.pdf`.

## Overview
- Hash-based directory server routes keys to bucket servers using MD5(key) % M.
- Each bucket runs in its own process and stores data in its own SQLite file.
- Clients use a dictionary-style API via the directory server (HTTP/REST).

Layout
- src/bucket_server.py: bucket process with SQLite storage
- src/directory_server.py: directory process with hash routing
- src/storage_client.py: dictionary API client
- src/client_app.py: client workload runner (servers already running)
- src/test_harness.py: starts servers, runs workload, writes log report
- src/data_loader.py: CSV streaming loader
- src/workload.py: reusable workload logic

Requirements
- Python 3.9+ (stdlib only, no external dependencies)

Dataset
- `data/instagram_usage_lifestyle.csv` (key: `user_id`)
- Download the Kaggle Instagram usage / lifestyle CSV (200 MB or larger) and place it at that path. It is gitignored.

Quick Start (test harness)
1) Run the full test (starts servers, inserts data, reads, deletes, range query, logs):
   python src/test_harness.py --data-file data\instagram_usage_lifestyle.csv --key-field user_id

2) Demo run with a subset (faster):
   python src/test_harness.py --data-file data\instagram_usage_lifestyle.csv --key-field user_id --max-rows 10000

3) Optional flags:
   --bucket-count 4
   --max-rows 100000
   --sample-size 500
   --random-reads 20
   --min-buckets 3

4) Log output:
   logs/run_YYYYMMDD_HHMMSS.log

Manual Run (servers already running)
1) Start buckets (repeat per bucket):
   python src/bucket_server.py --bucket-id 0 --port 5001 --db-path data\bucket_0.db

2) Start directory:
   python src/directory_server.py --port 5000 --buckets-config config\buckets.example.json

3) Run client workload:
   python src/client_app.py --directory-url http://127.0.0.1:5000 --data-file data\instagram_usage_lifestyle.csv --key-field user_id

API Endpoints
Directory server:
- POST /insert {key, value}
- POST /delete {key}
- GET /search?key=...
- GET /range?start=...&end=...
- GET /status

Bucket server:
- POST /insert {key, value}
- POST /delete {key}
- GET /search?key=...
- GET /range?start=...&end=...
- GET /stats

Notes
- Range queries are lexicographic (string) ranges because keys are stored as TEXT.
- For very large datasets, use --max-rows to test quickly before full runs.
- Use src/hash_stats.py to compute bucket distribution for documentation.
- Stored values default to the full record excluding the key (user_id).
