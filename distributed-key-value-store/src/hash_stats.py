import argparse
import csv
import hashlib
import json


def parse_args():
    parser = argparse.ArgumentParser(description="Compute hash bucket distribution.")
    parser.add_argument("--data-file", required=True, help="CSV data file path")
    parser.add_argument("--key-field", required=True, help="CSV column used as key")
    parser.add_argument("--bucket-count", type=int, default=4, help="Number of buckets")
    parser.add_argument("--max-rows", type=int, default=None, help="Optional max rows")
    parser.add_argument("--output", default=None, help="Optional JSON output path")
    return parser.parse_args()


def bucket_for_key(key, bucket_count):
    digest = hashlib.md5(str(key).encode("utf-8")).hexdigest()
    return int(digest, 16) % bucket_count


def main():
    args = parse_args()
    counts = [0] * args.bucket_count
    total = 0
    with open(args.data_file, "r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            if args.key_field not in row:
                raise ValueError("key field not found: {0}".format(args.key_field))
            bucket = bucket_for_key(row[args.key_field], args.bucket_count)
            counts[bucket] += 1
            total += 1
            if args.max_rows is not None and total >= args.max_rows:
                break
    stats = {
        "bucket_count": args.bucket_count,
        "total": total,
        "counts": counts,
        "percentages": [round((count / total) * 100, 2) if total else 0 for count in counts],
    }
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            json.dump(stats, handle, indent=2)
    else:
        print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
