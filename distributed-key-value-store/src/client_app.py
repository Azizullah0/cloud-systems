import argparse
import json

from storage_client import StorageClient
from workload import run_workload


def parse_args():
    parser = argparse.ArgumentParser(description="Client application for Lozon DB.")
    parser.add_argument("--directory-url", required=True, help="Directory server URL")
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
    parser.add_argument("--output", default=None, help="Optional JSON output file")
    return parser.parse_args()


def main():
    args = parse_args()
    value_fields = [field for field in args.value_fields.split(",") if field] or None
    client = StorageClient(args.directory_url)
    result = run_workload(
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
    )
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            json.dump(result, handle, indent=2)
    else:
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
