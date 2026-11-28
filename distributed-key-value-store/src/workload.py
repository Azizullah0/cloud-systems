import json
import random

from data_loader import iter_csv_rows


def _log(logger, message):
    if logger:
        logger(message)


def run_workload(
    client,
    data_file,
    key_field,
    value_fields=None,
    max_rows=None,
    sample_size=500,
    random_reads=10,
    min_buckets=3,
    delete_count=2,
    range_start=None,
    range_end=None,
    logger=None,
    on_insert_complete=None,
):
    inserted = 0
    sample_keys = []
    min_key = None
    max_key = None

    for key, value in iter_csv_rows(data_file, key_field, value_fields, max_rows):
        client.insert(key, value)
        inserted += 1
        if min_key is None or key < min_key:
            min_key = key
        if max_key is None or key > max_key:
            max_key = key
        if len(sample_keys) < sample_size:
            sample_keys.append(key)
        else:
            j = random.randint(0, inserted - 1)
            if j < sample_size:
                sample_keys[j] = key

    _log(logger, "Inserted {0} rows".format(inserted))
    if on_insert_complete:
        on_insert_complete(inserted, min_key, max_key)

    read_results = []
    buckets_seen = set()
    attempts = 0
    target_reads = max(1, random_reads)
    while (
        (len(read_results) < target_reads or len(buckets_seen) < min_buckets)
        and attempts < target_reads * 10
        and sample_keys
    ):
        key = random.choice(sample_keys)
        response = client.search(key)
        attempts += 1
        if not response:
            continue
        bucket = response.get("bucket", {})
        buckets_seen.add(bucket.get("id"))
        read_results.append(
            {
                "key": key,
                "bucket": bucket,
                "value": response.get("response", {}).get("value"),
            }
        )

    _log(
        logger,
        "Random reads {0}, buckets reached {1}".format(len(read_results), len(buckets_seen)),
    )

    delete_results = []
    delete_keys = sample_keys[:delete_count]
    for key in delete_keys:
        response = client.delete(key)
        delete_results.append(
            {"key": key, "bucket": response.get("bucket"), "response": response.get("response")}
        )
    _log(logger, "Deleted {0} keys".format(len(delete_results)))

    if range_start is None:
        range_start = min_key
    if range_end is None:
        range_end = max_key

    range_result = None
    if range_start is not None and range_end is not None:
        range_result = client.range(range_start, range_end)
        _log(
            logger,
            "Range query returned {0} items".format(len(range_result.get("items", []))),
        )

    return {
        "inserted": inserted,
        "sample_keys": sample_keys,
        "min_key": min_key,
        "max_key": max_key,
        "reads": read_results,
        "deletions": delete_results,
        "range_result": range_result,
    }
