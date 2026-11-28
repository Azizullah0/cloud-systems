import csv
import json


def iter_csv_rows(path, key_field, value_fields=None, max_rows=None):
    with open(path, "r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        count = 0
        for row in reader:
            if key_field not in row:
                raise ValueError("key field not found: {0}".format(key_field))
            key = row[key_field]
            if value_fields:
                value = {field: row.get(field) for field in value_fields}
            else:
                value = dict(row)
                value.pop(key_field, None)
            yield key, json.dumps(value)
            count += 1
            if max_rows is not None and count >= max_rows:
                break
