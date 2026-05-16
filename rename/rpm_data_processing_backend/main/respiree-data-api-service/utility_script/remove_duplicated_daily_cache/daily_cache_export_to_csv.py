"""
    This script scans the full DynamoDB table defined in settings.table_metric_daily_cache
    and exports all items into a CSV file.
"""

import os
import sys
import boto3
import csv


SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../..')))
from all_functions import lib_settings as settings


def scan_full_table(table):
    response = table.scan()
    items = response.get("Items", [])

    while "LastEvaluatedKey" in response:
        response = table.scan(ExclusiveStartKey=response["LastEvaluatedKey"])
        items.extend(response.get("Items", []))

    return items


def write_csv(items, csv_filename):
    if not items:
        print("No items found in table.")
        return

    all_keys = set()
    for item in items:
        all_keys.update(item.keys())
    all_keys = list(all_keys)

    with open(csv_filename, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=all_keys)
        writer.writeheader()
        writer.writerows(items)

    print(f"CSV exported: {csv_filename}")


if __name__ == "__main__":

    table_name = settings.table_metric_daily_cache
    dynamodb = boto3.resource("dynamodb")
    table = dynamodb.Table(table_name)

    print(f"Scanning DynamoDB table: {table_name}")
    items = scan_full_table(table)
    print(f"Total items fetched: {len(items)}")

    output_file = os.path.join(SCRIPT_DIR, f"daily_cache_data.csv")
    write_csv(items, output_file)
