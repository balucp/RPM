import os
import sys
import boto3
import pandas as pd
from datetime import datetime, timedelta
import pytz
import numpy as np
from boto3.dynamodb.conditions import Key, Attr
from decimal import Decimal


SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../../all_functions')))
import lib_settings as settings

table_daily_cache = boto3.resource("dynamodb").Table(settings.table_metric_daily_cache)



def handle_missing_data(df, column):
    if df.empty:
        print("No rows to update.")
        return
    else:
        print(f"Updating  {len(df)} records.")

    for i, row in df.iterrows():
        datetime_local = row.get('datetime_local')
        utc_offset = row.get('utc_offset')
        datetime_updated = row.get('dateTimeUpdated')
        user_id= row.get('userId')

        if column == 'datetime_local':

            try:
                table_daily_cache.update_item(
                    Key={
                        "userId": str(user_id),
                        "dateTimeUpdated": str(datetime_updated)
                    },
                    UpdateExpression="SET datetime_local = :datetime_local",
                    ExpressionAttributeValues={
                        ":datetime_local": str(datetime_local) + ' 00:00:00'
                    },
                )

                print(f"Updated datetime_local of of record WHERE dateTimeUpdated = ", datetime_updated , "AND userId = ", user_id)
            except Exception as e:
                print(e)
                print(f"ERROR in updating  datetime_local of of record WHERE dateTimeUpdated = ", datetime_updated , "AND userId = ", user_id)

        if column == 'utc_offset':

            try:
                table_daily_cache.update_item(
                    Key={
                        "userId": str(user_id),
                        "dateTimeUpdated": str(datetime_updated)
                    },
                    UpdateExpression="SET utc_offset = :utc_offset",
                    ExpressionAttributeValues={
                        ":utc_offset": str(utc_offset)
                    },
                )
                print(f"Updated utc_offset of of record WHERE dateTimeUpdated = ", datetime_updated , "AND userId = ", user_id)
            except Exception as e:
                print(e)
                print(f"ERROR in updating  utc_offset of of record WHERE dateTimeUpdated = ", datetime_updated , "AND userId = ", user_id)

if __name__ == "__main__":

    df_datetime_local_recovered = pd.read_csv(os.path.join(SCRIPT_DIR, f"datetime_local_recovered.csv"))
    handle_missing_data(df_datetime_local_recovered, 'datetime_local')

    df_utc_offset_recovered = pd.read_csv(os.path.join(SCRIPT_DIR, f"utc_offset_recovered.csv"))
    handle_missing_data(df_utc_offset_recovered, 'utc_offset')

