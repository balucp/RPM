import boto3
import botocore.exceptions
from boto3.dynamodb.conditions import Key, Attr
import json
import os
import pandas as pd
import sys
import logging
from pathlib import Path
from decimal import Decimal
import numpy as np
import datetime
import requests
import pytest

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions import lib_settings as settings
# from all_functions import main_query
# from all_functions import main_real_time_trigger
from all_functions.lib_settings import (
    val_replace_NaN,
    table_data,
    table_metric_daily_cache,
    BOOL_DISPLAY_HR_FROM_CHEST_IN_TREND_MINUTES,
    UI_URL_REST_API_BASE,
    table_health_input_name,
    table_metric_hourly_cache,table_spot_cache,table_metric_minutes_cache,table_processing_in_progress,table_metric_hourly_cache_staging
)

from tests.unit.utils import (
    delete_record_from_table,
    read_csv_data,
    upload_record_to_dynamodb,
    batch_write_items,
)

# from all_functions.main_update_cache import (
#     daily_start_stop_timeframe,
#     handle_update_daily_cache,
# )

# from all_functions.lib_update_hourly_cache_incremental import (
#     hourly_start_stop_timeframe,
#     handle_update_hourly_cache,
# )

from configs import secrets

# %% get token
payload = json.dumps(secrets.auth_login)

headers = {
    "Content-Type": "application/json",
}
res = requests.request(
    "POST",
    UI_URL_REST_API_BASE + "/api/auth/login",
    data=payload,
    headers=headers,
)
print('res>>>>>>>',res)

# token = res.json()["access_token"]

# %% init params
db_table_data = boto3.resource("dynamodb").Table(table_data)
db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_table_metric_cache = boto3.resource("dynamodb").Table(table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource('dynamodb').Table(table_metric_hourly_cache)
table_sensor_spot_cache = boto3.resource("dynamodb").Table(table_spot_cache)
db_table_metric_minutes_cache = boto3.resource("dynamodb").Table(table_metric_minutes_cache)
db_table_processing_in_progress = boto3.resource("dynamodb").Table(table_processing_in_progress)
db_table_metric_hourly_cache_staging = boto3.resource("dynamodb").Table(table_metric_hourly_cache_staging)

val_nan = val_replace_NaN


from boto3.dynamodb.conditions import Key




# Query records
# print('db_table_data')
# response = db_table_data.query(
#     KeyConditionExpression=Key('userId').eq('228')
# )

# for i in response['Items']:
#     print(i['userId'],i['dateTime'],i['dateTimeSensor'])


#     # Define the key of the item to delete
#     key = {
#         "userId": "-2",
#         "dateTime": i['dateTime']
#     }

#     # Delete the item
#     response1 = db_table_data.delete_item(Key=key)




# Query records
user_idlist = [
    "-1",
    # "-1",
    # "-2",
    # "-3",
    # "-4",
    # "-5",
    # "-21",
    # "-111",
    # "-101",
    # "-102",
    # "-103",
    # "-104",
    # "-105",
    # "-106",
    # "-201",
    # "-202",
    # "-203",
    # "-204",
    # "-205",
    # "-206",
    # "-301",
    # "-2001",
    # "2063",
]
for uid in user_idlist:
    uid = str(uid)
    print('......................',uid,'..............')
    # print('db_table_metric_cache')
    # response = db_table_metric_cache.query(
    #     KeyConditionExpression=Key('userId').eq(uid)
    # )
    # # print(response)
    # for i in response['Items']:
    #     print(i)




    # Query records
    print('db_table_metric_hourly_cache')
    response = db_table_metric_hourly_cache.query(
        KeyConditionExpression=Key('userId').eq(uid)
    )

    for i in response['Items']:
        print(i['dateTimeUpdated'])


        # Define the key of the item to delete
        key = {
            "userId": i["userId"],
            "dateTimeUpdated": i['dateTimeUpdated']
        }

        # Delete the item
        response1 = db_table_metric_hourly_cache.delete_item(Key=key)


    # Query records
    print('db_table_metric_cache')
    response = db_table_metric_cache.query(
        KeyConditionExpression=Key('userId').eq(uid)
    )

    for i in response['Items']:
        print(i['dateTimeUpdated'])


        # Define the key of the item to delete
        key = {
            "userId": i["userId"],
            "dateTimeUpdated": i['dateTimeUpdated']
        }

        # Delete the item
        response1 = db_table_metric_cache.delete_item(Key=key)



    print('db_table_data')
    response = db_table_data.query(
        KeyConditionExpression=Key('userId').eq(uid)
    )

    for i in response['Items']:
        print(uid,i['dateTime'])


        # Define the key of the item to delete
        key = {
            "userId": uid,
            "dateTime": i['dateTime']
        }

        # Delete the item
        response1 = db_table_data.delete_item(Key=key)


#     # Query records
    print('db_table_metric_minute_cache')
    response = db_table_metric_minutes_cache.query(
        KeyConditionExpression=Key('userId').eq(uid)
    )

    for i in response['Items']:
        print(i)
        key = {
            "userId": uid,
        }
        response1 = db_table_metric_minutes_cache.delete_item(Key=key)




    print('db_table_health_input')
    response = db_table_health_input.query(
        KeyConditionExpression=Key('user_id').eq(uid)
    )

    for i in response['Items']:
        print(uid,i['datetime'])


        # Define the key of the item to delete
        key = {
            "user_id": uid,
            "datetime": i['datetime']
        }

        # Delete the item
        response1 = db_table_health_input.delete_item(Key=key)


    # # Query records
    # print('db_table_data')
    # response = db_table_data.query(
    #     KeyConditionExpression=Key('userId').eq(uid)
    # )

    # for i in response['Items']:
    #     print(i)

    # # Query records
    # print('table_sensor_spot_cache')
    # response = table_sensor_spot_cache.query(
    #     KeyConditionExpression=Key('userId').eq(uid)
    # )

    # for i in response['Items']:
    #     print(i)




    # # Query records
    # print('db_table_health_input')
    # response = db_table_health_input.query(
    #     KeyConditionExpression=Key('user_id').eq(uid)
    # )

    # for i in response['Items']:
    #     print(i)


        "dateTime_latest_valid_chest": ["RR", "bodyTemp", "skinTemp"],
        "dateTime_latest_valid_finger": ["HR", "SpO2"],

    # # Query records
    # print('db_table_processing_in_progress health input')
    # response = db_table_processing_in_progress.query(
    #     # KeyConditionExpression=Key('pk').eq(uid + '#health_input')
    #     KeyConditionExpression=Key('userid_datasource').eq('1919#sensor')
    # )

    # for i in response['Items']:
    #     print(i)


    # # Query records
    # print('db_table_metric_hourly_cache_staging')
    # response = db_table_metric_hourly_cache_staging.query(
    #     KeyConditionExpression=Key('userId').eq(uid)
    # )

    # for i in response['Items']:
    #     print(i)


    # # Query records
    # print('db_table_metric_hourly_cache_staging')
    # response = db_table_metric_hourly_cache_staging.query(
    #     KeyConditionExpression=Key('userId').eq(uid)
    # )

    # for i in response['Items']:
    #     print(i)



# # Query records
# print('db_table_data')
# response = db_table_data.query(
#     KeyConditionExpression=Key('userId').eq('-501')
# )

# for i in response['Items']:
#     print(-2,i['dateTime'])


#     # Define the key of the item to delete
#     key = {
#         "userId": "-2",
#         "dateTime": i['dateTime']
#     }

#     # Delete the item
#     response1 = db_table_data.delete_item(Key=key)



# none_list = ['2025-06-26 07:43:23', '2025-06-26 07:37:58', '2025-06-26 07:35:16', '2025-06-26 07:32:39', '2025-06-26 07:29:51', '2025-06-26 07:24:02', '2025-06-26 07:12:50', '2025-06-26 07:04:34', '2025-06-26 07:04:11', '2025-06-26 06:59:21', '2025-06-26 06:29:24', '2025-06-26 06:23:56', '2025-06-26 06:10:22', '2025-06-26 06:06:18', '2025-06-26 05:53:04', '2025-06-26 05:33:42', '2025-06-26 05:30:57', '2025-06-26 04:46:52', '2025-06-26 04:39:04', '2025-06-26 04:36:21', '2025-06-26 04:33:10', '2025-06-26 04:27:47', '2025-06-26 04:25:08', '2025-06-26 04:22:26', '2025-06-26 04:19:41', '2025-06-26 04:17:04']

# # Query records

# for t in none_list:
# print('table_sensor_spot_cache of 1863')
# response = table_sensor_spot_cache.query(
#     KeyConditionExpression=Key('userId').eq('1863')
# )

# for i in response['Items']:
#     print(i)