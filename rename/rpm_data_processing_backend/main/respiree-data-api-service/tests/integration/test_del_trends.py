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
    table_metric_hourly_cache,table_spot_cache,table_metric_minutes_cache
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

val_nan = val_replace_NaN


from boto3.dynamodb.conditions import Key




# # Query records
# print('db_table_data')
# response = db_table_data.query(
#     KeyConditionExpression=Key('userId').eq('-2')
# )

# for i in response['Items']:
#     print(0,i['dateTime'])


#     # Define the key of the item to delete
#     key = {
#         "userId": "-2",
#         "dateTime": i['dateTime']
#     }

#     # Delete the item
#     response1 = db_table_data.delete_item(Key=key)




# Query records
for uid in [0,-1,-301,-803,-802]:
    uid = str(uid)
    print('......................',uid,'..............')
    print('db_table_metric_cache')
    response = db_table_metric_cache.query(
        KeyConditionExpression=Key('userId').eq(uid)
    )
    # print(response)
    for i in response['Items']:
        print(i)


        # Define the key of the item to delete
        key = {
            "userId": uid,
            "dateTimeUpdated": i['dateTimeUpdated']
        }

        # Delete the item
        response1 = db_table_metric_cache.delete_item(Key=key)



    # Query records
    print('db_table_metric_hourly_cache')
    response = db_table_metric_hourly_cache.query(
        KeyConditionExpression=Key('userId').eq(uid)
    )

    for i in response['Items']:
        print(i['dateTimeUpdated'])


        # Define the key of the item to delete
        key = {
            "userId": uid,
            "dateTimeUpdated": i['dateTimeUpdated']
        }

        # Delete the item
        response1 = db_table_metric_hourly_cache.delete_item(Key=key)


    # Query records
    print('db_table_metric_minute_cache')
    response = db_table_metric_minutes_cache.query(
        KeyConditionExpression=Key('userId').eq(uid)
    )

    for i in response['Items']:
        print(i)


        # Define the key of the item to delete
        key = {
            "userId": uid,
            # "dateTimeUpdated": i['dateTimeUpdated']
        }

        # Delete the item
        response1 = db_table_metric_minutes_cache.delete_item(Key=key)




    # Query records
    print('db_table_data')
    response = db_table_data.query(
        KeyConditionExpression=Key('userId').eq(uid)
    )

    for i in response['Items']:
        print(0,i['dateTime'])


        # Define the key of the item to delete
        key = {
            "userId": uid,
            "dateTime": i['dateTime']
        }

        # Delete the item
        response1 = db_table_data.delete_item(Key=key)


    # Query records
    print('table_sensor_spot_cache')
    response = table_sensor_spot_cache.query(
        KeyConditionExpression=Key('userId').eq(uid)
    )

    for i in response['Items']:
        print(i['dateTimeServerReceived'])


        # Define the key of the item to delete
        key = {
            "userId": uid,
            "dateTimeServerReceived": i['dateTimeServerReceived']
        }

        # Delete the item
        response1 = table_sensor_spot_cache.delete_item(Key=key)





# # Query records
# print('db_table_health_input')
# response = db_table_health_input.query(
#     KeyConditionExpression=Key('user_id').eq('-2')
# )

# for i in response['Items']:
#     print(-2,i['datetime'])


#     # Define the key of the item to delete
#     key = {
#         "user_id": "-2",
#         "datetime": i['datetime']
#     }

#     # Delete the item
#     response1 = db_table_health_input.delete_item(Key=key)




# # Query records
# print('table_sensor_spot_cache')
# response = table_sensor_spot_cache.query(
#     KeyConditionExpression=Key('userId').eq('-2')
# )

# for i in response['Items']:
#     print(-2,i['dateTimeServerReceived'])


#     # Define the key of the item to delete
#     key = {
#         "userId": "-2",
#         "dateTimeServerReceived": i['dateTimeServerReceived']
#     }

#     # Delete the item
#     response1 = table_sensor_spot_cache.delete_item(Key=key)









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


