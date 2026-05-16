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
    table_metric_hourly_cache,table_spot_cache,table_other_device_readings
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

token = 'aaa'
# token = res.json()["access_token"]

# %% init params
db_table_data = boto3.resource("dynamodb").Table(table_data)
db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_table_metric_cache = boto3.resource("dynamodb").Table(table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource('dynamodb').Table(table_metric_hourly_cache)
table_sensor_spot_cache = boto3.resource("dynamodb").Table(table_spot_cache)
db_table_other_device_readings = boto3.resource("dynamodb").Table(table_other_device_readings)

val_nan = val_replace_NaN


from boto3.dynamodb.conditions import Key




# Query records
# print('db_table_data')
# response = db_table_data.query(
#     KeyConditionExpression=Key('userId').eq('0')
# )

# for i in response['Items']:
#     print(0,i['dateTime'])


#     # Define the key of the item to delete
#     key = {
#         "userId": "0",
#         "dateTime": i['dateTime']
#     }

#     # Delete the item
#     response1 = db_table_data.delete_item(Key=key)




# # Query records
# response = db_table_data.query(
#     KeyConditionExpression=Key('userId').eq('-1')
# )

# for i in response['Items']:
#     print(-1,i['dateTime'])


#     # Define the key of the item to delete
#     key = {
#         "userId": "-1",
#         "dateTime": i['dateTime']
#     }

#     # Delete the item
#     response1 = db_table_data.delete_item(Key=key)

# Query records
# print('db_table_data')
# response = db_table_data.query(
#     KeyConditionExpression=Key('userId').eq('-2')
# )

# for i in response['Items']:
#     print(-2,i['dateTime'])


#     # Define the key of the item to delete
#     key = {
#         "userId": "-1",
#         "dateTime": i['dateTime']
#     }

#     # Delete the item
#     response1 = db_table_data.delete_item(Key=key)






# # Query records
# print('table_sensor_spot_cache')
# response = table_sensor_spot_cache.query(
#     KeyConditionExpression=Key('userId').eq('-21')
# )

# for i in response['Items']:
#     print(0,i['dateTimeServerReceived'])


#     # Define the key of the item to delete
#     key = {
#         "userId": "-21",
#         "dateTimeServerReceived": i['dateTimeServerReceived']
#     }

#     # Delete the item
#     response1 = table_sensor_spot_cache.delete_item(Key=key)



# # uidlist = ['-4','-5']
# none_list = ['2025-06-26 07:43:23', '2025-06-26 07:37:58', '2025-06-26 07:35:16', '2025-06-26 07:32:39', '2025-06-26 07:29:51', '2025-06-26 07:24:02', '2025-06-26 07:12:50', '2025-06-26 07:04:34', '2025-06-26 07:04:11', '2025-06-26 06:59:21', '2025-06-26 06:29:24', '2025-06-26 06:23:56', '2025-06-26 06:10:22', '2025-06-26 06:06:18', '2025-06-26 05:53:04', '2025-06-26 05:33:42', '2025-06-26 05:30:57', '2025-06-26 04:46:52', '2025-06-26 04:39:04', '2025-06-26 04:36:21', '2025-06-26 04:33:10', '2025-06-26 04:27:47', '2025-06-26 04:25:08', '2025-06-26 04:22:26', '2025-06-26 04:19:41', '2025-06-26 04:17:04','2025-06-26 05:27:59','2025-06-26 05:26:01']

# for ts in none_list:


#     # Define the key of the item to delete
#     key = {
#         "userId": '1863',
#         "dateTimeServerReceived": ts
#     }

#     # Delete the item
#     response1 = table_sensor_spot_cache.delete_item(Key=key)



#     # # Query records
#     # print('db_table_metric_hourly_cache')
#     # response = db_table_metric_hourly_cache.query(
#     #     KeyConditionExpression=Key('userId').eq(uid)
#     # )

#     # for i in response['Items']:
#     #     print(uid,i['dateTimeUpdated'])


#     # Define the key of the item to delete
#     key2 = {
#         "userId": '1863',
#         "dateTime": ts
#     }

#     # Delete the item
#     response2 = db_table_data.delete_item(Key=key2)
#     print(response2)



# # Query records
# print('table_sensor_spot_cache')
# response = db_table_other_device_readings.query(
#     KeyConditionExpression=Key('userid#source').eq('0#dp-device')
# )
# print(response)

# for i in response['Items']:
#     print(i)
