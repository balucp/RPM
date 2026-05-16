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
    table_metric_hourly_cache,table_spot_cache,table_metric_minutes_cache,table_gateway_ping,table_metric_hourly_cache_staging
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

# from configs import secrets

# # %% get token
# payload = json.dumps(secrets.auth_login)

# headers = {
#     "Content-Type": "application/json",
# }
# res = requests.request(
#     "POST",
#     UI_URL_REST_API_BASE + "/api/auth/login",
#     data=payload,
#     headers=headers,
# )
# print('res>>>>>>>',res)

# token = res.json()["access_token"]

# %% init params
db_table_data = boto3.resource("dynamodb").Table(table_data)
db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_table_metric_cache = boto3.resource("dynamodb").Table(table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource('dynamodb').Table(table_metric_hourly_cache)
table_sensor_spot_cache = boto3.resource("dynamodb").Table(table_spot_cache)
db_table_metric_minutes_cache = boto3.resource("dynamodb").Table(table_metric_minutes_cache)
db_table_table_gateway_ping = boto3.resource("dynamodb").Table(table_gateway_ping)
db_table_metric_hourly_cache_staging = boto3.resource("dynamodb").Table(table_metric_hourly_cache_staging)
# db_table_processing_in_progress = boto3.resource("dynamodb").Table(table_processing_in_progress)


val_nan = val_replace_NaN


from boto3.dynamodb.conditions import Key


print('########################################')
print('########################################')
print('########################################')
print('########################################')


# print('data from db_table_health_input 4856***********************************')
# response = db_table_health_input.query(
#     KeyConditionExpression=Key('user_id').eq('4856')
# )
# for data in response["Items"]:
#     print(data)





# print('data from db_table_data 4856***********************************')
# response = db_table_data.query(
#     KeyConditionExpression=Key('userId').eq('4856')
# )
# for data in response["Items"]:
#     # print(data)
#     # print(data['dateTimeServerReceived'],data['dateTime'])
#     print('dateTime',data['dateTime'],' ','dateTimeGatewaySent',data['dateTimeGatewaySent'],' ','dateTimeSensor',data['dateTimeSensor'],' ','dateTimeServerReceived',data['dateTimeServerReceived'])



# print('data from db_table_metric_minutes_cache 4856***********************************',db_table_metric_minutes_cache)
# xxxx = db_table_metric_minutes_cache.query(
#     KeyConditionExpression=Key('userId').eq('4856')
# )
# for data in xxxx["Items"]:
#     print(data)




# print('data from table_sensor_spot_cache 4856***********************************')
# response = table_sensor_spot_cache.query(
#     KeyConditionExpression=Key('userId').eq('4856')
# )
# for data in response["Items"]:
#     # print(data)
#     print('dateTime',data['dateTime'],' ','dateTimeGatewaySent',data['dateTimeGatewaySent'],' ','dateTimeSensor',data['dateTimeSensor'],' ','dateTimeServerReceived',data['dateTimeServerReceived'])



import pandas as pd

# Create DataFrame
data = {
    "BP_Sys": [23, 18, 20],
    "BP_Dia": [25, 24, 22]
}
df = pd.DataFrame(data)

# Find median for each column
median_values = df.median()

print(df)
print("\nMedian values:")
print(median_values)



# def test_bug():
#     userid = '1124'

#     #trigger hourly cache
#     start_date, stop_date = hourly_start_stop_timeframe(user_id=userid, time_utc_str='2025-08-11 05:24:42')
#     handle_update_hourly_cache(
#         user_id=userid,
#         start_datetime=start_date,
#         stop_datetime=stop_date,
#     )
#     assert 1==2



# from all_functions import main_update_cache


# def test_bug():
#     print('AAAAAAAAAAAAAAAAAAAAA')
#     event = {'Records': [{'eventID': '44f381116a868cf60964b3edd9c4643f', 'eventName': 'MODIFY', 'eventVersion': '1.1', 'eventSource': 'aws:dynamodb', 'awsRegion': 'ap-southeast-1', 'dynamodb': {'ApproximateCreationDateTime': 1754910078.0, 'Keys': {'userId': {'S': '1339'}}, 'NewImage': {'dateTime': {'S': '2025-08-11 11:01:18'}, 'external_bp_sys': {'N': '3'}, 'datetime_external_bp_sys': {'S': '2025-08-11 11:01:18'}, 'userId': {'S': '1339'}, 'external_bp_dia': {'N': '5'}, 'datetime_external_bp_dia': {'S': '2025-08-11 11:01:18'}}, 'OldImage': {'dateTime': {'S': '2025-08-11 10:57:44'}, 'external_bp_sys': {'N': '11'}, 'datetime_external_bp_sys': {'S': '2025-08-11 10:57:44'}, 'userId': {'S': '1339'}, 'external_bp_dia': {'N': '22'}, 'datetime_external_bp_dia': {'S': '2025-08-11 10:57:44'}}, 'SequenceNumber': '844499900001213002130303080', 'SizeBytes': 324, 'StreamViewType': 'NEW_AND_OLD_IMAGES'}, 'eventSourceARN': 'arn:aws:dynamodb:ap-southeast-1:838226556309:table/respiree-metric-minutes-cache-mj7rfl8r0p/stream/2025-02-14T12:56:37.400'}]}

#     main_update_cache.lambda_handler(event,None)



# test_bug()



def paginated_query(partition_key, partition_value, page_size=10):
    last_evaluated_key = None

    while True:
        query_kwargs = {
            'KeyConditionExpression': 'PartitionKey = :pkval',
            'ExpressionAttributeValues': {
                ':pkval': {'S': partition_value}
            },
            'Limit': page_size
        }

        if last_evaluated_key:
            query_kwargs['ExclusiveStartKey'] = last_evaluated_key

        response = db_table_health_input.query(**query_kwargs)

        items = response.get('Items', [])
        print("Queried items:", items)

        last_evaluated_key = response.get('LastEvaluatedKey')
        if not last_evaluated_key:
            break

# Example usage
a = paginated_query( "user_id", "1078")
print(a)
