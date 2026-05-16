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
    table_metric_hourly_cache,table_spot_cache,table_metric_minutes_cache,table_gateway_ping,table_metric_hourly_cache_staging,table_processing_in_progress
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
db_table_processing_in_progress = boto3.resource("dynamodb").Table(table_processing_in_progress)


val_nan = val_replace_NaN


from boto3.dynamodb.conditions import Key



# Initialize DynamoDB client
table = table_sensor_spot_cache

# def scan_all_items():
#     items = []
#     projection_expr = "userId, dateTimeServerReceived,dashboardMode,battery, HR, RR,SpO2,body_temperature,skin_temperature"
#     response = table.scan(ProjectionExpression=projection_expr)
#     items.extend(response['Items'])

#     # Handle pagination if needed
#     while 'LastEvaluatedKey' in response:
#         response = table.scan(ExclusiveStartKey=response['LastEvaluatedKey'],ProjectionExpression=projection_expr)
#         items.extend(response['Items'])

#     return items

# # Fetch and display
# all_items = scan_all_items()
# print(len(all_items))
# for item in all_items:
#     if item['userId'] == '1370':
#         print(item)
#         print('------------------------')



# Initialize DynamoDB client
table = db_table_metric_minutes_cache

# # # Scan the entire table
# response = table.scan()
# data = response['Items']

# # Keep scanning if DynamoDB paginates (more than 1MB data)
# while 'LastEvaluatedKey' in response:
#     response = table.scan(ExclusiveStartKey=response['LastEvaluatedKey'])
#     data.extend(response['Items'])

# # Print all items
# keylist = []
# for item in data:
#     keys  = item.keys()
#     keylist.extend(keys)
# print(list(set(keylist)))



# print('date from db_table_data******+++++++++++++++++++++++******')

response = db_table_data.query(
    KeyConditionExpression=Key('userId').eq('2155')
)
items = response['Items']
# for item in items:
#     print(item)



db_table_processing_in_progress = boto3.resource("dynamodb").Table(
    table_processing_in_progress
)



# print('date from db_table_processing_in_progress******+++++++++++++++++++++++******')

# response = db_table_processing_in_progress.query(
#     KeyConditionExpression=Key('userid_datasource').eq('2155#sensor')
# )
# items = response['Items']
# print(items)


# print('date from db_table_processing_in_progress******+++++++++++++++++++++++******')

# response = db_table_processing_in_progress.query(
#     KeyConditionExpression=Key('userid_datasource').eq('2155#health_input')
# )
# items = response['Items']
# print(items)

user_id = '2155'
date_time_updated = '2025-06-10 03:00:00'
response = db_table_processing_in_progress.query(
    KeyConditionExpression=Key('userid_datasource').eq(f"{user_id}#health_input"),
    FilterExpression=Attr('timestamp_hourly').eq(date_time_updated)
)

print('date from db_table_processing_in_progress - health_input ')

items = response.get('Items', [])
# if items:
#     for item in items:
#         print(item)
#         print('')
        # key_to_delete = {
        #     'userid_datasource': item['userid_datasource'],
        #     'datetime': item['datetime'],
        #     'timestamp_hourly': item['timestamp_hourly']
        # }
        # print(key_to_delete)


print('date from db_table_processing_in_progress - sensor ')

response = db_table_processing_in_progress.query(
    KeyConditionExpression=Key('userid_datasource').eq(f"{user_id}#sensor"),
    FilterExpression=Attr('timestamp_hourly').eq(date_time_updated)
)

items = response.get('Items', [])
if items:
    for item in items:
        print(item)
        # key_to_delete = {
        #     'userid_datasource': item['userid_datasource'],
        #     'datetime': item['datetime'],
        #     'timestamp_hourly': item['timestamp_hourly']

        # }
        # print(key_to_delete)


print('data from db_table_metric_hourly_cache***********************************')
response = db_table_metric_hourly_cache.query(
    KeyConditionExpression=Key('userId').eq('1333')
)

# print(response["Items"])
# for data in response["Items"]:
#     key = {"userId": data["userId"], "dateTimeUpdated": data["dateTimeUpdated"]}
#     db_table_metric_hourly_cache.delete_item(Key=key)



print('data from db_table_metric_hourly_cache_staging***********************************')
response = db_table_metric_hourly_cache_staging.query(
    KeyConditionExpression=Key('userId').eq('1333')
)

# print(response["Items"])
# for data in response["Items"]:
#     key = {"userId": data["userId"], "dateTimeUpdated": data["dateTimeUpdated"]}
#     db_table_metric_hourly_cache_staging.delete_item(Key=key)



print('data from db_table_processing_in_progress***********************************')

response = db_table_processing_in_progress.query(
    KeyConditionExpression=Key('userid_datasource').eq("1333#sensor"),
)
# print(response["Items"])
# for data in response["Items"]:
#     key = {"userid_datasource": data["userid_datasource"], "datetime": data["datetime"]}
#     db_table_processing_in_progress.delete_item(Key=key)



print('########################################')
print('########################################')
print('########################################')
print('########################################')

print('data from db_table_processing_in_progress user 560***********************************')

response = db_table_processing_in_progress.query(
    KeyConditionExpression=Key('userid_datasource').eq("560#sensor"),
)
# print(response["Items"])
for data in response["Items"]:
    print(data)
#     key = {"userid_datasource": data["userid_datasource"], "datetime": data["datetime"]}
#     db_table_processing_in_progress.delete_item(Key=key)


print('data from db_table_processing_in_progress user 560***********************************')

response = db_table_processing_in_progress.query(
    KeyConditionExpression=Key('userid_datasource').eq("560#health_input"),
)
# print(response["Items"])
for data in response["Items"]:
    print(data)



print('data from db_table_metric_hourly_cache 560***********************************')
response = db_table_metric_hourly_cache.query(
    KeyConditionExpression=Key('userId').eq('560')
)
for data in response["Items"]:
    print(data)



print('data from db_table_metric_hourly_cache_staging 560***********************************')
response = db_table_metric_hourly_cache_staging.query(
    KeyConditionExpression=Key('userId').eq('560')
)
for data in response["Items"]:
    print(data)












































































# from all_functions import main_send_data_to_client
# from all_functions import main_update_cache
# from all_functions import main_upload_staging
# from all_functions import main_metrics_calculation
# from tests.unit.utils import InitContext
# from all_functions import lib_common

# lib_common.get_patient_timezone(3736)


# def test_upload():

#     event = {'resource': '/api/vitals/readings', 'path': '/api/vitals/readings', 'httpMethod': 'GET', 'headers': {'Accept': 'application/json, text/plain, */*', 'Accept-Encoding': 'gzip, compress, deflate, br', 'Authorization': 'Bearer eyJhbGciOiJIUzUxMiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJiZ2M5M2E0My1kZTViLTQyOTYtYmMxNS04MjVkN2NiMTY4ZTQiLCJ0b2tlblR5cGUiOiJTRVJWSUNFIiwiaWF0IjoxNzU2MDk1NjE3LCJleHAiOjE3NTYwOTU5MTd9.57TfOPpxQFLMNStqbGGck7pLlyrC_32FKDjrhMy0jGBhYjgNQwJR8ITPZffbbMxJUQWJWnRXJDxZwgCc6GGgIw', 'Host': 'sg-dev-dp.respiree.com', 'User-Agent': 'axios/1.11.0', 'X-Amzn-Trace-Id': 'Root=1-68abe481-3e4140bc5042fec12129f1e2', 'X-Forwarded-For': '54.251.190.108', 'X-Forwarded-Port': '443', 'X-Forwarded-Proto': 'https'}, 'multiValueHeaders': {'Accept': ['application/json, text/plain, */*'], 'Accept-Encoding': ['gzip, compress, deflate, br'], 'Authorization': ['Bearer eyJhbGciOiJIUzUxMiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJiZ2M5M2E0My1kZTViLTQyOTYtYmMxNS04MjVkN2NiMTY4ZTQiLCJ0b2tlblR5cGUiOiJTRVJWSUNFIiwiaWF0IjoxNzU2MDk1NjE3LCJleHAiOjE3NTYwOTU5MTd9.57TfOPpxQFLMNStqbGGck7pLlyrC_32FKDjrhMy0jGBhYjgNQwJR8ITPZffbbMxJUQWJWnRXJDxZwgCc6GGgIw'], 'Host': ['sg-dev-dp.respiree.com'], 'User-Agent': ['axios/1.11.0'], 'X-Amzn-Trace-Id': ['Root=1-68abe481-3e4140bc5042fec12129f1e2'], 'X-Forwarded-For': ['54.251.190.108'], 'X-Forwarded-Port': ['443'], 'X-Forwarded-Proto': ['https']}, 'queryStringParameters': {'end': '2025-03-05T07:59:28', 'limit': '10', 'page': '1', 'start': '2025-03-05T07:00:28', 'userid': '2157'}, 'multiValueQueryStringParameters': {'end': ['2025-03-05T07:59:28'], 'limit': ['10'], 'page': ['1'], 'start': ['2025-03-05T07:00:28'], 'userid': ['2157']}, 'pathParameters': None, 'stageVariables': None, 'requestContext': {'resourceId': '0bn3nw', 'resourcePath': '/api/vitals/readings', 'httpMethod': 'GET', 'extendedRequestId': 'P2CkQEurSQ0EJxw=', 'requestTime': '25/Aug/2025:04:20:17 +0000', 'path': '/api/vitals/readings', 'accountId': '838226556309', 'protocol': 'HTTP/1.1', 'stage': 'Prod', 'domainPrefix': 'sg-dev-dp', 'requestTimeEpoch': 1756095617273, 'requestId': 'df2319cd-3d07-42f4-911c-cd0c0e43b976', 'identity': {'cognitoIdentityPoolId': None, 'accountId': None, 'cognitoIdentityId': None, 'caller': None, 'sourceIp': '54.251.190.108', 'principalOrgId': None, 'accessKey': None, 'cognitoAuthenticationType': None, 'cognitoAuthenticationProvider': None, 'userArn': None, 'userAgent': 'axios/1.11.0', 'user': None}, 'domainName': 'sg-dev-dp.respiree.com', 'deploymentId': '2sa0ok', 'apiId': 'xy9go47d38'}, 'body': None, 'isBase64Encoded': False}
#     response = main_send_data_to_client.lambda_handler(event, InitContext())
#     print(response)
#     assert 1==2


# def test_api():
#     """test api to fetch vital reading"""

#     token = retreive_token()

#     user_id = "2157,-1,-2"
#     # event = {
#     #     "path": "/api/vitals/readings",
#     #     "queryStringParameters": {
#     #         "userid ": user_id,
#     #         "start": "2025-03-05 06:45:28",
#     #         "end": "2025-03-05 08:45:28",
#     #         "page": 2,
#     #         "limit": 1,
#     #     },
#     # }

#     event = {'resource': '/api/vitals/readings', 'path': '/api/vitals/readings', 'httpMethod': 'GET', 'headers': {'Accept': 'application/json, text/plain, */*', 'Accept-Encoding': 'gzip, compress, deflate, br', 'Authorization': 'Bearer eyJhbGciOiJIUzUxMiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJiZ2M5M2E0My1kZTViLTQyOTYtYmMxNS04MjVkN2NiMTY4ZTQiLCJ0b2tlblR5cGUiOiJTRVJWSUNFIiwiaWF0IjoxNzU2MDk1NjE3LCJleHAiOjE3NTYwOTU5MTd9.57TfOPpxQFLMNStqbGGck7pLlyrC_32FKDjrhMy0jGBhYjgNQwJR8ITPZffbbMxJUQWJWnRXJDxZwgCc6GGgIw', 'Host': 'sg-dev-dp.respiree.com', 'User-Agent': 'axios/1.11.0', 'X-Amzn-Trace-Id': 'Root=1-68abe481-3e4140bc5042fec12129f1e2', 'X-Forwarded-For': '54.251.190.108', 'X-Forwarded-Port': '443', 'X-Forwarded-Proto': 'https'}, 'multiValueHeaders': {'Accept': ['application/json, text/plain, */*'], 'Accept-Encoding': ['gzip, compress, deflate, br'], 'Authorization': ['Bearer eyJhbGciOiJIUzUxMiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJiZ2M5M2E0My1kZTViLTQyOTYtYmMxNS04MjVkN2NiMTY4ZTQiLCJ0b2tlblR5cGUiOiJTRVJWSUNFIiwiaWF0IjoxNzU2MDk1NjE3LCJleHAiOjE3NTYwOTU5MTd9.57TfOPpxQFLMNStqbGGck7pLlyrC_32FKDjrhMy0jGBhYjgNQwJR8ITPZffbbMxJUQWJWnRXJDxZwgCc6GGgIw'], 'Host': ['sg-dev-dp.respiree.com'], 'User-Agent': ['axios/1.11.0'], 'X-Amzn-Trace-Id': ['Root=1-68abe481-3e4140bc5042fec12129f1e2'], 'X-Forwarded-For': ['54.251.190.108'], 'X-Forwarded-Port': ['443'], 'X-Forwarded-Proto': ['https']}, 'queryStringParameters': {'end': '2025-03-05T07:59:28', 'limit': '10', 'page': '1', 'start': '2025-03-05T07:00:28', 'userid': '2157'}, 'multiValueQueryStringParameters': {'end': ['2025-03-05T07:59:28'], 'limit': ['10'], 'page': ['1'], 'start': ['2025-03-05T07:00:28'], 'userid': ['2157']}, 'pathParameters': None, 'stageVariables': None, 'requestContext': {'resourceId': '0bn3nw', 'resourcePath': '/api/vitals/readings', 'httpMethod': 'GET', 'extendedRequestId': 'P2CkQEurSQ0EJxw=', 'requestTime': '25/Aug/2025:04:20:17 +0000', 'path': '/api/vitals/readings', 'accountId': '838226556309', 'protocol': 'HTTP/1.1', 'stage': 'Prod', 'domainPrefix': 'sg-dev-dp', 'requestTimeEpoch': 1756095617273, 'requestId': 'df2319cd-3d07-42f4-911c-cd0c0e43b976', 'identity': {'cognitoIdentityPoolId': None, 'accountId': None, 'cognitoIdentityId': None, 'caller': None, 'sourceIp': '54.251.190.108', 'principalOrgId': None, 'accessKey': None, 'cognitoAuthenticationType': None, 'cognitoAuthenticationProvider': None, 'userArn': None, 'userAgent': 'axios/1.11.0', 'user': None}, 'domainName': 'sg-dev-dp.respiree.com', 'deploymentId': '2sa0ok', 'apiId': 'xy9go47d38'}, 'body': None, 'isBase64Encoded': False}
#     event["headers"] = {"Authorization": "Bearer {}".format(token)}

#     response = main_fetch_vital_readings.lambda_handler(event, None)
#     print('........................')
#     print(response)
#     response = json.loads(response["body"])["response"]
#     assert 1==2




# def test_list_cache():
#     """test api to fetch vital reading"""

#     # event = {
#     #     "Records": [
#     #         {
#     #             "eventID": "57a6aabd460be418b608daa9d140d827",
#     #             "eventName": "MODIFY",
#     #             "eventVersion": "1.1",
#     #             "eventSource": "aws:dynamodb",
#     #             "awsRegion": "ap-southeast-1",
#     #             "dynamodb": {
#     #                 "ApproximateCreationDateTime": 1756299269.0,
#     #                 "Keys": {"userId": {"S": "2155"}},
#     #                 "NewImage": {
#     #                     "datetime_manual_data_rr": {"S": "2025-08-10 10:07:00"},
#     #                     "external_bp_sys": {"N": "130"},
#     #                     "other_weight": {"N": "56"},
#     #                     "dashboardMode": {"S": "HR"},
#     #                     "datetime_other_body_temperature": {"S": "2025-08-19 07:29:29"},
#     #                     "HR": {"N": "46"},
#     #                     "datetime_manual_data_weight": {"S": "2025-08-10 10:07:00"},
#     #                     "dateTimeServerReceived": {"S": "2025-08-27 12:54:27"},
#     #                     "last_sync_chest": {"S": "2025-08-25 09:16:25"},
#     #                     "manual_data_body_temp": {"N": "36.5"},
#     #                     "dateTime_latest_valid_chest": {"S": "2025-08-01 08:08:45"},
#     #                     "other_blood_sugar": {"N": "4.5"},
#     #                     "datetime_manual_data_spo2": {"S": "2025-08-10 10:07:00"},
#     #                     "other_datetime_data_collected": {"S": "2025-08-18T10:07:00"},
#     #                     "datetime_other_blood_sugar": {"S": "2025-08-19 07:29:29"},
#     #                     "datetime_manual_data_blood_sugar": {"S": "2025-08-10 10:07:00"},
#     #                     "datetime_external_bp_dia": {"S": "2025-08-12 03:24:13"},
#     #                     "last_sync": {"S": "2025-08-27 12:54:24"},
#     #                     "skin_contact_chest": {"N": "0"},
#     #                     "SpO2": {"N": "98"},
#     #                     "datetime_external_bp_sys": {"S": "2025-08-12 03:24:13"},
#     #                     "other_hr": {"N": "67"},
#     #                     "datetime_other_rr": {"S": "2025-08-19 07:29:29"},
#     #                     "datetime_other_bp_dia": {"S": "2025-08-26 03:32:26"},
#     #                     "manual_data_spo2": {"N": "98"},
#     #                     "other_spo2": {"N": "98"},
#     #                     "external_bp_dia": {"N": "30"},
#     #                     "other_bp_sys": {"N": "160"},
#     #                     "manual_data_bp_sys": {"N": "140"},
#     #                     "skinTemp": {"N": "33"},
#     #                     "datetime_other_datetime_data_collected": {
#     #                         "S": "2025-08-19 07:29:29"
#     #                     },
#     #                     "datetime_manual_data_bp_dia": {"S": "2025-08-10 10:07:00"},
#     #                     "skin_contact_data": {
#     #                         "L": [
#     #                             {
#     #                                 "M": {
#     #                                     "dateTime": {"S": "2025-08-27 12:49:17"},
#     #                                     "sensor_onskin_status": {"N": "-1"},
#     #                                     "dashboardMode": {"S": "HR"},
#     #                                 }
#     #                             },
#     #                             {
#     #                                 "M": {
#     #                                     "dateTime": {"S": "2025-08-27 12:52:37"},
#     #                                     "sensor_onskin_status": {"N": "-1"},
#     #                                     "dashboardMode": {"S": "HR"},
#     #                                 }
#     #                             },
#     #                             {
#     #                                 "M": {
#     #                                     "dateTime": {"S": "2025-08-27 12:53:44"},
#     #                                     "sensor_onskin_status": {"N": "-1"},
#     #                                     "dashboardMode": {"S": "HR"},
#     #                                 }
#     #                             },
#     #                             {
#     #                                 "M": {
#     #                                     "dateTime": {"S": "2025-08-27 12:54:14"},
#     #                                     "sensor_onskin_status": {"N": "-1"},
#     #                                     "dashboardMode": {"S": "HR"},
#     #                                 }
#     #                             },
#     #                         ]
#     #                     },
#     #                     "RR": {"N": "16"},
#     #                     "dateTime": {"S": "2025-08-27 12:54:14"},
#     #                     "other_body_temperature": {"N": "36.5"},
#     #                     "activity": {"N": "67"},
#     #                     "datetime_manual_data_body_temp": {"S": "2025-08-10 10:07:00"},
#     #                     "manual_data_rr": {"N": "15"},
#     #                     "skin_contact_finger": {"N": "0"},
#     #                     "datetime_manual_data_hr": {"S": "2025-08-10 10:07:00"},
#     #                     "battery": {"N": "90"},
#     #                     "datetime_other_spo2": {"S": "2025-08-19 07:29:29"},
#     #                     "hardwareMode": {"S": "pulse-oximetry"},
#     #                     "manual_data_blood_sugar": {"N": "4.5"},
#     #                     "dateTime_latest_valid_finger": {"S": "2025-08-07 04:19:27"},
#     #                     "battery_finger": {"N": "90"},
#     #                     "dateTime_finger": {"S": "2025-08-27 12:54:14"},
#     #                     "datetime_other_bp_sys": {"S": "2025-08-26 03:32:26"},
#     #                     "manual_data_weight": {"N": "56"},
#     #                     "other_bp_dia": {"N": "53"},
#     #                     "datetime_other_hr": {"S": "2025-08-19 07:29:29"},
#     #                     "last_sync_finger": {"S": "2025-08-27 12:54:24"},
#     #                     "bodyTemp": {"N": "35"},
#     #                     "datetime_manual_data_bp_sys": {"S": "2025-08-10 10:07:00"},
#     #                     "manual_data_bp_dia": {"N": "80"},
#     #                     "userId": {"S": "2155"},
#     #                     "sensorID": {"S": "80e1279db15a"},
#     #                     "skin_contact": {"N": "0"},
#     #                     "manual_data_hr": {"N": "67"},
#     #                     "battery_chest": {"N": "100"},
#     #                     "datetime_other_weight": {"S": "2025-08-19 07:29:29"},
#     #                     "other_rr": {"N": "15"},
#     #                     "dateTime_chest": {"S": "2025-08-25 09:16:19"},
#     #                 },
#     #                 "OldImage": {
#     #                     "datetime_manual_data_rr": {"S": "2025-08-10 10:07:00"},
#     #                     "external_bp_sys": {"N": "130"},
#     #                     "other_weight": {"N": "56"},
#     #                     "dashboardMode": {"S": "HR"},
#     #                     "datetime_other_body_temperature": {"S": "2025-08-19 07:29:29"},
#     #                     "HR": {"N": "46"},
#     #                     "datetime_manual_data_weight": {"S": "2025-08-10 10:07:00"},
#     #                     "dateTimeServerReceived": {"S": "2025-08-27 12:53:55"},
#     #                     "last_sync_chest": {"S": "2025-08-25 09:16:25"},
#     #                     "manual_data_body_temp": {"N": "36.5"},
#     #                     "dateTime_latest_valid_chest": {"S": "2025-08-01 08:08:45"},
#     #                     "other_blood_sugar": {"N": "4.5"},
#     #                     "datetime_manual_data_spo2": {"S": "2025-08-10 10:07:00"},
#     #                     "other_datetime_data_collected": {"S": "2025-08-18T10:07:00"},
#     #                     "datetime_other_blood_sugar": {"S": "2025-08-19 07:29:29"},
#     #                     "datetime_manual_data_blood_sugar": {"S": "2025-08-10 10:07:00"},
#     #                     "datetime_external_bp_dia": {"S": "2025-08-12 03:24:13"},
#     #                     "last_sync": {"S": "2025-08-27 12:53:51"},
#     #                     "skin_contact_chest": {"N": "0"},
#     #                     "SpO2": {"N": "98"},
#     #                     "datetime_external_bp_sys": {"S": "2025-08-12 03:24:13"},
#     #                     "other_hr": {"N": "67"},
#     #                     "datetime_other_rr": {"S": "2025-08-19 07:29:29"},
#     #                     "datetime_other_bp_dia": {"S": "2025-08-26 03:32:26"},
#     #                     "manual_data_spo2": {"N": "98"},
#     #                     "other_spo2": {"N": "98"},
#     #                     "external_bp_dia": {"N": "30"},
#     #                     "other_bp_sys": {"N": "160"},
#     #                     "manual_data_bp_sys": {"N": "140"},
#     #                     "skinTemp": {"N": "33"},
#     #                     "datetime_other_datetime_data_collected": {
#     #                         "S": "2025-08-19 07:29:29"
#     #                     },
#     #                     "datetime_manual_data_bp_dia": {"S": "2025-08-10 10:07:00"},
#     #                     "skin_contact_data": {
#     #                         "L": [
#     #                             {
#     #                                 "M": {
#     #                                     "dateTime": {"S": "2025-08-27 12:48:47"},
#     #                                     "sensor_onskin_status": {"N": "-1"},
#     #                                     "dashboardMode": {"S": "HR"},
#     #                                 }
#     #                             },
#     #                             {
#     #                                 "M": {
#     #                                     "dateTime": {"S": "2025-08-27 12:49:17"},
#     #                                     "sensor_onskin_status": {"N": "-1"},
#     #                                     "dashboardMode": {"S": "HR"},
#     #                                 }
#     #                             },
#     #                             {
#     #                                 "M": {
#     #                                     "dateTime": {"S": "2025-08-27 12:52:37"},
#     #                                     "sensor_onskin_status": {"N": "-1"},
#     #                                     "dashboardMode": {"S": "HR"},
#     #                                 }
#     #                             },
#     #                             {
#     #                                 "M": {
#     #                                     "dateTime": {"S": "2025-08-27 12:53:44"},
#     #                                     "sensor_onskin_status": {"N": "-1"},
#     #                                     "dashboardMode": {"S": "HR"},
#     #                                 }
#     #                             },
#     #                         ]
#     #                     },
#     #                     "RR": {"N": "16"},
#     #                     "dateTime": {"S": "2025-08-27 12:53:44"},
#     #                     "other_body_temperature": {"N": "36.5"},
#     #                     "activity": {"N": "67"},
#     #                     "datetime_manual_data_body_temp": {"S": "2025-08-10 10:07:00"},
#     #                     "manual_data_rr": {"N": "15"},
#     #                     "skin_contact_finger": {"N": "0"},
#     #                     "datetime_manual_data_hr": {"S": "2025-08-10 10:07:00"},
#     #                     "battery": {"N": "90"},
#     #                     "datetime_other_spo2": {"S": "2025-08-19 07:29:29"},
#     #                     "hardwareMode": {"S": "pulse-oximetry"},
#     #                     "manual_data_blood_sugar": {"N": "4.5"},
#     #                     "dateTime_latest_valid_finger": {"S": "2025-08-07 04:19:27"},
#     #                     "battery_finger": {"N": "90"},
#     #                     "dateTime_finger": {"S": "2025-08-27 12:53:44"},
#     #                     "datetime_other_bp_sys": {"S": "2025-08-26 03:32:26"},
#     #                     "manual_data_weight": {"N": "56"},
#     #                     "other_bp_dia": {"N": "53"},
#     #                     "datetime_other_hr": {"S": "2025-08-19 07:29:29"},
#     #                     "last_sync_finger": {"S": "2025-08-27 12:53:51"},
#     #                     "bodyTemp": {"N": "35"},
#     #                     "datetime_manual_data_bp_sys": {"S": "2025-08-10 10:07:00"},
#     #                     "manual_data_bp_dia": {"N": "80"},
#     #                     "userId": {"S": "2155"},
#     #                     "sensorID": {"S": "80e1279db15a"},
#     #                     "skin_contact": {"N": "0"},
#     #                     "manual_data_hr": {"N": "67"},
#     #                     "battery_chest": {"N": "100"},
#     #                     "datetime_other_weight": {"S": "2025-08-19 07:29:29"},
#     #                     "other_rr": {"N": "15"},
#     #                     "dateTime_chest": {"S": "2025-08-25 09:16:19"},
#     #                 },
#     #                 "SequenceNumber": "920634600001541973451497662",
#     #                 "SizeBytes": 4086,
#     #                 "StreamViewType": "NEW_AND_OLD_IMAGES",
#     #             },
#     #             "eventSourceARN": "arn:aws:dynamodb:ap-southeast-1:838226556309:table/respiree-metric-minutes-cache-mj7rfl8r0p/stream/2025-02-14T12:56:37.400",
#     #         }
#     #     ]
#     # }



#     event = {
#         "Records": [
#             {
#                 "eventID": "57a6aabd460be418b608daa9d140d827",
#                 "eventName": "MODIFY",
#                 "eventVersion": "1.1",
#                 "eventSource": "aws:dynamodb",
#                 "awsRegion": "ap-southeast-1",
#                 "dynamodb": {
#                     "ApproximateCreationDateTime": 1756299269.0,
#                     "Keys": {"userId": {"S": "2082"}},
#                     "NewImage": {
#                         "datetime_manual_data_rr": {"S": "2025-08-10 10:07:00"},
#                         "external_bp_sys": {"N": "130"},
#                         "other_weight": {"N": "56"},
#                         "dashboardMode": {"S": "HR"},
#                         "datetime_other_body_temperature": {"S": "2025-08-19 07:29:29"},
#                         "HR": {"N": "46"},
#                         "datetime_manual_data_weight": {"S": "2025-08-10 10:07:00"},
#                         "dateTimeServerReceived": {"S": "2025-08-27 12:54:27"},
#                         "last_sync_chest": {"S": "2025-08-25 09:16:25"},
#                         "manual_data_body_temp": {"N": "36.5"},
#                         "dateTime_latest_valid_chest": {"S": "2025-08-01 08:08:45"},
#                         "other_blood_sugar": {"N": "4.5"},
#                         "datetime_manual_data_spo2": {"S": "2025-08-10 10:07:00"},
#                         "other_datetime_data_collected": {"S": "2025-08-18T10:07:00"},
#                         "datetime_other_blood_sugar": {"S": "2025-08-19 07:29:29"},
#                         "datetime_manual_data_blood_sugar": {"S": "2025-08-10 10:07:00"},
#                         "datetime_external_bp_dia": {"S": "2025-08-12 03:24:13"},
#                         "last_sync": {"S": "2025-08-27 12:54:24"},
#                         "skin_contact_chest": {"N": "0"},
#                         "SpO2": {"N": "98"},
#                         "datetime_external_bp_sys": {"S": "2025-08-12 03:24:13"},
#                         "other_hr": {"N": "67"},
#                         "datetime_other_rr": {"S": "2025-08-19 07:29:29"},
#                         "datetime_other_bp_dia": {"S": "2025-08-26 03:32:26"},
#                         "manual_data_spo2": {"N": "98"},
#                         "other_spo2": {"N": "98"},
#                         "external_bp_dia": {"N": "30"},
#                         "other_bp_sys": {"N": "160"},
#                         "manual_data_bp_sys": {"N": "140"},
#                         "skinTemp": {"N": "33"},
#                         "datetime_other_datetime_data_collected": {
#                             "S": "2025-08-19 07:29:29"
#                         },
#                         "datetime_manual_data_bp_dia": {"S": "2025-08-10 10:07:00"},

#                         "RR": {"N": "16"},
#                         "dateTime": {"S": "2025-08-27 12:54:14"},
#                         "other_body_temperature": {"N": "36.5"},
#                         "activity": {"N": "67"},
#                         "datetime_manual_data_body_temp": {"S": "2025-08-10 10:07:00"},
#                         "manual_data_rr": {"N": "15"},
#                         "skin_contact_finger": {"N": "0"},
#                         "datetime_manual_data_hr": {"S": "2025-08-10 10:07:00"},
#                         "battery": {"N": "90"},
#                         "datetime_other_spo2": {"S": "2025-08-19 07:29:29"},
#                         "hardwareMode": {"S": "pulse-oximetry"},
#                         "manual_data_blood_sugar": {"N": "4.5"},
#                         "dateTime_latest_valid_finger": {"S": "2025-08-07 04:19:27"},
#                         "battery_finger": {"N": "90"},
#                         "dateTime_finger": {"S": "2025-08-27 12:54:14"},
#                         "datetime_other_bp_sys": {"S": "2025-08-26 03:32:26"},
#                         "manual_data_weight": {"N": "56"},
#                         "other_bp_dia": {"N": "53"},
#                         "datetime_other_hr": {"S": "2025-08-19 07:29:29"},
#                         "last_sync_finger": {"S": "2025-08-27 12:54:24"},
#                         "bodyTemp": {"N": "35"},
#                         "datetime_manual_data_bp_sys": {"S": "2025-08-10 10:07:00"},
#                         "manual_data_bp_dia": {"N": "80"},
#                         "userId": {"S": "2082"},
#                         "sensorID": {"S": "80e1279db15a"},
#                         "skin_contact": {"N": "0"},
#                         "manual_data_hr": {"N": "67"},
#                         "battery_chest": {"N": "100"},
#                         "datetime_other_weight": {"S": "2025-08-19 07:29:29"},
#                         "other_rr": {"N": "15"},
#                         "dateTime_chest": {"S": "2025-08-25 09:16:19"},
#                     },
#                     "OldImage": {
#                         "datetime_manual_data_rr": {"S": "2025-08-10 10:07:00"},
#                         "external_bp_sys": {"N": "130"},
#                         "other_weight": {"N": "56"},
#                         "dashboardMode": {"S": "HR"},
#                         "datetime_other_body_temperature": {"S": "2025-08-19 07:29:29"},
#                         "HR": {"N": "46"},
#                         "datetime_manual_data_weight": {"S": "2025-08-10 10:07:00"},
#                         "dateTimeServerReceived": {"S": "2025-08-27 12:53:55"},
#                         "last_sync_chest": {"S": "2025-08-25 09:16:25"},
#                         "manual_data_body_temp": {"N": "36.5"},
#                         "dateTime_latest_valid_chest": {"S": "2025-08-01 08:08:45"},
#                         "other_blood_sugar": {"N": "4.5"},
#                         "datetime_manual_data_spo2": {"S": "2025-08-10 10:07:00"},
#                         "other_datetime_data_collected": {"S": "2025-08-18T10:07:00"},
#                         "datetime_other_blood_sugar": {"S": "2025-08-19 07:29:29"},
#                         "datetime_manual_data_blood_sugar": {"S": "2025-08-10 10:07:00"},
#                         "datetime_external_bp_dia": {"S": "2025-08-12 03:24:13"},
#                         "last_sync": {"S": "2025-08-27 12:53:51"},
#                         "skin_contact_chest": {"N": "0"},
#                         "SpO2": {"N": "98"},
#                         "datetime_external_bp_sys": {"S": "2025-08-12 03:24:13"},
#                         "other_hr": {"N": "67"},
#                         "datetime_other_rr": {"S": "2025-08-19 07:29:29"},
#                         "datetime_other_bp_dia": {"S": "2025-08-26 03:32:26"},
#                         "manual_data_spo2": {"N": "98"},
#                         "other_spo2": {"N": "98"},
#                         "external_bp_dia": {"N": "30"},
#                         "other_bp_sys": {"N": "160"},
#                         "manual_data_bp_sys": {"N": "140"},
#                         "skinTemp": {"N": "33"},
#                         "datetime_other_datetime_data_collected": {
#                             "S": "2025-08-19 07:29:29"
#                         },
#                         "datetime_manual_data_bp_dia": {"S": "2025-08-10 10:07:00"},

#                         "RR": {"N": "16"},
#                         "dateTime": {"S": "2025-08-27 12:53:44"},
#                         "other_body_temperature": {"N": "36.5"},
#                         "activity": {"N": "67"},
#                         "datetime_manual_data_body_temp": {"S": "2025-08-10 10:07:00"},
#                         "manual_data_rr": {"N": "15"},
#                         "skin_contact_finger": {"N": "0"},
#                         "datetime_manual_data_hr": {"S": "2025-08-10 10:07:00"},
#                         "battery": {"N": "90"},
#                         "datetime_other_spo2": {"S": "2025-08-19 07:29:29"},
#                         "hardwareMode": {"S": "pulse-oximetry"},
#                         "manual_data_blood_sugar": {"N": "4.5"},
#                         "dateTime_latest_valid_finger": {"S": "2025-08-07 04:19:27"},
#                         "battery_finger": {"N": "90"},
#                         "dateTime_finger": {"S": "2025-08-27 12:53:44"},
#                         "datetime_other_bp_sys": {"S": "2025-08-26 03:32:26"},
#                         "manual_data_weight": {"N": "56"},
#                         "other_bp_dia": {"N": "53"},
#                         "datetime_other_hr": {"S": "2025-08-19 07:29:29"},
#                         "last_sync_finger": {"S": "2025-08-27 12:53:51"},
#                         "bodyTemp": {"N": "35"},
#                         "datetime_manual_data_bp_sys": {"S": "2025-08-10 10:07:00"},
#                         "manual_data_bp_dia": {"N": "80"},
#                         "userId": {"S": "2082"},
#                         "sensorID": {"S": "80e1279db15a"},
#                         "skin_contact": {"N": "0"},
#                         "manual_data_hr": {"N": "67"},
#                         "battery_chest": {"N": "100"},
#                         "datetime_other_weight": {"S": "2025-08-19 07:29:29"},
#                         "other_rr": {"N": "15"},
#                         "dateTime_chest": {"S": "2025-08-25 09:16:19"},
#                     },
#                     "SequenceNumber": "920634600001541973451497662",
#                     "SizeBytes": 4086,
#                     "StreamViewType": "NEW_AND_OLD_IMAGES",
#                 },
#                 "eventSourceARN": "arn:aws:dynamodb:ap-southeast-1:838226556309:table/respiree-metric-minutes-cache-mj7rfl8r0p/stream/2025-02-14T12:56:37.400",
#             }
#         ]
#     }



#     event =  {
#         "Records": [
#             {
#                 "eventVersion": "2.1",
#                 "eventSource": "aws:s3",
#                 "awsRegion": "ap-southeast-1",
#                 "eventTime": "2025-10-15T10:39:05.475Z",
#                 "eventName": "ObjectCreated:Put",
#                 "userIdentity": {
#                     "principalId": "AWS:AROA4GKRSGWK5OD7VCQCK:respiree_api_uploadSensorData-mj7rfl8r0p"
#                 },
#                 "requestParameters": {"sourceIPAddress": "13.250.54.11"},
#                 "responseElements": {
#                     "x-amz-request-id": "QP5ZRBA33XS5YRTE",
#                     "x-amz-id-2": "nFBIl3FaT7lcBJSCSeqovez+UMG00KTA5Gh4u6I0dEsR9RCfjMdLSp1C9bib8ptBjEN0v2CC6AOzyRdpBusX48j0kV73lfPT",
#                 },
#                 "s3": {
#                     "s3SchemaVersion": "1.0",
#                     "configurationId": "YjE1YzJjY2QtODMzNy00YjhkLThlOGMtZDc3MzY1NTEyOGUz",
#                     "bucket": {
#                         "name": "respiree-sensor-data-mj7rfl8r0p",
#                         "ownerIdentity": {"principalId": "A12MVSA0YX077"},
#                         "arn": "arn:aws:s3:::respiree-sensor-data-mj7rfl8r0p",
#                     },
#                     "object": {
#                         "key": "raw_data/2189/2189_HR_2025-10-14_09-24-28.txt",
#                         "size": 129524,
#                         "eTag": "10a555fcd03f8a3bdd0e1a7831e05a29",
#                         "sequencer": "0068EF79C96D1E4A0C",
#                     },
#                 },
#             }
#         ]
#     }


#     main_update_cache.lambda_handler(event,None)


# test_list_cache()

