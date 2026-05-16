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



print('date from db_table_data******+++++++++++++++++++++++******')

response = db_table_data.query(
    KeyConditionExpression=Key('userId').eq('1700')
)
items = response['Items']
print(items)


print('date from db_table_health_input 17000 *++++++++++++++++++*********')

response = db_table_health_input.query(
    KeyConditionExpression=Key('user_id').eq('1700')
)
items = response['Items']
print(items)


print('date from db_table_metric_minutes_cache***********************************')

response = db_table_metric_minutes_cache.query(
    KeyConditionExpression=Key('userId').eq('1670')
)
items = response['Items']
print(items)

print('data from db_table_metric_hourly_cache***********************************')
response = db_table_metric_hourly_cache.query(
    KeyConditionExpression=Key('userId').eq('1670')
)
items = response['Items']
print(items)


print('date from db_table_metric_hourly_cache_staging***********************************')

response = db_table_metric_hourly_cache_staging.query(
    KeyConditionExpression=Key('userId').eq('1670')
)
items = response['Items']
print(items)


print('date from table_sensor_spot_cache***********************************')

response = table_sensor_spot_cache.query(
    KeyConditionExpression=Key('userId').eq('1670')
)
items = response['Items']
print(items)


print('date from table_processing_in_progress 1670***********************************')

response = db_table_processing_in_progress.query(
    KeyConditionExpression=Key('userid_datasource').eq('1670#sensor')
)
items = response['Items']
print(items)


response = db_table_processing_in_progress.query(
    KeyConditionExpression=Key('userid_datasource').eq('1670#health_input')
)
items = response['Items']
print(items)

# print('date from db_table_metric_hourly_cache_staging***********************************')

# response = db_table_metric_hourly_cache_staging.query(
#     KeyConditionExpression=Key('userId').eq('1648')
# )
# items = response['Items']
# print(items)


# response = db_table_metric_minutes_cache.delete_item(
#     Key={
#         'userId': '3045',
#     }
# )

# response = db_table_metric_hourly_cache.delete_item(
#     Key={
#         'userId': '3045',
#         'dateTimeUpdated': '2025-05-06 09:00:00'
#     }
# )
# response = db_table_metric_hourly_cache_staging.delete_item(
#     Key={
#         'userId': '3045',
#         'dateTimeUpdated': '2025-05-06 09:00:00'
#     }
# )
# response = db_table_data.delete_item(
#     Key={
#         'userId': '3045',
#         'dateTime': '2025-05-06 09:10:00'
#     }
# )
# response = db_table_health_input.delete_item(
#     Key={
#         'user_id': '3045',
#         'datetime': '2025-05-06 09:10:00'
#     }
# )


print('date from db_table_data***********************************')

# response = db_table_data.query(
#     KeyConditionExpression=Key('userId').eq('1863')
# )
# # response = db_table_data.query(
# #     KeyConditionExpression=Key('userId').eq('1863'),
# #     FilterExpression=Attr('datetime').between(str('2025-05-05 06:00:31'), str('2025-05-10 06:00:31'))
# # )
# items = response['Items']
# for x in items:
#     if 'skin_temperature' in x:
#         print(x['dateTime'],x['dateTimeServerReceived'],x['skin_temperature'])
#     else:
#          print(x['dateTime'],x['dateTimeServerReceived'],'NO SKIN')


# table = boto3.resource('dynamodb').Table(settings.table_spot_cache)

# queryItems = []
# queryResponse = db_table_data.query(
#     KeyConditionExpression=Key('userId').eq('1167'),FilterExpression=Attr('dateTimeServerReceived').between(str('2025-05-07 05:31:14'), str('2025-05-07 05:31:14')),
#     ScanIndexForward=False,
# )
# # response = db_table_data.query(
# #     KeyConditionExpression=Key('userId').eq('1863'),
# #     FilterExpression=Attr('dateTime').between(str('2025-05-06 16:00:00'), str('2025-05-07 16:00:00'))
# # )
# if len(queryResponse['Items']) > 0:
#     queryItems.extend(queryResponse['Items'])

# while 'LastEvaluatedKey' in queryResponse:
#     queryResponse = db_table_data.query(
#         KeyConditionExpression=Key('userId').eq('1167'),FilterExpression=Attr('dateTimeServerReceived').between(str('2025-05-07 05:31:14'), str('2025-05-07 05:31:14')),
#         ExclusiveStartKey=queryResponse['LastEvaluatedKey'],
#         ScanIndexForward=False,
#     )
#     queryItems.extend(queryResponse['Items'])

# for x in queryItems:
#     if 'skin_temperature' in x:
#         print(x['dateTime'],x['dateTimeServerReceived'],x['skin_temperature'])
#     else:
#          print(x['dateTime'],x['dateTimeServerReceived'],'NO SKIN')
#     print(x)
#     print(x.keys())


# dict_keys(['activity_step', 'activity', 'list_sensor_onskin_status_ratio', 'RR', 'accepted_frame_tdomain_ratio', 'SQA', 'dateTime', 'median_list_output_stdev', 'dateTimeGatewaySent', 'hr_chest', 'list_output_stdev', 'RR_sd', 'SQA_index', 'RR_IBI', 'sleep_duration_seconds', 'list_output_skewness', 'userId', 'sensor_onskin_status', 'num_record_error', 'median_list_output_skewness', 'point_awake', 'total_frame', 'aws_request_id_data_sent', 'RR_DC', 'val_sd_signal_wo_sqa', 'point_sleep', 'RR_SQAML_sd', 'sensorID', 'median_list_output_kurtosis', 'list_phase_diff', 'recordServerReceived', 'isGenModeFromDashboard', 'RR_TD', 'RR_SQAML', 'recordCollectedBySensor', 'packetNumber', 'list_output_kurtosis', 'accepted_frame_ratio', 'list_sd_signal_w_sqa', 'accepted_frame', 'list_onskin_status_stdev_ratio', 'signal_quality_status', 'hardwareMode', 'waveletsTransform', 'debug_list_bpm_round', 'total_frame_tdomain', 'median_list_output_peakratio', 'sensor_contact_status', 'accepted_frame_tdomain', 'battery', 'dateTimeSensor', 'RR_tdomain', 'debug_data_length_too_short', 'dashboardMode', 'filepath', 'sensor_onskin_status_stdev', 'dateTimeServerReceived', 'totalPacket', 'aws_request_id_metric', 'bucket', 'RR_hybrid', 'filename', 'debug_list_status', 'dataColName', 'data_is_sent_to_client', 'activity_calories', 'recordReceivedByGateway', 'aws_request_id_upload', 'val_sd_signal_w_sqa', 'list_output_peakratio', 'RR_fdomain', 'RR_fdomain_w_good_sqa'])




# converted_data = {
#     "activity_step": Decimal("0"),
#     "activity": Decimal("0"),
#     "list_sensor_onskin_status_ratio": Decimal("0.29"),
#     "RR": Decimal("24"),
#     "accepted_frame_tdomain_ratio": Decimal("1"),
#     "SQA": Decimal("2"),
#     "dateTime": "2025-05-07 05:30:45",
#     "median_list_output_stdev": Decimal("0.58"),
#     "dateTimeGatewaySent": "2025-05-07 05:31:07",
#     "hr_chest": Decimal("75"),
#     "list_output_stdev": [
#         "0.5474997716894502",
#         "0.6252807369494122",
#         "0.5768700026869138",
#         "0.5213166024595802",
#         "0.5761284578980629",
#         "0.6243997117231878",
#     ],
#     "RR_sd": Decimal("9.18"),
#     "SQA_index": Decimal("0.79"),
#     "RR_IBI": Decimal("3060"),
#     "sleep_duration_seconds": Decimal("120"),
#     "list_output_skewness": [
#         "-0.21976517180804495",
#         "-0.07540211064844252",
#         "-0.004560801086917131",
#         "-0.040350910992679255",
#         "0.03876127478809888",
#         "0.09820268794240528",
#     ],
#     "userId": "883",
#     "sensor_onskin_status": Decimal("1"),
#     "num_record_error": "0",
#     "median_list_output_skewness": Decimal("-0.02"),
#     "point_awake": Decimal("0"),
#     "total_frame": Decimal("83"),
#     "aws_request_id_data_sent": "2b4e91a8-594c-4880-be2b-a89bec7753c6",
#     "RR_DC": Decimal("51"),
#     "val_sd_signal_wo_sqa": Decimal("0.2221"),
#     "point_sleep": Decimal("1300"),
#     "RR_SQAML_sd": Decimal("9.18"),
#     "sensorID": "80e1261cd146",
#     "median_list_output_kurtosis": Decimal("0.44"),
#     "list_phase_diff": [
#         "0.06000902592871468",
#         "1.3640295342219337",
#         "1.816483164675957",
#         "1.9945930206046356",
#         "0.014464269786782781",
#         "0.674985257577527",
#         "0.742997361392084",
#     ],
#     "recordServerReceived": Decimal("2000"),
#     "isGenModeFromDashboard": "false",
#     "RR_TD": Decimal("0.47407407"),
#     "RR_SQAML": Decimal("24"),
#     "recordCollectedBySensor": Decimal("2000"),
#     "packetNumber": "0",
#     "list_output_kurtosis": [
#         "0.9034472630630654",
#         "0.4752685036696662",
#         "0.4033666384873378",
#         "0.6599003093791778",
#         "-0.42932495310143404",
#         "-0.18732810857057203",
#     ],
#     "accepted_frame_ratio": Decimal("0.1"),
#     "list_sd_signal_w_sqa": [
#         "0.2431530540461466",
#         "0.30648989898573004",
#         "0.29668710530396736",
#         "0.295928267499829",
#         "0.30945126338198886",
#         "0.2473964607924046",
#         "0.176390805653022",
#         "0.19837349807229518",
#     ],
#     "accepted_frame": Decimal("8"),
#     "list_onskin_status_stdev_ratio": Decimal("0"),
#     "signal_quality_status": "Good",
#     "hardwareMode": "respiratory-rate",
#     "waveletsTransform": {
#         "maxPeak mean + median": Decimal("75"),
#         "median_peakMean": Decimal("90"),
#         "median_meanMax": Decimal("66"),
#         "median_maxPeak": Decimal("68"),
#         "meanFiltMax mean + median": Decimal("69"),
#         "medianFiltMax mean + median": Decimal("70"),
#         "nthPeak mean + median": Decimal("86"),
#         "median_medianFiltMax": Decimal("68"),
#         "mean_nthPeak": Decimal("85"),
#         "median_nthPeak": Decimal("86"),
#         "median_meanFiltMax": Decimal("69"),
#         "mean of all mean": Decimal("76"),
#         "peakMean mean + median": Decimal("87"),
#         "mean_meanMax": Decimal("66"),
#         "mean_meanFiltMax": Decimal("69"),
#         "mean of all median": Decimal("75"),
#         "mean_medianFiltMax": Decimal("72"),
#         "mean_peakMean": Decimal("83"),
#         "meanMax mean + median": Decimal("66"),
#         "mean_maxPeak": Decimal("81"),
#     },
#     "debug_list_bpm_round": "[15. 15. 15. 15. 15. 15. 15. 15. 15. 15. 14. 14. 14. 14. 14. 14. 14. 14.\n 21. 21. 21. 21. 21. 21. 21. 21. 21. 22. 22. 22. 22. 22. 22. 22. 22. 22.\n 22. 22. 21. 21. 21. 36. 36. 36. 37. 37. 37. 37. 37. 37. 37. 37. 37. 37.\n 37. 37. 37. 37. 37. 37. 37. 13. 13.]",
#     "total_frame_tdomain": Decimal("39"),
#     "median_list_output_peakratio": Decimal("2.31"),
#     "sensor_contact_status": "Poor",
#     "accepted_frame_tdomain": Decimal("39"),
#     "battery": Decimal("80"),
#     "dateTimeSensor": "2025-05-07 05:30:45",
#     "RR_tdomain": Decimal("24"),
#     "debug_data_length_too_short": {
#         "threshold": {
#             "RR": Decimal("1000"),
#             "HR": Decimal("654"),
#             "finger_on_skin_algo": Decimal("754"),
#             "SpO2": Decimal("505"),
#         },
#         "is_shorter_than_threshold": Decimal("0"),
#     },
#     "dashboardMode": "RR",
#     "filepath": "raw_data/1863/1863_RR_2025-05-07_05-31-07.txt",
#     "sensor_onskin_status_stdev": Decimal("0"),
#     "dateTimeServerReceived": "2025-05-07 05:31:14",
#     "totalPacket": Decimal("1"),
#     "aws_request_id_metric": "b93700cc-22e9-4247-8f0b-4905fdad98a5",
#     "bucket": "respiree-sensor-data-mj7rfl8r0p",
#     "RR_hybrid": Decimal("21"),
#     "filename": "1863_RR_2025-05-07_05-31-07.txt",
#     "debug_list_status": "['Moderate' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good'\n 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good'\n 'Good' 'Good' 'Good' 'Good' 'Good' 'Moderate' 'Moderate' 'Good' 'Good'\n 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good'\n 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good'\n 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good' 'Good'\n 'Good' 'Good' 'Good' 'Good']",
#     "dataColName": "{ADDDDDDDDRRRRSSSSXXXYYYZZZTTTMBB,RRRRSSSSXXXYYYZZZ}",
#     "data_is_sent_to_client": False,
#     "activity_calories": Decimal("0"),
#     "recordReceivedByGateway": Decimal("2000"),
#     "aws_request_id_upload": "66f0e922-2420-49c5-9a35-1a927c235be4",
#     "val_sd_signal_w_sqa": Decimal("0.2717"),
#     "list_output_peakratio": [
#         "4.445002019309644",
#         "2.3103651651545056",
#         "1.0424608374603048",
#         "1.1454253481082877",
#         "2.4060304684372396",
#         "1.1112960574051491",
#         "5.662348816923729",
#     ],
#     "RR_fdomain": Decimal("15"),
#     "RR_fdomain_w_good_sqa": Decimal("16"),
# }

# db_table_data.put_item(Item=converted_data)
# table_sensor_spot_cache.put_item(Item=converted_data)


# processdata = {'user_id': '0', 'datetime': '2025-05-21 11:30:00', 'timestamp_server_received': '2025-05-21 11:30:00', 'aws_request_id ': 'random_aws_lambda_id_em31j312jk3b2i1', 'timestamp_daily': '2025-05-21 00:00:00', 'utc_offset  ': '+00:00', 'timestamp_hourly': '2025-05-21 11:00:00', 'data_source': 'sensor'}
# db_table_processing_in_progress.put_item(Item=processdata)


# cache_data = {'datetime_local': '2025-05-21 11:00:00', 'userId': '0', 'dateTimeUpdated': '2025-05-21 11:00:00', 'listtime': '2025-05-21 11:00:00', 'utc_offset': '00:00', 'recordReceivedByGateway_to_duration_hrs_chest': Decimal('0.021233333333333333'), 'recordReceivedByGateway_to_duration_hrs': Decimal('0.021233333333333333')}
# db_table_metric_hourly_cache.put_item(Item=cache_data)
# db_table_metric_hourly_cache_staging.put_item(Item=cache_data)
