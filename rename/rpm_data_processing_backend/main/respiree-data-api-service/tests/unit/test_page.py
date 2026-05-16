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

import base64
import json


# Encode and decode LastEvaluatedKey for API-safe nextToken
def encode_token(token_dict):
    return base64.urlsafe_b64encode(json.dumps(token_dict).encode()).decode()

def decode_token(token_str):
    return json.loads(base64.urlsafe_b64decode(token_str.encode()).decode())

def query_with_pagination(userid, start_time, end_time, limit=10, next_token=None):
    key_expr = Key('user_id').eq(userid) & Key('datetime').between(
        start_time, end_time
    )

    params = {
        'KeyConditionExpression': key_expr,
        'Limit': limit,
        'ScanIndexForward': False  # Descending order
    }

    if next_token:
        params['ExclusiveStartKey'] = decode_token(next_token)

    response = db_table_health_input.query(**params)
    # print(response)

    items = response.get('Items', [])
    # print(items)
    last_evaluated_key = response.get('LastEvaluatedKey')
    print('last_evaluated_key>>>',last_evaluated_key)

    return {
        'data': items,
        'count': get_total_count(userid, start_time, end_time),
        'nextToken': encode_token(last_evaluated_key) if last_evaluated_key else None
    }


def get_total_count(userid, start_time, end_time):
    key_expr = Key('user_id').eq(userid) & Key('datetime').between(
        start_time, end_time
    )

    total_count = 0
    last_evaluated_key = None

    while True:
        params = {
            "KeyConditionExpression": key_expr,
            "Select": "COUNT",
        }

        if last_evaluated_key:
            params["ExclusiveStartKey"] = last_evaluated_key

        response = db_table_health_input.query(**params)
        total_count += response.get("Count", 0)

        last_evaluated_key = response.get("LastEvaluatedKey")
        if not last_evaluated_key:
            break

    return total_count


def query_by_page(userid, start_time, end_time, page=1, limit=10):
    key_expr = Key('user_id').eq(userid) & Key('datetime').between(
        start_time, end_time
    )

    last_evaluated_key = None
    result_items = []

    # Iterate through pages to reach the desired page
    for current_page in range(1, page + 1):
        params = {
            "KeyConditionExpression": key_expr,
            "Limit": limit,
            "ScanIndexForward": False  # descending order (latest first)
        }

        if last_evaluated_key:
            params["ExclusiveStartKey"] = last_evaluated_key

        response = db_table_health_input.query(**params)

        last_evaluated_key = response.get("LastEvaluatedKey")
        items = response.get("Items", [])

        # If we're on the target page, return items
        if current_page == page:
            result_items = items
            break

        # If we run out of data before reaching the desired page
        if not last_evaluated_key:
            result_items = []
            break

    return {
        "data": result_items,
        "currentPage": page,
        "hasMore": bool(last_evaluated_key)
    }


userid = '1078'
start = '2025-07-09 08:00:00'
end = '2025-07-09 09:00:00'
page = 4
limit = 2
next_token = None

# data = query_by_page(userid, start, end, page,limit)
# print(data)
# # data = query_with_pagination(userid, start, end, limit, next_token)
# # count = get_total_count(userid, start, end)
# # print('count>>>>>>>>>>>>>>>>>>',count)

# # print(data['count'])
# for d in data['data']:
#     print(d['datetime'])


# userid = '349'
start = '2020-01-01 04:08:00'
end = '2020-03-01 23:24:00'
page = 3
limit = 10
user_list = ['228,']

remaing = limit
page_result = []
for user_id in user_list:
    if len(page_result) < limit:
        data = query_by_page(user_id, start, end, page,limit)

        user_data = data['data']

        for d in user_data:
            print(d['datetime'])
        print('----------------------------------------------------------')
        print('----------------------------------------------------------')
        print('----------------------------------------------------------')

        if len(user_data) == remaing:
            print('AAAAAAAAAAAAaa')
            page_result.extend(user_data)
            remaing = 0
            break;

        elif len(user_data) > remaing:
            print('BBBBBBBBBBBBBBBBB')
            page_result.extend(user_data[0:remaing])
            remaing = 0
            break;
        else:
            print('CCCCCCCCCCCCCCCC')
            page_result.extend(user_data)
            remaing = remaing - len(user_data)

# for d in page_result:
#     print(d['datetime'])









def paginate_data(data, page=1, limit=10):
    total_items = len(data)
    total_pages = (total_items + limit - 1) // limit

    start = (page - 1) * limit
    end = start + limit
    items = data[start:end]

    return {
        "items": items,
        "page": page,
        "limit": limit,
        "total_items": total_items,
        "total_pages": total_pages,
        "has_next": page < total_pages,
        "has_prev": page > 1
    }

def query_by_page(user_list, start_time, end_time):

    user_list = user_list.split(',')

    table = boto3.resource('dynamodb').Table(settings.table_spot_cache)

    queryItems = []

    for user_id in user_list:

        queryResponse = table.query(
            KeyConditionExpression=Key(dbPrimaryKey).eq(user_id),
            ScanIndexForward=False,
        )
        if len(queryResponse['Items']) > 0:
            queryItems.extend(queryResponse['Items'])
        
        while 'LastEvaluatedKey' in queryResponse:
            queryResponse = table.query(
                KeyConditionExpression=Key(dbPrimaryKey).eq(user_id),
                ExclusiveStartKey=queryResponse['LastEvaluatedKey'],
                ScanIndexForward=False,
            )
            queryItems.extend(queryResponse['Items'])

            




        key_expr = Key('user_id').eq(userid) & Key('datetime').between(
            start_time, end_time
        )

    last_evaluated_key = None
    result_items = []

    # Iterate through pages to reach the desired page
    for current_page in range(1, page + 1):
        params = {
            "KeyConditionExpression": key_expr,
            "Limit": limit,
            "ScanIndexForward": False  # descending order (latest first)
        }

        if last_evaluated_key:
            params["ExclusiveStartKey"] = last_evaluated_key

        response = db_table_health_input.query(**params)

        last_evaluated_key = response.get("LastEvaluatedKey")
        items = response.get("Items", [])

        # If we're on the target page, return items
        if current_page == page:
            result_items = items
            break

        # If we run out of data before reaching the desired page
        if not last_evaluated_key:
            result_items = []
            break

    return {
        "data": result_items,
        "currentPage": page,
        "hasMore": bool(last_evaluated_key)
    }



def paginate_list(data, page=1, limit=10):
    total_items = len(data)
    total_pages = (total_items + limit - 1) // limit

    start = (page - 1) * limit
    end = start + limit
    items = data[start:end]

    return {
        "items": items,
        "page": page,
        "limit": limit,
        "total_items": total_items,
        "total_pages": total_pages,
        "has_next": page < total_pages,
        "has_prev": page > 1
    }

def handle_query_vital_readings(user_list, start_datetime, end_datetime, page, limit):
    try:
        table = boto3.resource('dynamodb').Table(settings.table_spot_cache)
        user_list = user_list.split(',')
        readings = []
        output_response = {'data' : [],'totalCount' :0}

        for user_id in user_list:

            queryItems = []

            key_condition_expression = Key("userId").eq(str(user_id)) & Key(
                "dateTime"
            ).between(start_datetime, end_datetime)

            projection_expression = "timestamp, hr, rr", "rr_dc", "rr_td" "spo2", "activity", "skin_temperature", "chest_signal_quality", "finger_signal_quality", "finger_skin_contact", "chest_skin_contact", "patient_id", "sensor_battery", "sensor_name", "gateway_name"

           queryResponse = table.query(
                KeyConditionExpression=key_condition_expression,
                ProjectionExpression=projection_expression,
            )
            if len(queryResponse['Items']) > 0:
                queryItems.extend(queryResponse['Items'])
            
            while 'LastEvaluatedKey' in queryResponse:
                queryResponse = table.query(
                    KeyConditionExpression=key_condition_expression,
                    ProjectionExpression=projection_expression,
                    ExclusiveStartKey=queryResponse['LastEvaluatedKey'],
                )
                queryItems.extend(queryResponse['Items'])   

            readings.extend(queryItems)

        if len(readings) > 0:
            readings.sort(key=lambda x: x['dateTime'], reverse=True)

        paginated_result = paginate_list(readings, page, limit)
        page_data = paginated_result['items']
        output_response['totalCount'] = len(readings)

        if len(page_data) > 0:

            for data in page_data:
                data_dict  = {
                    'timestamp' : data['timestamp'],
                    'patient_id' : data['patient_id'],
                    'readings' : {
                        'rr' : val_nan if 'rr' not in data else data['rr'],
                        'hr' : val_nan if 'hr' not in data else data['hr'],
                        'spo2' : val_nan if 'spo2' not in data else data['spo2'],
                        'rr_dc' : val_nan if 'rr_dc' not in data else data['rr_dc'],
                        'rr_td' : val_nan if 'rr_td' not in data else data['rr_td'],
                        'skin_temperature' : val_nan if 'skin_temperature' not in data else data['skin_temperature'],
                        'activity' : val_nan if 'activity' not in data else data['activity'],
                        'chest_signal_quality' : val_nan if 'chest_signal_quality' not in data else data['chest_signal_quality'],
                        'finger_signal_quality' : val_nan if 'finger_signal_quality' not in data else data['finger_signal_quality'],
                        'finger_skin_contact' : val_nan if 'finger_skin_contact' not in data else data['finger_skin_contact'],
                        'chest_skin_contact' : val_nan if 'chest_skin_contact' not in data else data['chest_skin_contact'],
                        'risk_probability' : val_nan
                    },
                    'device' : {
                        'sensor_name' : val_nan if 'sensor_name' not in data else data['sensor_name'],
                        'gateway_name' : val_nan if 'gateway_name' not in data else data['gateway_name'],
                        'sensor_battery' : val_nan if 'sensor_battery' not in data else data['sensor_battery']
                    },
                }
                output_response['data'].append(data_dict)



    except Exception as e:
        raise e










                        data_dict['timestamp'] =  data['dateTime']
                data_dict['readings']['rr'] =  data['RR']
                data_dict['readings']['hr'] =  data['HR']
                data_dict['readings']['spo2'] =  data['SpO2']
                data_dict['readings']['rr_dc'] =  data['RR_DC']
                data_dict['readings']['rr_td'] =  data['RR_TD']

                data_dict['readings']['skin_temperature'] =  data['skin_temperature']
                data_dict['readings']['activity'] =  data['activity']
                data_dict['readings']['chest_signal_quality'] =  data['activity']

                data_dict['readings']['finger_signal_quality'] =  data['activity']
                data_dict['readings']['finger_skin_contact'] =  data['activity']
                data_dict['readings']['chest_skin_contact'] =  data['activity']
                data_dict['readings']['risk_probability'] =  val_nan

            projection_expression = "timestamp, hr, rr", "rr_dc", "rr_td" "spo2", "activity", "skin_temperature", "chest_signal_quality", "finger_signal_quality", "finger_skin_contact", "chest_skin_contact", "patient_id", "sensor_battery", "sensor_name", "gateway_name"


            output_response['history']['HR'] = [val_nan if not 'HR' in x or x['HR'] == 'nan' or x['dashboardMode'] != 'HR' else float(x['HR']) for x in queryItems]
            output_response['history']['RR'] = [val_nan if not 'RR' in x or x['RR'] == 'nan' or x['dashboardMode'] != 'RR' else float(x['RR']) for x in queryItems]
            output_response['history']['RR_TD'] = [val_nan if not 'RR_TD' in x or x['RR_TD'] == 'nan' or x['dashboardMode'] != 'RR' else float(x['RR_TD'])  for x in queryItems]
            output_response['history']['SpO2'] = [val_nan if 'SpO2' not  in x or  x['SpO2'] == None   or x['SpO2'] == 'nan' or x['dashboardMode'] != 'HR' else float(x['SpO2']) for x in queryItems]
            # output_response['history']['SpO2'] = [val_nan if not 'SpO2' in x or x['SpO2'] == 'nan' or x['dashboardMode'] != 'HR' else float(x['SpO2']) for x in queryItems]
            output_response['history']['body_temperature'] = [val_nan if not 'body_temperature' in x or x['body_temperature'] == 'nan' or x['dashboardMode'] != 'RR' else float(x['body_temperature']) for x in queryItems]
            output_response['history']['skin_temperature'] = [val_nan if not 'skin_temperature' in x or x['skin_temperature'] == 'nan' or x['dashboardMode'] != 'RR' else float(x['skin_temperature']) for x in queryItems]
            output_response['history']['mode'] = [x['dashboardMode'] for x in queryItems]
            output_response['history']['battery'] = [int(x['battery']) for x in queryItems]
            output_response['history']['signal_quality_status'] = [x['signal_quality_status'] if 'signal_quality_status' in x else val_nan for x in queryItems]
            output_response['history']['RR_sd'] = [val_nan if not 'RR_sd' in x or x['RR_sd'] == 'nan' or x['dashboardMode'] != 'RR' else float(x['RR_sd']) for x in queryItems]
            output_response['history']['HR_sd'] = [val_nan if not 'HR_sd' in x or x['HR_sd'] == 'nan' or x['dashboardMode'] != 'HR' else float(x['HR_sd']) for x in queryItems]
            # output_response['history']['SpO2_sd'] = [val_nan if not 'SpO2_sd' in x or x['SpO2_sd'] == 'nan' or x['dashboardMode'] != 'HR' else float(x['SpO2_sd']) for x in queryItems]
            output_response['history']['SpO2_sd'] = [val_nan if 'SpO2_sd' not  in x or  x['SpO2_sd'] == None   or x['SpO2_sd'] == 'nan' or x['dashboardMode'] != 'HR' else float(x['SpO2_sd']) for x in queryItems]

            skin_contact = []
            for x in queryItems:
                if not 'sensor_onskin_status' in x:
                    skin_contact.append(val_nan)
                elif int(x['sensor_onskin_status']) == -1:
                    skin_contact.append(val_nan)
                elif int(x['sensor_onskin_status']) == 0:
                    skin_contact.append('Bad')
                else: #TODO: should this be elif int(x['sensor_onskin_status']) == 1: ?
                    if x['dashboardMode'] == 'RR':
                        skin_contact.append('Chest')
                    elif x['dashboardMode'] == 'HR':
                        skin_contact.append('Finger')
            output_response['history']['skin_contact'] = skin_contact

        


        