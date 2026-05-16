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
from all_functions import main_upload_staging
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

val_nan = val_replace_NaN


from boto3.dynamodb.conditions import Key


def test_insert1():

    sensor_data =     {
                    "userId": "3045",
                    "dateTime": "2025-05-06 07:15:00",
                    "RR": Decimal("15"),
                    "HR": Decimal("80"),
                    "SpO2": Decimal("99"),
                    "skin_temperature": Decimal("36.5"),
                    "body_temperature": Decimal("36.5"),
                    "signal_quality_status": "Moderate",
                    "sensor_contact_status": "Good",
                    "sensor_onskin_status": 1,
                    "dashboardMode": "RR",
                }
    sensor_response = db_table_data.put_item(
        Item=sensor_data
    )
    print(sensor_response)

    mhi_data = {
                "user_id": "3045",
                "datetime": "2025-05-06 07:15:00",
                "datetime_server_received": "2025-05-06 07:15:00",
                "data_body_temp": "36.5",
            }

    mhi_response = db_table_health_input.put_item(
        Item=mhi_data
    )
    print(mhi_response)

    cache_data = {
        "userId": "3045",
        "dateTime": "2025-05-06 07:15:00",
        "dateTimeServerReceived": "2025-05-06 07:15:00",
        "RR": Decimal("15"),
        "HR": Decimal("80"),
        "SpO2": Decimal("99"),
        "skinTemp": Decimal("36.5"),
        "bodyTemp": Decimal("36.5"),
        "skin_contact": Decimal("1"),
        "dashboardMode": "RR",

    }

    cache_table = db_table_metric_minutes_cache
    response = cache_table.put_item(
        Item=cache_data
    )
    print(response)


    assert 1 ==2





def test_insert2():

    sensor_data =     {
                    "userId": "3045",
                    "dateTime": "2025-05-06 09:10:00",
                    "RR": Decimal("9"),
                    "signal_quality_status": "Good",
                    "sensor_contact_status": "Good",
                    "sensor_onskin_status": 1,
                    "dashboardMode": "RR",
                    "skin_temperature": Decimal("32"),
                }
    sensor_response = db_table_data.put_item(
        Item=sensor_data
    )
    print(sensor_response)

    mhi_data = {
                "user_id": "3045",
                "datetime": "2025-05-06 09:10:00",
                "datetime_server_received": "2025-05-06 09:10:00",
                "data_body_temp": "36.5",
            }

    mhi_response = db_table_health_input.put_item(
        Item=mhi_data
    )
    print(mhi_response)


    cache_data = {
        "userId": "3045",
        "dateTime": "2025-05-06 09:10:00",
        "dateTimeServerReceived": "2025-05-06 09:10:00",
        "RR": Decimal("9"),
        "bodyTemp": Decimal("36.5"),
        "skin_contact": Decimal("1"),
        "dashboardMode": "RR",

    }

    cache_table = db_table_metric_minutes_cache
    response = cache_table.put_item(
        Item=cache_data
    )
    print(response)


    assert 1 ==2



def test_insert3():

    sensor_data =     {
                    "userId": "3045",
                    "dateTime": "2025-05-06 09:10:00",
                    "RR": Decimal("9"),
                    "HR": Decimal("55"),
                    "SpO2": Decimal("95"),
                    "skin_temperature": Decimal("36.5"),
                    "body_temperature": Decimal("36.5"),
                    "signal_quality_status": "Good",
                    "sensor_contact_status": "Good",
                    "sensor_onskin_status": 1,
                    "dashboardMode": "RR",
                }
    sensor_response = db_table_data.put_item(
        Item=sensor_data
    )
    print(sensor_response)

    mhi_data = {
                "user_id": "3045",
                "datetime": "2025-05-06 09:10:00",
                "datetime_server_received": "2025-05-06 09:10:00",
                "data_body_temp": "36.5",
            }

    mhi_response = db_table_health_input.put_item(
        Item=mhi_data
    )
    print(mhi_response)

    cache_data = {
        "userId": "3045",
        "dateTime": "2025-05-06 09:10:00",
        "dateTimeServerReceived": "2025-05-06 09:10:00",
        "RR": Decimal("9"),
        "HR": Decimal("55"),
        "SpO2": Decimal("95"),
        "skinTemp": Decimal("36.5"),
        "bodyTemp": Decimal("36.5"),
        "skin_contact": Decimal("1"),
        "dashboardMode": "RR",

    }

    cache_table = db_table_metric_minutes_cache
    response = cache_table.put_item(
        Item=cache_data
    )
    print(response)
    assert 1 ==2




def test_case_4():

    response = main_upload_staging.lambda_handler({}, None)

    assert 1 ==2