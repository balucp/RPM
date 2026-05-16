import pytest
import botocore.exceptions
import json
import os
import sys
import logging
import boto3
import requests
from boto3.dynamodb.conditions import Key
from pathlib import Path
get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions
sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from configs import secrets
from all_functions.lib_update_cache_incremental import (
    daily_start_stop_timeframe,
    handle_update_daily_cache
)
from tests.unit.utils import (
    delete_record_from_table,
    convert_floats_to_decimals,
    batch_write_items
)
from all_functions.lib_settings import (
    UI_URL_REST_API_BASE,
    table_health_input_name,
    table_metric_daily_cache,
    table_data
)
from all_functions import main_query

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
token = res.json()["access_token"]

# %% DynamoDB table

db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_table_metric_daily_cache = boto3.resource("dynamodb").Table(table_metric_daily_cache)
db_table_data = boto3.resource("dynamodb").Table(table_data)


@pytest.fixture
def sensor_data_setup():
    """
    Setup fixture to populate the database with sensor data.
    """

    user_id = "-2"

    # input data

    data_available = [
        {
            "userId": "-2",
            "dateTime": "2000-01-01 00:00:00",
            "RR": "null",
            "HR": 76.0,
            "SpO2": 93.0,
            "body_temperature": "null",
            "sensor_onskin_status": 1,
            "dashboardMode": "HR",
            "accepted_frame": 25,
            "accepted_frame_ratio": 0.74,
            "accepted_frame_spo2": 34.0,
            "accepted_frame_spo2_ratio": 0.85,
            "battery": 59,
            "skin_temperature": "null",
            "total_frame_spo2": 40.0,
            "val_sd_signal_w_sqa": 2.9534,
            "val_sd_signal_wo_sqa": 2.9359,
        },
        {
            "userId": "-2",
            "dateTime": "2000-01-01 00:00:01",
            "RR": 9.0,
            "HR": "null",
            "SpO2": "null",
            "body_temperature": 35.3,
            "signal_quality_status": "Good",
            "sensor_contact_status": "Good",
            "sensor_onskin_status": 1,
            "dashboardMode": "RR",
            "accepted_frame": 11,
            "accepted_frame_ratio": 0.46,
            "accepted_frame_spo2": "null",
            "accepted_frame_spo2_ratio": "null",
            "battery": 85,
            "skin_temperature": 33.3,
            "total_frame_spo2": "null",
            "val_sd_signal_w_sqa": 11.6829,
            "val_sd_signal_wo_sqa": 15.5731,
        },
        {
            "userId": "-2",
            "dateTime": "2000-01-02 01:00:00",
            "RR": "null",
            "HR": 23.0,
            "SpO2": 100.0,
            "body_temperature": "null",
            "sensor_onskin_status": 1,
            "dashboardMode": "HR",
            "accepted_frame": 25,
            "accepted_frame_ratio": 0.74,
            "accepted_frame_spo2": 34.0,
            "accepted_frame_spo2_ratio": 0.85,
            "battery": 59,
            "skin_temperature": "null",
            "total_frame_spo2": 40.0,
            "val_sd_signal_w_sqa": 2.9534,
            "val_sd_signal_wo_sqa": 2.9359,
        },
        {
            "userId": "-2",
            "dateTime": "2000-01-02 01:00:01",
            "RR": "null",
            "HR": "null",
            "SpO2": "null",
            "body_temperature": 40.2,
            "signal_quality_status": "Good",
            "sensor_contact_status": "Good",
            "sensor_onskin_status": 1,
            "dashboardMode": "RR",
            "accepted_frame": 11,
            "accepted_frame_ratio": 0.46,
            "accepted_frame_spo2": "null",
            "accepted_frame_spo2_ratio": "null",
            "battery": 85,
            "skin_temperature": 33.3,
            "total_frame_spo2": "null",
            "val_sd_signal_w_sqa": 11.6829,
            "val_sd_signal_wo_sqa": 15.5731,
        },
        {
            "userId": "-2",
            "dateTime": "2000-01-03 02:00:00",
            "RR": "null",
            "HR": "null",
            "SpO2": 98.0,
            "body_temperature": "null",
            "sensor_onskin_status": 1,
            "dashboardMode": "HR",
            "accepted_frame": 25,
            "accepted_frame_ratio": 0.74,
            "accepted_frame_spo2": 34.0,
            "accepted_frame_spo2_ratio": 0.85,
            "battery": 59,
            "skin_temperature": "null",
            "total_frame_spo2": 40.0,
            "val_sd_signal_w_sqa": 2.9534,
            "val_sd_signal_wo_sqa": 2.9359,
        },
        {
            "userId": "-2",
            "dateTime": "2000-01-03 02:00:01",
            "RR": 10.0,
            "HR": "null",
            "SpO2": "null",
            "body_temperature": 33.2,
            "signal_quality_status": "Good",
            "sensor_contact_status": "Good",
            "sensor_onskin_status": 1,
            "dashboardMode": "RR",
            "accepted_frame": 11,
            "accepted_frame_ratio": 0.46,
            "accepted_frame_spo2": "null",
            "accepted_frame_spo2_ratio": "null",
            "battery": 85,
            "skin_temperature": 33.3,
            "total_frame_spo2": "null",
            "val_sd_signal_w_sqa": 11.6829,
            "val_sd_signal_wo_sqa": 15.5731,
        },
        {
            "userId": "-2",
            "dateTime": "2000-01-04 03:00:00",
            "RR": "null",
            "HR": 88.0,
            "SpO2": "null",
            "body_temperature": "null",
            "sensor_onskin_status": 1,
            "dashboardMode": "HR",
            "accepted_frame": 25,
            "accepted_frame_ratio": 0.74,
            "accepted_frame_spo2": 34.0,
            "accepted_frame_spo2_ratio": 0.85,
            "battery": 59,
            "skin_temperature": "null",
            "total_frame_spo2": 40.0,
            "val_sd_signal_w_sqa": 2.9534,
            "val_sd_signal_wo_sqa": 2.9359,
        },
        {
            "userId": "-2",
            "dateTime": "2000-01-04 03:00:01",
            "RR": 8.0,
            "HR": "null",
            "SpO2": "null",
            "body_temperature": 38.1,
            "signal_quality_status": "Good",
            "sensor_contact_status": "Good",
            "sensor_onskin_status": 1,
            "dashboardMode": "RR",
            "accepted_frame": 11,
            "accepted_frame_ratio": 0.46,
            "accepted_frame_spo2": "null",
            "accepted_frame_spo2_ratio": "null",
            "battery": 85,
            "skin_temperature": 33.3,
            "total_frame_spo2": "null",
            "val_sd_signal_w_sqa": 11.6829,
            "val_sd_signal_wo_sqa": 15.5731,
        },
        {
            "userId": "-2",
            "dateTime": "2000-01-05 04:00:00",
            "RR": "null",
            "HR": 142.0,
            "SpO2": 85.0,
            "body_temperature": "null",
            "sensor_onskin_status": 1,
            "dashboardMode": "HR",
            "accepted_frame": 25,
            "accepted_frame_ratio": 0.74,
            "accepted_frame_spo2": 34.0,
            "accepted_frame_spo2_ratio": 0.85,
            "battery": 59,
            "skin_temperature": "null",
            "total_frame_spo2": 40.0,
            "val_sd_signal_w_sqa": 2.9534,
            "val_sd_signal_wo_sqa": 2.9359,
        },
        {
            "userId": "-2",
            "dateTime": "2000-01-05 04:00:01",
            "RR": 23.0,
            "HR": "null",
            "SpO2": "null",
            "body_temperature": "null",
            "signal_quality_status": "Good",
            "sensor_contact_status": "Good",
            "sensor_onskin_status": 1,
            "dashboardMode": "RR",
            "accepted_frame": 11,
            "accepted_frame_ratio": 0.46,
            "accepted_frame_spo2": "null",
            "accepted_frame_spo2_ratio": "null",
            "battery": 85,
            "skin_temperature": 33.3,
            "total_frame_spo2": "null",
            "val_sd_signal_w_sqa": 11.6829,
            "val_sd_signal_wo_sqa": 15.5731,
        },
        {
            "userId": "-2",
            "dateTime": "2000-01-06 05:00:00",
            "RR": "null",
            "HR": "null",
            "SpO2": "null",
            "body_temperature": "null",
            "sensor_onskin_status": 1,
            "dashboardMode": "HR",
            "accepted_frame": 25,
            "accepted_frame_ratio": 0.74,
            "accepted_frame_spo2": 34.0,
            "accepted_frame_spo2_ratio": 0.85,
            "battery": 59,
            "skin_temperature": "null",
            "total_frame_spo2": 40.0,
            "val_sd_signal_w_sqa": 2.9534,
            "val_sd_signal_wo_sqa": 2.9359,
        },
        {
            "userId": "-2",
            "dateTime": "2000-01-06 05:00:01",
            "RR": "null",
            "HR": "null",
            "SpO2": "null",
            "body_temperature": "null",
            "signal_quality_status": "Good",
            "sensor_contact_status": "Good",
            "sensor_onskin_status": 1,
            "dashboardMode": "RR",
            "accepted_frame": 11,
            "accepted_frame_ratio": 0.46,
            "accepted_frame_spo2": "null",
            "accepted_frame_spo2_ratio": "null",
            "battery": 85,
            "skin_temperature": 33.3,
            "total_frame_spo2": "null",
            "val_sd_signal_w_sqa": 11.6829,
            "val_sd_signal_wo_sqa": 15.5731,
        },
    ]

    for entry in data_available:
        data = convert_floats_to_decimals([entry])
        batch_write_items(db_table_data, data)

        start_date, stop_date = daily_start_stop_timeframe(
            user_id=user_id, time_utc_str=entry["dateTime"]
        )

        handle_update_daily_cache(
            user_id=user_id,
            start_datetime=start_date,
            stop_datetime=stop_date,
        )
    yield user_id  # Yield the setup data to the test

    """teardown code"""

    for entry in data_available:

        delete_record_from_table(
            table=db_table_data,
            user_id=entry["userId"],
            date_time=entry["dateTime"],
        )

        # delete test record from db_table_metric_daily_cache

        start_date, stop_date = daily_start_stop_timeframe(
            user_id=entry["userId"], time_utc_str=entry["dateTime"]
        )
        db_table_metric_daily_cache.delete_item(
            Key={
                "userId": entry["userId"],
                "dateTimeUpdated": start_date.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )


@pytest.fixture
def health_input_data_setup():
    """
    Setup fixture to populate the database with health input data.
    """
    user_id = "0"

    # input data

    data_available = [
        {
            "user_id": user_id,
            "datetime": "2000-01-01 00:00:01",
            "data_rr": 9,
            "data_body_temp": 35.3,
        },
        {
            "user_id": user_id,
            "datetime": "2000-01-01 00:00:00",
            "data_hr": 76,
            "data_spo2": 93,
        },
        {"user_id": user_id, "datetime": "2000-01-01 01:00:01", "data_body_temp": 40.2},
        {
            "user_id": user_id,
            "datetime": "2000-01-01 01:00:01",
            "data_hr": 23,
            "data_spo2": 100,
        },
        {
            "user_id": user_id,
            "datetime": "2000-01-01 02:00:01",
            "data_rr": 10,
            "data_body_temp": 33.2,
        },
        {
            "user_id": user_id,
            "datetime": "2000-01-01 02:00:00",
            "data_spo2": 98,
        },
    ]

    for entry in data_available:
        data = convert_floats_to_decimals([entry])
        batch_write_items(db_table_health_input, data)

        start_date, stop_date = daily_start_stop_timeframe(
            user_id=user_id, time_utc_str=entry["datetime"]
        )

        handle_update_daily_cache(
            user_id=user_id,
            start_datetime=start_date,
            stop_datetime=stop_date,
        )
    yield user_id  # Yield the setup data to the test

    """teardown code"""

    for entry in data_available:

        db_table_health_input.delete_item(
            Key={"user_id": entry["user_id"], "datetime": entry["datetime"]}
        )

        # delete test record from db_table_metric_daily_cache

        start_date, stop_date = daily_start_stop_timeframe(
            user_id=entry["user_id"], time_utc_str=entry["datetime"]
        )
        db_table_metric_daily_cache.delete_item(
            Key={
                "userId": entry["user_id"],
                "dateTimeUpdated": start_date.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )


class TestQueryListDaily:

    def test_valid_single_id_sensor_data_only_availble(self, sensor_data_setup):
        """
        daily cache based on sensor  data only
        """

        user_id = sensor_data_setup

        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-01-01T16:00:00",
                "resolution": "daily",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        assert (
            user_id in response.keys()
        ), f"input user id ({user_id}) is not in the response"

        user_id = event["queryStringParameters"]["list_of_id"]
        metrics = response[user_id]

        assert metrics["RR"] == 9, "incorrect RR"
        assert metrics["HR"] == 76, "incorrect HR"
        assert metrics["SpO2"] == 93, "incorrect SpO2"
        assert metrics["BP_Sys"] == -1, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP_Dia"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"
        assert metrics["EWS"] == 3, "incorrect EWS"

    def test_valid_single_id_health_input_data_only_availble(
        self, health_input_data_setup
    ):
        """
        daily cache based on health input  data only
        """

        user_id = health_input_data_setup

        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-01-01T16:00:00",
                "resolution": "daily",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        assert (
            user_id in response.keys()
        ), f"input user id ({user_id}) is not in the response"

        user_id = event["queryStringParameters"]["list_of_id"]
        metrics = response[user_id]

        assert metrics["RR"] == 10, "incorrect RR"
        assert metrics["HR"] == 50, "incorrect HR"
        assert metrics["SpO2"] == 98, "incorrect SpO2"
        assert metrics["BP_Sys"] == -1, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP_Dia"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"
        assert metrics["EWS"] == 5, "incorrect EWS"


if __name__=="__main__":
   TestQueryListDaily().test_valid_single_id_sensor_data_only_availble() #test list daily cache updated based on sensor data using patient list api
   TestQueryListDaily().test_valid_single_id_health_input_data_only_availble()#test list daily cache updated based on health input data using patient list api