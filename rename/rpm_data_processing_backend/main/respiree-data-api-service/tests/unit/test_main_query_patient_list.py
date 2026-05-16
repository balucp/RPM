import json
import os
import sys
from pathlib import Path
import requests
import pytest
import boto3
import pandas as pd

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from boto3.dynamodb.conditions import Key


from all_functions import main_query
from all_functions.lib_settings import (
    UI_URL_REST_API_BASE,
    table_health_input_name,
    table_metric_daily_cache,
    table_metric_hourly_cache,
    table_data,
    table_device_readings

)
from all_functions.lib_common import check_skin_status_sequence
from tests.unit.utils import (
    convert_floats_to_decimals,
    batch_write_items,
    upload_record_to_dynamodb,
    delete_record_from_table,
    read_csv_data,
)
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

token = res.json()["access_token"]

# %% DynamoDB table

db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_table_metric_daily_cache = boto3.resource("dynamodb").Table(table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource("dynamodb").Table(table_metric_hourly_cache)
db_table_sensor = boto3.resource("dynamodb").Table(table_data)
db_table_observations_data = boto3.resource("dynamodb").Table(table_device_readings)


# %% test cases


class TestQueryListMinutes:

    @pytest.fixture(autouse=True)
    def setup(self):

        # setup code
        user_id = "0"

        # input data
        data_available = [
            {
                "user_id": user_id,
                "datetime": "2002-07-08 13:01:50",
                "data_bp_sys": 11,
                "data_bp_dia": 22,
                "data_weight": 33,
                "data_blood_sugar": 4.4,
                "data_rr": 55,
                "data_hr": 66,
                "data_spo2": 77,
                "data_body_temp": 88,
                "datetime_server_received": "2002-07-08 13:01:50",
            },
            {
                "user_id": user_id,
                "datetime": "2002-07-08 13:01:45",
                "data_bp_sys": None,
                "data_bp_dia": None,
                "data_weight": 67,
                "data_blood_sugar": 5.6,
                "data_rr": 32,
                "data_hr": None,
                "data_spo2": None,
                "data_body_temp": None,
                "datetime_server_received": "2002-07-08 13:01:46",
            },
            {
                "user_id": user_id,
                "datetime": "2002-07-08 13:01:44",
                "data_bp_sys": 100,
                "data_bp_dia": 60,
                "data_weight": None,
                "data_blood_sugar": None,
                "data_rr": None,
                "data_hr": 56,
                "data_spo2": 98,
                "data_body_temp": 37.2,
                "datetime_server_received": "2002-07-08 13:01:45",
            },
            {
                "user_id": user_id,
                "datetime": "2002-07-08 13:01:43",
                "data_bp_sys": 101,
                "data_bp_dia": 61,
                "data_weight": None,
                "data_blood_sugar": None,
                "data_rr": 33,
                "data_hr": 56,
                "data_spo2": 97,
                "data_body_temp": 37.3,
                "datetime_server_received": "2002-07-08 13:01:44",
            },
            {
                "user_id": user_id,
                "datetime": "2002-07-08 02:01:50",
                "data_bp_sys": 11,
                "data_bp_dia": 22,
                "data_weight": 33,
                "data_blood_sugar": 4.4,
                "data_rr": 55,
                "data_hr": 66,
                "data_spo2": 77,
                "data_body_temp": 88,
                "datetime_server_received": "2002-07-08 02:01:50",
            },
        ]

        data_unavailable = [
            {
                "user_id": user_id,
                "datetime": "2003-01-01 13:01:45",
                "data_bp_sys": None,
                "data_bp_dia": None,
                "data_weight": None,
                "data_blood_sugar": None,
                "data_rr": None,
                "data_hr": None,
                "data_spo2": None,
                "data_body_temp": None,
                "datetime_server_received": "2003-01-01 13:01:46",
            },
            {
                "user_id": user_id,
                "datetime": "2003-01-01 13:01:44",
                "data_bp_sys": None,
                "data_bp_dia": None,
                "data_weight": None,
                "data_blood_sugar": None,
                "data_rr": None,
                "data_hr": None,
                "data_spo2": None,
                "data_body_temp": None,
                "datetime_server_received": "2003-01-01 13:01:45",
            },
        ]

        data_missing = [
            {
                "user_id": user_id,
                "datetime": "2004-01-01 13:01:45",
                "data_bp_sys": 168,
                "data_bp_dia": 89,
                "datetime_server_received": "2003-01-01 13:01:46",
            },
            {
                "user_id": user_id,
                "datetime": "2004-01-01 13:01:44",
                "data_bp_sys": 170,
                "data_bp_dia": 90,
                "datetime_server_received": "2003-01-01 13:01:45",
            },
        ]

        bp_device_data_available = [
            {
                "pk": f'{user_id}#bp-device',
                "datetime": "2025-07-08 13:01:44",
                "bp_sys": 101,
                "bp_dia": 61,
                "user_id": user_id,
            }
        ]

        emr_observation_list = [
            {
                "pk": f'{user_id}#emr',
                "user_id": user_id,
                "datetime": "2025-08-17 07:01:44",
                "bp_sys": 101,
                "bp_dia": 61,
                "weight": 75,
                "blood_sugar": 110,
                "rr": 55,
                "hr": 66,
                "spo2": 90,
                "body_temperature": 90,
            }
        ]

        data_available = convert_floats_to_decimals(data_available)
        batch_write_items(db_table_health_input, data_available)

        data_unavailable = convert_floats_to_decimals(data_unavailable)
        batch_write_items(db_table_health_input, data_unavailable)

        data_missing = convert_floats_to_decimals(data_missing)
        batch_write_items(db_table_health_input, data_missing)

        bp_device_data_available = convert_floats_to_decimals(bp_device_data_available)
        batch_write_items(db_table_observations_data, bp_device_data_available)

        emr_observation_list = convert_floats_to_decimals(emr_observation_list)
        batch_write_items(db_table_observations_data, emr_observation_list)


        yield

        # teardown code
        with db_table_health_input.batch_writer() as batch:
            for item in data_available:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )

        with db_table_health_input.batch_writer() as batch:
            for item in data_unavailable:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )

        with db_table_health_input.batch_writer() as batch:
            for item in data_missing:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )

        with db_table_observations_data.batch_writer() as batch:
            for item in bp_device_data_available:
                batch.delete_item(
                    Key={"pk": item["pk"], "datetime": item["datetime"]}
                )

        with db_table_observations_data.batch_writer() as batch:
            for item in emr_observation_list:
                batch.delete_item(
                    Key={"pk": item["pk"], "datetime": item["datetime"]}
                )

    def test_valid_single_id_health_input_availble(self):

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2002-07-08T13:01:46",
                "resolution": "minutes",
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

        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["activity"] == -1, "incorrect activity"
        assert metrics["BP_Sys"] == 100, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == 60, "incorrect BP_Dia"
        assert metrics["RR_manual"] == 32, "incorrect RR_manual"
        assert metrics["HR_manual"] == 56, "incorrect HR_manual"
        assert metrics["SpO2_manual"] == 98, "incorrect SpO2_manual"
        assert metrics["body_temp_manual"] == 37.2, "incorrect body_temp_manual"
        assert metrics["weight_manual"] == 67, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == 5.6, "incorrect blood_sugar_manual"
        assert metrics["bp_sys_device"] == -1, "incorrect bp_sys_device"
        assert metrics["bp_dia_device"] == -1, "incorrect bp_dia_device"

    def test_valid_single_id_health_input_is_none(self):

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2003-01-01T13:01:46",
                "resolution": "minutes",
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

        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["activity"] == -1, "incorrect activity"
        assert metrics["BP_Sys"] == -1, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP_Dia"
        assert metrics["RR_manual"] == -1, "incorrect RR_manual"
        assert metrics["HR_manual"] == -1, "incorrect HR_manual"
        assert metrics["SpO2_manual"] == -1, "incorrect SpO2_manual"
        assert metrics["body_temp_manual"] == -1, "incorrect body_temp_manual"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"
        assert metrics["bp_sys_device"] == -1, "incorrect bp_sys_device"
        assert metrics["bp_dia_device"] == -1, "incorrect bp_dia_device"

    def test_valid_single_id_health_input_unavailble(self):

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2004-07-08T13:01:46",
                "resolution": "minutes",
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

        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["activity"] == -1, "incorrect activity"
        assert metrics["BP_Sys"] == -1, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP_Dia"
        assert metrics["RR_manual"] == -1, "incorrect RR_manual"
        assert metrics["HR_manual"] == -1, "incorrect HR_manual"
        assert metrics["SpO2_manual"] == -1, "incorrect SpO2_manual"
        assert metrics["body_temp_manual"] == -1, "incorrect body_temp_manual"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"
        assert metrics["bp_sys_device"] == -1, "incorrect bp_sys_device"
        assert metrics["bp_dia_device"] == -1, "incorrect bp_dia_device"

    def test_valid_multiple_id(self):
        list_id = "0,1,2,3"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": list_id,
                "date_time": "2023-04-03T07:50:59",
                "resolution": "minutes",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        for x in list_id.split(","):
            assert (
                x in response.keys()
            ), f"input user id ({list_id}) is not in the response"

    def test_invalid_single_id_missing_datetime(self):

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "resolution": "minutes",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(UnboundLocalError):
            response = main_query.lambda_handler(event, None)

    def test_invalid_multiple_id_missing_datetime(self):
        list_id = "0,1,2,3"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": list_id,
                "resolution": "minutes",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(UnboundLocalError):
            response = main_query.lambda_handler(event, None)

    def test_valid_sequence_on_skin(self):

        user_id = "-1"
        event = [
            {
                "userId": user_id,
                "dateTime": "2024-05-10 08:03:01",
                "dashboardMode": "RR",
                "RR": 10,
                "sensor_onskin_status": 0,
            },
            {
                "userId": user_id,
                "dateTime": "2024-05-10 08:03:02",
                "dashboardMode": "RR",
                "RR": 11,
                "sensor_onskin_status": 0,
            },
            {
                "userId": user_id,
                "dateTime": "2024-05-10 08:03:02",
                "dashboardMode": "RR",
                "RR": 12,
                "sensor_onskin_status": 0,
            },
            {
                "userId": user_id,
                "dateTime": "2024-05-10 08:03:02",
                "dashboardMode": "RR",
                "RR": 13,
                "sensor_onskin_status": 0,
            },
        ]

        assert check_skin_status_sequence(event, 4) == 0, "expected result is 0"

        event[0]["sensor_onskin_status"] = 1
        assert check_skin_status_sequence(event, 4) == 0, "expected result is 0"

    def test_edge_case_single_id_health_input_column_missing(self):
        # not all health input fields are available

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2004-01-01T13:01:50",
                "resolution": "minutes",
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

        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["activity"] == -1, "incorrect activity"
        assert metrics["BP_Sys"] == 168, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == 89, "incorrect BP_Dia"
        assert metrics["RR_manual"] == -1, "incorrect RR_manual"
        assert metrics["HR_manual"] == -1, "incorrect HR_manual"
        assert metrics["SpO2_manual"] == -1, "incorrect SpO2_manual"
        assert metrics["body_temp_manual"] == -1, "incorrect body_temp_manual"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"
        assert metrics["bp_sys_device"] == -1, "incorrect bp_sys_device"
        assert metrics["bp_dia_device"] == -1, "incorrect bp_dia_device"

    def test_valid_single_id_bp_device_data_availble(self):

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2025-07-08T13:03:55",
                "resolution": "minutes",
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

        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["activity"] == -1, "incorrect activity"
        assert metrics["BP_Sys"] == -1, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP_Dia"
        assert metrics["RR_manual"] == -1, "incorrect RR_manual"
        assert metrics["HR_manual"] == -1, "incorrect HR_manual"
        assert metrics["SpO2_manual"] == -1, "incorrect SpO2_manual"
        assert metrics["body_temp_manual"] == -1, "incorrect body_temp_manual"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"
        assert metrics["bp_sys_device"] == 101, "incorrect bp_sys_device"
        assert metrics["bp_dia_device"] == 61, "incorrect bp_dia_device"

    def test_valid_single_id_emr_observations_availble(self):

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2025-08-17T10:00:00",
                "resolution": "minutes",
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

        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["activity"] == -1, "incorrect activity"
        assert metrics["BP_Sys"] == -1, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP_Dia"
        assert metrics["RR_manual"] == -1, "incorrect RR_manual"
        assert metrics["HR_manual"] == -1, "incorrect HR_manual"
        assert metrics["SpO2_manual"] == -1, "incorrect SpO2_manual"
        assert metrics["body_temp_manual"] == -1, "incorrect body_temp_manual"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"
        assert metrics["RR_emr"] == 55, "incorrect RR_emr"
        assert metrics["HR_emr"] == 66, "incorrect HR_emr"
        assert metrics["SpO2_emr"] == 90, "incorrect SpO2_emr"
        assert metrics["BP_Sys_emr"] == 101, "incorrect BP_Sys_emr"
        assert metrics["BP_Dia_emr"] == 61, "incorrect BP_Dia_emr"
        assert metrics["body_temp_emr"] == 90, "incorrect body_temp_emr"
        assert metrics["weight_emr"] == 75, "incorrect weight_emr"
        assert metrics["blood_sugar_emr"] == 110, "incorrect blood_sugar_emr"


class TestQueryListDaily:

    @pytest.fixture(autouse=True)
    def setup(self):

        # setup code
        user_id = "0"

        # input data
        data_available = [
            {
                "userId": user_id,
                "dateTimeUpdated": "2000-12-01 00:00:00",
                "BP_Sys": 101,
                "BP_Dia": 61,
                "weight": 67,
                "blood_sugar": 5.6,
                "RR": 33,
                "HR": 56,
                "SpO2": 97,
                "body_temperature": 37.3,
                "NEWS": 4,
                "activity": 10,
            },
            {
                "userId": user_id,
                "dateTimeUpdated": "2000-12-02 00:00:00",
                "BP_Sys": 100,
                "BP_Dia": 60,
                "weight": 66,
                "blood_sugar": 4.6,
                "RR": 32,
                "HR": 55,
                "SpO2": 96,
                "body_temperature": 36.3,
                "NEWS": 5,
                "activity": 20,
            },
            {
                "userId": user_id,
                "dateTimeUpdated": "2000-12-03 00:00:00",
                "BP_Sys": 102,
                "BP_Dia": 62,
                "weight": 68,
                "blood_sugar": 6.6,
                "RR": 34,
                "HR": 58,
                "SpO2": 98,
                "body_temperature": 38.3,
                "NEWS": 5,
                "activity": 30,
            },
            {
                "userId": user_id,
                "dateTimeUpdated": "2000-12-05 00:00:00",
                "RR": 34,
                "HR": 58,
                "SpO2": 98,
                "body_temperature": 38.3,
                "activity": 40,
            },
            {
                "userId": user_id,
                "dateTimeUpdated": "2000-12-06 00:00:00",
                "BP_Sys": 102,
                "BP_Dia": 62,
                "weight": 68,
                "blood_sugar": 6.6,
            },
            {
                "userId": user_id,
                "dateTimeUpdated": "2000-12-20 00:00:00",
                "RR": 34,
                "HR": 58,
                "SpO2": 98,
                "body_temperature": 38.3,
                "activity": 40,
            },
            {
                "userId": user_id,
                "dateTimeUpdated": "2000-12-28 00:00:00",
            },
            {
                "userId": user_id,
                "dateTimeUpdated": "2000-12-29 00:00:00",
                "BP_Sys": 102,
                "BP_Dia": 62,
                "weight": 68,
                "blood_sugar": 6.6,
            },
            {
                "userId": user_id,
                "dateTimeUpdated": "2000-12-30 00:00:00",
            },
        ]

        data_available = convert_floats_to_decimals(data_available)
        batch_write_items(db_table_metric_daily_cache, data_available)

        yield

        # teardown code
        with db_table_metric_daily_cache.batch_writer() as batch:
            for item in data_available:
                batch.delete_item(
                    Key={
                        "userId": item["userId"],
                        "dateTimeUpdated": item["dateTimeUpdated"],
                    }
                )

    def test_valid_single_id_all_input_availble(self):

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-12-01T10:00:00",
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

        assert metrics["RR"] == 33, "incorrect RR"
        assert metrics["HR"] == 56, "incorrect HR"
        assert metrics["SpO2"] == 97, "incorrect SpO2"
        assert metrics["body_temperature"] == 37.3, "incorrect body_temperature"
        assert metrics["BP_Sys"] == 101, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == 61, "incorrect BP_Dia"
        assert metrics["weight_manual"] == 67, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == 5.6, "incorrect blood_sugar_manual"
        assert metrics["EWS"] == 4, "incorrect EWS"
        assert metrics["activity"] == 10, "incorrect activity"

    def test_valid_single_id_all_input_unavailble(self):
        '''test case when   no data on single day  during time peroid (7 days)'''

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-12-04T16:00:00",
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

        assert metrics["RR"] == 34, "incorrect RR"
        assert metrics["HR"] == 58, "incorrect HR"
        assert metrics["SpO2"] == 98, "incorrect SpO2"
        assert metrics["body_temperature"] == 38.3, "incorrect body_temperature"
        assert metrics["BP_Sys"] == 102, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == 62, "incorrect BP_Dia"
        assert metrics["weight_manual"] == 68, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == 6.6, "incorrect blood_sugar_manual"
        assert metrics["activity"] == 30, "incorrect activity"

    def test_valid_single_id_all_input_unavailble_in_duration(self):
        '''test case when   no data are availble for time peroid (7 days)'''

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-12-16T16:00:00",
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

        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["body_temperature"] == -1, "incorrect body_temperature"
        assert metrics["BP_Sys"] == -1, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP_Dia"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"
        assert metrics["activity"] == -1, "incorrect activity"

    def test_valid_multiple_id(self):
        list_id = "0,1,2,3"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": list_id,
                "date_time": "2023-04-03T07:50:59",
                "resolution": "daily",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        for x in list_id.split(","):
            assert (
                x in response.keys()
            ), f"input user id ({list_id}) is not in the response"

    def test_invalid_single_id_missing_datetime(self):

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "resolution": "daily",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(UnboundLocalError):
            response = main_query.lambda_handler(event, None)

    def test_invalid_multiple_id_missing_datetime(self):
        list_id = "0,1,2,3"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": list_id,
                "resolution": "daily",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(UnboundLocalError):
            response = main_query.lambda_handler(event, None)

    def test_valid_single_id_sensor_data_only_availble(self):
        """
        daily cache based on sensor data
        """
        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-12-20T16:00:00",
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

        assert metrics["RR"] == 34, "incorrect RR"
        assert metrics["HR"] == 58, "incorrect HR"
        assert metrics["SpO2"] == 98, "incorrect SpO2"
        assert metrics["body_temperature"] == 38.3, "incorrect body_temperature"
        assert metrics["BP_Sys"] == -1, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP_Dia"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"
        assert metrics["EWS"] == -1, "incorrect EWS"
        assert metrics["activity"] == 40, "incorrect activity"

    def test_valid_single_id_health_input_data_only_availble(self):
        """
        daily cache based on health input  data
        """
        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-12-29T16:00:00",
                "resolution": "daily",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        assert (
            user_id in response.keys()
        ), f"input user id ({user_id}) is not in the response"

        metrics = response[user_id]

        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["body_temperature"] == -1, "incorrect body_temperature"
        assert metrics["BP_Sys"] == 102, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == 62, "incorrect BP_Dia"
        assert metrics["weight_manual"] == 68, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == 6.6, "incorrect blood_sugar_manual"
        assert metrics["EWS"] == -1, "incorrect EWS"
        assert metrics["activity"] == -1, "incorrect activity"


class TestQueryListHourly:

    @pytest.fixture(autouse=True)
    def setup(self):

        # setup code
        user_id = "0"

        # input data
        data_available = [
        {
            "userId": user_id,
            "dateTimeUpdated": "2000-12-01 00:00:00",
            "BP_Sys": 101,
            "BP_Dia": 61,
            "weight": 67,
            "blood_sugar": 5.6,
            "RR": 33,
            "HR": 56,
            "SpO2": 97,
            "body_temperature": 37.3,            
            "activity": 10,           
        },
        {
            "userId": user_id,
            "dateTimeUpdated": "2000-12-01 01:00:00",
            "BP_Sys": 100,
            "BP_Dia": 60,
            "weight": 66,
            "blood_sugar": 4.6,
            "RR": 32,
            "HR": 55,
            "SpO2": 96,
            "body_temperature": 36.3,
            "activity": 20,                      
        },
        {
            "userId": user_id,
            "dateTimeUpdated": "2000-12-01 02:00:00",
            "BP_Sys": 102,
            "BP_Dia": 62,
            "weight": 68,
            "blood_sugar": 6.6,
            "RR": 34,
            "HR": 58,
            "SpO2": 98,
            "body_temperature": 38.3,
            "activity": 30,          
        },
        {
            "userId": user_id,
            "dateTimeUpdated": "2000-12-02 16:00:00",
            "RR": 34,
            "HR": 58,
            "SpO2": 98,
            "body_temperature": 38.3,
            "activity": 40,
        },
        {
            "userId": user_id,
            "dateTimeUpdated": "2000-12-04 19:00:00",
        },
        {
            "userId": user_id,
            "dateTimeUpdated": "2000-12-04 20:00:00",
            "BP_Sys": 102,
            "BP_Dia": 62,
            "weight": 68,
            "blood_sugar": 6.6,
        },
        {
            "userId": user_id,
            "dateTimeUpdated": "2000-12-04 21:00:00",
        },
        ]

        data_available = convert_floats_to_decimals(data_available)
        batch_write_items(db_table_metric_hourly_cache, data_available)

        yield

        # teardown code
        with db_table_metric_hourly_cache.batch_writer() as batch:
            for item in data_available:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTimeUpdated": item["dateTimeUpdated"]}
                )

    def test_valid_single_id_health_input_availble(self):

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-12-01T00:00:00",
                "resolution": "hourly",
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


        assert metrics["RR"] == 33, "incorrect RR"
        assert metrics["HR"] == 56, "incorrect HR"
        assert metrics["SpO2"] == 97, "incorrect SpO2"
        assert metrics["activity"] == 10, "incorrect activity"
        assert metrics["BP_Sys"] == 101, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == 61, "incorrect BP_Dia"
        assert metrics["body_temperature"] == 37.3, "incorrect body_temperature"
        assert metrics["weight_manual"] == 67, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == 5.6, "incorrect blood_sugar_manual"

    def test_valid_single_id_all_input_unavailble(self):
        '''test case when   no data  available on single hour  during time peroid (24 hours)'''

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-12-01T16:00:00",
                "resolution": "hourly",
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

        assert metrics["RR"] == 34, "incorrect RR"
        assert metrics["HR"] == 58, "incorrect HR"
        assert metrics["SpO2"] == 98, "incorrect SpO2"
        assert metrics["activity"] == 30, "incorrect activity"
        assert metrics["BP_Sys"] == 102, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == 62, "incorrect BP_Dia"
        assert metrics["body_temperature"] == 38.3, "incorrect body_temperature"
        assert metrics["weight_manual"] == 68, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == 6.6, "incorrect blood_sugar_manual"

    def test_valid_single_id_all_input_unavailble_in_duration(self):
        '''test case when   no data are availble for time peroid (24 hours)'''

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-12-03T20:00:00",
                "resolution": "hourly",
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

        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["activity"] == -1, "incorrect activity"
        assert metrics["BP_Sys"] == -1, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP_Dia"
        assert metrics["body_temperature"] == -1, "incorrect body_temperature"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"

    def test_valid_single_id_health_input_unavailble(self):

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-12-04T16:00:00",
                "resolution": "hourly",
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

        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["activity"] == -1, "incorrect activity"
        assert metrics["BP_Sys"] == -1, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP_Dia"
        assert metrics["body_temperature"] == -1, "incorrect body_temperature"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"

    def test_valid_multiple_id(self):
        list_id = "0,1,2,3"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": list_id,
                "date_time": "2023-04-03T07:50:59",
                "resolution": "hourly",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        for x in list_id.split(","):
            assert (
                x in response.keys()
            ), f"input user id ({list_id}) is not in the response"

    def test_invalid_single_id_missing_datetime(self):

        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "resolution": "hourly",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(UnboundLocalError):
            response = main_query.lambda_handler(event, None)

    def test_invalid_multiple_id_missing_datetime(self):
        list_id = "0,1,2,3"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": list_id,
                "resolution": "hourly",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(UnboundLocalError):
            response = main_query.lambda_handler(event, None)

    def test_valid_single_id_sensor_data_only_availble(self):
        """
        hourly cache based on sensor data
        """
        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-12-02T16:00:00",
                "resolution": "hourly",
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

        assert metrics["RR"] == 34, "incorrect RR"
        assert metrics["HR"] == 58, "incorrect HR"
        assert metrics["SpO2"] == 98, "incorrect SpO2"
        assert metrics["body_temperature"] == 38.3, "incorrect body_temperature"
        assert metrics["BP_Sys"] == -1, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP_Dia"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"
        assert metrics["EWS"] == -1, "incorrect EWS"
        assert metrics["activity"] == 40, "incorrect activity"

    def test_valid_single_id_health_input_data_only_availble(self):
        """
        hourly cache based on health input  data
        """
        user_id = "0"
        event = {
            "path": "/dev/query/list",
            "queryStringParameters": {
                "list_of_id": user_id,
                "date_time": "2000-12-04T20:00:00",
                "resolution": "hourly",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        assert (
            user_id in response.keys()
        ), f"input user id ({user_id}) is not in the response"

        metrics = response[user_id]

        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["body_temperature"] == -1, "incorrect body_temperature"
        assert metrics["BP_Sys"] == 102, "incorrect BP_Sys"
        assert metrics["BP_Dia"] == 62, "incorrect BP_Dia"
        assert metrics["weight_manual"] == 68, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == 6.6, "incorrect blood_sugar_manual"
        assert metrics["EWS"] == -1, "incorrect EWS"
        assert metrics["activity"] == -1, "incorrect activity"


if __name__ == "__main__":
    TestQueryListMinutes().test_valid_single_id_health_input_availble()
    TestQueryListMinutes().test_valid_single_id_health_input_is_none()
    TestQueryListMinutes().test_valid_single_id_health_input_unavailble()
    TestQueryListMinutes().test_valid_multiple_id()
    TestQueryListMinutes().test_invalid_single_id_missing_datetime()
    TestQueryListMinutes().test_invalid_multiple_id_missing_datetime()
    TestQueryListMinutes().test_valid_sequence_on_skin()
    TestQueryListMinutes().test_edge_case_single_id_health_input_column_missing()
    TestQueryListMinutes().test_valid_single_id_bp_device_data_availble()
    TestQueryListMinutes().test_valid_single_id_emr_observations_availble()
    
    TestQueryListDaily().test_valid_single_id_all_input_availble()
    TestQueryListDaily().test_valid_single_id_all_input_unavailble()
    TestQueryListDaily().test_valid_single_id_all_input_unavailble_in_duration()
    TestQueryListDaily().test_valid_multiple_id()
    TestQueryListDaily().test_invalid_single_id_missing_datetime()
    TestQueryListDaily().test_invalid_multiple_id_missing_datetime()
    TestQueryListDaily().test_valid_single_id_sensor_data_only_availble()
    TestQueryListDaily().test_valid_single_id_health_input_data_only_availble()

    TestQueryListHourly().test_valid_single_id_health_input_availble()
    TestQueryListHourly().test_valid_single_id_all_input_unavailble()
    TestQueryListHourly().test_valid_single_id_all_input_unavailble_in_duration()
    TestQueryListHourly().test_valid_single_id_health_input_unavailble()
    TestQueryListHourly().test_valid_multiple_id()
    TestQueryListHourly().test_invalid_single_id_missing_datetime()
    TestQueryListHourly().test_invalid_multiple_id_missing_datetime()
    TestQueryListHourly().test_valid_single_id_sensor_data_only_availble()
    TestQueryListHourly().test_valid_single_id_health_input_data_only_availble()
