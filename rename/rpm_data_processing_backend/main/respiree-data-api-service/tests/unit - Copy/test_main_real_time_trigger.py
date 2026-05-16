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
import pytest
import requests
from datetime import timedelta

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions import lib_settings as settings
from all_functions.lib_settings import table_health_input_name, table_metric_daily_cache, table_metric_hourly_cache
from all_functions import main_query
from all_functions import main_real_time_trigger
from all_functions import lib_update_metric_cache
from configs import secrets
from tests.unit.utils import batch_write_items

payload = json.dumps(secrets.auth_login)
# %% create DB object

db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_table_metric_daily_cache = boto3.resource("dynamodb").Table(table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource('dynamodb').Table(table_metric_hourly_cache)



# %%


def assert_dict_almost_equal(expected_dict, actual_dict, tolerance=0.001, msg=None):
    """
    Checks that two dictionaries are equal up to a specified tolerance.
    """
    assert set(expected_dict.keys()) == set(actual_dict.keys()), msg
    for key in expected_dict:
        expected_value = expected_dict[key]
        actual_value = actual_dict[key]
        assert len(expected_value) == len(actual_value), msg
        for i in range(len(expected_value)):
            assert abs(expected_value[i] - actual_value[i]) <= tolerance, msg


def convert_floats_to_decimals(obj):
    if isinstance(obj, float):
        return Decimal(str(obj))
    elif isinstance(obj, dict):
        return {k: convert_floats_to_decimals(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [convert_floats_to_decimals(elem) for elem in obj]
    else:
        return obj


"""main test case would be to verify if the outputs from both list minutes and sockets trigger
are the same. date of query will be constant for both list minutes and sockets trigger
"""


def output_list_minutes(user_id):
    event = {
        "path": "/dev/query/list",
        "queryStringParameters": {
            "list_of_id": user_id,
            "date_time": datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S"),
            "resolution": "minutes",
        },
    }

    headers = {
        "Content-Type": "application/json",
    }
    res = requests.request(
        "POST",
        settings.UI_URL_REST_API_BASE + "/api/auth/login",
        data=payload,
        headers=headers,
    )

    token = res.json()["access_token"]

    event["headers"] = {"Authorization": "Bearer {}".format(token)}

    response_list_minutes = main_query.lambda_handler(event, None)
    response_list_minutes = json.loads(response_list_minutes["body"])
    response_list_minutes = response_list_minutes["response"][user_id]
    return response_list_minutes


def output_real_time_trigger(event):
    response = main_real_time_trigger.lambda_handler(event, None)
    response = json.loads(response["body"])[0]
    response_list_trigger = json.loads(response["list_trigger"])["data"]

    return response_list_trigger


"""this test case checks that the output from list minutes is equivalent to the real time trigger. attached data is dummy data. will need to add in real data"""


def test_case_1():
    filepath_input = os.path.join(
        r"C:\Users\PearlSoft LT-124\Desktop\rename\rpm_data_processing_backend\main\respiree-data-api-service",
        "tests",
        "unit",
        "test_data",
        "test_data_main_real_time_trigger",
        "test_case_1",
        "input_data.json",
    )
    filepath_trigger = os.path.join(
        r"C:\Users\PearlSoft LT-124\Desktop\rename\rpm_data_processing_backend\main\respiree-data-api-service",
        "tests",
        "unit",
        "test_data",
        "test_data_main_real_time_trigger",
        "test_case_1",
        "trigger_data.json",
    )
    with open(filepath_input, "r") as f1, open(filepath_trigger, "r") as f2:
        input_data = json.load(f1)
        trigger_data = json.load(f2)
        input_data = convert_floats_to_decimals(input_data)
        table = boto3.resource("dynamodb").Table(settings.table_metric_minutes_cache)
        if isinstance(trigger_data, dict):
            try:
                table.put_item(Item=input_data)
                """list query minutes"""
                userId = input_data["userId"]
                list_minutes_response = output_list_minutes(userId)

                """real time trigger"""
                real_time_trigger_response = output_real_time_trigger(trigger_data)

                # Assert statements to validate the data
                assert (
                    list_minutes_response["RR"] == real_time_trigger_response["RR"]
                ), "Mismatch in RR value between list_minutes_response and real_time_trigger_response"
                assert (
                    list_minutes_response["dateTime"]
                    == real_time_trigger_response["dateTime"]
                ), "Mismatch in dateTime between list_minutes_response and real_time_trigger_response"
                assert (
                    list_minutes_response["battery_chest"]
                    == real_time_trigger_response["battery_chest"]
                ), "Mismatch in battery_chest between list_minutes_response and real_time_trigger_response"
                assert (
                    list_minutes_response["battery"]
                    == real_time_trigger_response["battery"]
                ), "Mismatch in battery between list_minutes_response and real_time_trigger_response"
                assert (
                    list_minutes_response["last_sync"]
                    == real_time_trigger_response["last_sync"]
                ), "Mismatch in last_sync between list_minutes_response and real_time_trigger_response"
                assert (
                    list_minutes_response["skin_contact"]
                    == real_time_trigger_response["skin_contact"]
                ), "Mismatch in skin_contact between list_minutes_response and real_time_trigger_response"
                assert (
                    list_minutes_response["skin_contact_chest"]
                    == real_time_trigger_response["skin_contact_chest"]
                ), "Mismatch in skin_contact_chest between list_minutes_response and real_time_trigger_response"
                assert (
                    list_minutes_response["dateTime_latest_valid_chest"]
                    == real_time_trigger_response["dateTime_latest_valid_chest"]
                ), "Mismatch in dateTime_latest_valid_chest between list_minutes_response and real_time_trigger_response"

                # Additional checks to ensure other values match or meet expectations
                assert (
                    list_minutes_response["userId"]
                    == real_time_trigger_response["userId"]
                ), "Mismatch in userId between list_minutes_response and real_time_trigger_response"
                assert (
                    list_minutes_response["skinTemp"]
                    == real_time_trigger_response["skinTemp"]
                ), "Mismatch in skinTemp between list_minutes_response and real_time_trigger_response"

                # cleanup
                table.delete_item(Key={"userId": userId})

                # delete hourly cache
                hourly_cache_queryset = db_table_metric_hourly_cache.query(
                    KeyConditionExpression=Key('userId').eq(input_data['userId'])
                )
                for data in hourly_cache_queryset['Items']:
                    key = {
                        "userId": data['userId'],
                        "dateTimeUpdated": data['dateTimeUpdated']
                    }
                    db_table_metric_hourly_cache.delete_item(Key=key)

                # delete daily cache
                daily_cache_queryset = db_table_metric_daily_cache.query(
                    KeyConditionExpression=Key('userId').eq(input_data['userId'])
                )
                for data in daily_cache_queryset['Items']:
                    key = {
                        "userId": data['userId'],
                        "dateTimeUpdated": data['dateTimeUpdated']
                    }
                    db_table_metric_daily_cache.delete_item(Key=key)
            
            except botocore.exceptions.ClientError as e:
                # If the put_item operation failed, print the error code and message
                error_code = e.response["Error"]["Code"]
                error_message = e.response["Error"]["Message"]
                logging.error(
                    f"Put item failed with error code {error_code}: {error_message}"
                )
        else:
            raise ValueError("Invalid data format. Expected a dictionary.")


"""test data upload output of trend sockets trigger against real data LeonPatient2, id 779 on the dashboard"""


# def test_case_2():

#     date_str = "2023-03-31 16:59:59"
#     date_time = datetime.datetime.strptime(date_str, "%Y-%m-%d %H:%M:%S")
#     # expected_output
#     output_response_trend = {}
#     user_id = "779"
#     response = main_real_time_trigger.handle_trend_trigger(
#         output_response_trend, user_id, date_time
#     )
#     response = json.loads(response)

#     # https://sgdev2.respiree.com/patients/patient_details/95581f33-f055-4ae0-9b80-fb61def0ed06 from 2023-03-31 to 2023-04-01
#     expected_data = {
#         "recordReceivedByGateway_to_duration_hrs_finger": [0.0, 0.0, 0.0],
#         "recordReceivedByGateway_to_duration_hrs_chest": [4.52, 1.05, 0.0],
#     }

#     data = {
#         "recordReceivedByGateway_to_duration_hrs_finger": response["data"][
#             "recordReceivedByGateway_to_duration_hrs_finger"
#         ],
#         "recordReceivedByGateway_to_duration_hrs_chest": response["data"][
#             "recordReceivedByGateway_to_duration_hrs_chest"
#         ],
#     }

#     assert_dict_almost_equal(
#         expected_data, data, tolerance=0.01, msg="Dictionaries not almost equal"
#     )


"""this test case ensures that good data is being uploaded to the minute metrics table when SQA is >= moderate. this table is being used for patient list API and for real time trigger"""


def test_case_3():
    table = boto3.resource("dynamodb").Table(settings.table_metric_minutes_cache)
    filepath_input = os.path.join(
        r"C:\Users\PearlSoft LT-124\Desktop\rename\rpm_data_processing_backend\main\respiree-data-api-service",
        "tests",
        "unit",
        "test_data",
        "test_data_main_real_time_trigger",
        "input_data_test_case_3.json",
    )
    with open(filepath_input, "r") as f1:
        input_data = json.load(f1)
        if isinstance(input_data, dict):
            lib_update_metric_cache.handle_update_minutes(input_data)
            # good signal quality status should be allowed to update on the table
            response = table.get_item(Key={"userId": input_data["userId"]})
            assert "Item" in response
            table.delete_item(Key={"userId": input_data["userId"]})

            # delete hourly cache
            hourly_cache_queryset = db_table_metric_hourly_cache.query(
                KeyConditionExpression=Key('userId').eq(input_data['userId'])
            )
            for data in hourly_cache_queryset['Items']:
                key = {
                    "userId": data['userId'],
                    "dateTimeUpdated": data['dateTimeUpdated']
                }
                db_table_metric_hourly_cache.delete_item(Key=key)

            # delete daily cache
            daily_cache_queryset = db_table_metric_daily_cache.query(
                KeyConditionExpression=Key('userId').eq(input_data['userId'])
            )
            for data in daily_cache_queryset['Items']:
                key = {
                    "userId": data['userId'],
                    "dateTimeUpdated": data['dateTimeUpdated']
                }
                db_table_metric_daily_cache.delete_item(Key=key)



"""this test case ensures that no good data is being uploaded to the minute metrics table when SQA is < moderate. this table is being used for patient list API and for real time trigger"""


def test_case_4():
    table = boto3.resource("dynamodb").Table(settings.table_metric_minutes_cache)
    filepath_input = os.path.join(
        r"C:\Users\PearlSoft LT-124\Desktop\rename\rpm_data_processing_backend\main\respiree-data-api-service",
        "tests",
        "unit",
        "test_data",
        "test_data_main_real_time_trigger",
        "input_data_test_case_4.json",
    )
    with open(filepath_input, "r") as f1:
        input_data = json.load(f1)
        if isinstance(input_data, dict):
            lib_update_metric_cache.handle_update_minutes(input_data)
            # good signal quality status should not be allowed to update on the table
            response = table.get_item(Key={"userId": input_data["userId"]})
            assert "Item" not in response
            table.delete_item(Key={"userId": input_data["userId"]})

            # delete hourly cache
            hourly_cache_queryset = db_table_metric_hourly_cache.query(
                KeyConditionExpression=Key('userId').eq(input_data['userId'])
            )
            for data in hourly_cache_queryset['Items']:
                key = {
                    "userId": data['userId'],
                    "dateTimeUpdated": data['dateTimeUpdated']
                }
                db_table_metric_hourly_cache.delete_item(Key=key)

            # delete daily cache
            daily_cache_queryset = db_table_metric_daily_cache.query(
                KeyConditionExpression=Key('userId').eq(input_data['userId'])
            )
            for data in daily_cache_queryset['Items']:
                key = {
                    "userId": data['userId'],
                    "dateTimeUpdated": data['dateTimeUpdated']
                }
                db_table_metric_daily_cache.delete_item(Key=key)



class TestRealTimeTrigger:

    def test_list_valid_with_recent_data(self):
        # test list trigger
        user_id = "0"
        utc_time_str = (datetime.datetime.utcnow() - timedelta(minutes=(settings.list_timedelta["MINUTES"] - 2))).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        event = {
            "Records": [
                {
                    "eventName": "MODIFY",
                    "dynamodb": {
                        "NewImage": {
                            "RR": {"N": "22"},
                            "BP_Sys": {"N": "100"},
                            "BP_Dia": {"N": "60"},
                            "dateTime": {"S": "2023-03-08 07:45:16"},
                            "last_sync": {"S": "2023-03-08 09:06:14"},
                            "skin_contact_chest": {"N": "0"},
                            "dashboardMode": {"S": "RR"},
                            "bodyTemp": {"N": "34.5"},
                            "battery": {"N": "50"},
                            "hardwareMode": {"S": "respiratory-rate"},
                            "userId": {"S": user_id},
                            "sensorID": {"S": "80e1261d4f3b"},
                            "skin_contact": {"N": "0"},
                            "dateTimeServerReceived": {"S": "2023-03-08 09:06:20"},
                            "last_sync_chest": {"S": "2023-03-08 09:06:14"},
                            "dateTime_latest_valid_chest": {"S": "2023-03-08 07:15:50"},
                            "skinTemp": {"N": "32.5"},
                            "battery_chest": {"N": "93"},
                            "dateTime_chest": {"S": utc_time_str},
                            "dateTime_finger": {"S": utc_time_str},
                        },
                    },
                }
            ]
        }

        response = main_real_time_trigger.lambda_handler(event, None)
        response = json.loads(response["body"])[0]
        response_list_trigger = json.loads(response["list_trigger"])  # ["data"]

        list_trigger_data = response_list_trigger["data"]

        assert (
            str(response_list_trigger["patientIdInt"]) == user_id
        ), "incorret user id in the response"

        assert list_trigger_data["RR"] == 22, "incorrect RR"
        assert list_trigger_data["dashboardMode"] == "RR", "incorrect dashboardMode"
        assert list_trigger_data["bodyTemp"] == 34.5, "incorrect bodyTemp"
        assert list_trigger_data["battery"] == -1, "incorrect battery"
        assert list_trigger_data["BP_Sys"] == 100, "incorrect BP_Sys"
        assert list_trigger_data["BP_Dia"] == 60, "incorrect BP_Dia"
        assert list_trigger_data["battery_chest"] == -1, "incorrect battery_chest"
        assert list_trigger_data["skinTemp"] == 32.5, "incorrect skinTemp"
        assert list_trigger_data["skin_contact"] == -1, "incorrect skin_contact"

    def test_list_chest_data_valid_with_recent_data(self):
        user_id = "0"
        utc_time_str = (datetime.datetime.utcnow() - timedelta(minutes=(settings.list_timedelta["MINUTES"] - 2))).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        event = {
            "Records": [
                {
                    "eventName": "MODIFY",
                    "dynamodb": {
                        "NewImage": {
                            "RR": {"N": "26"},
                            "dateTime": {"S": "2024-12-22 02:10:05"},
                            "datetime_manual_data_rr": {"S": "2025-01-16 06:00:00"},
                            "datetime_manual_data_body_temp": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "dashboardMode": {"S": "RR"},
                            "HR": {"N": "51"},
                            "manual_data_rr": {"N": "30"},
                            "skin_contact_finger": {"N": "1"},
                            "datetime_manual_data_hr": {"S": "2025-01-16 06:00:00"},
                            "battery": {"N": "100"},
                            "hardwareMode": {"S": "respiratory-rate"},
                            "datetime_manual_data_weight": {"S": "2025-01-16 06:00:00"},
                            "manual_data_blood_sugar": {"N": "5.5"},
                            "dateTimeServerReceived": {"S": "2025-01-17 03:08:40"},
                            "last_sync_chest": {"S": "2024-12-19 06:47:39"},
                            "manual_data_body_temp": {"N": "34.6"},
                            "dateTime_latest_valid_chest": {"S": "2024-12-22 02:10:05"},
                            "datetime_manual_data_spo2": {"S": "2025-01-16 06:00:00"},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-23 08:30:16"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": "2023-08-23 08:30:16"},
                            "datetime_manual_data_blood_sugar": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "manual_data_weight": {"N": "85"},
                            "last_sync": {"S": "2024-12-19 06:47:39"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:56:48"},
                            "SpO2": {"N": "98"},
                            "bodyTemp": {"N": "36"},
                            "datetime_manual_data_bp_sys": {"S": "2025-01-16 06:00:00"},
                            "manual_data_bp_dia": {"N": "80"},
                            "manual_data_spo2": {"N": "93"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "80e1279dac5a"},
                            "skin_contact": {"N": "1"},
                            "manual_data_hr": {"N": "200"},
                            "manual_data_bp_sys": {"N": "126"},
                            "skinTemp": {"N": "34"},
                            "battery_chest": {"N": "100"},
                            "datetime_manual_data_bp_dia": {"S": "2025-01-16 06:00:00"},
                            "dateTime_chest": {"S": utc_time_str},
                        },
                        "OldImage": {
                            "RR": {"N": "19"},
                            "dateTime": {"S": "2025-01-16 06:00:00"},
                            "datetime_manual_data_rr": {"S": "2025-01-16 06:00:00"},
                            "datetime_manual_data_body_temp": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "dashboardMode": {"S": "HR"},
                            "HR": {"N": "51"},
                            "manual_data_rr": {"N": "30"},
                            "skin_contact_finger": {"N": "1"},
                            "datetime_manual_data_hr": {"S": "2025-01-16 06:00:00"},
                            "battery": {"N": "20"},
                            "hardwareMode": {"S": "pulse-oximetry"},
                            "datetime_manual_data_weight": {"S": "2025-01-16 06:00:00"},
                            "manual_data_blood_sugar": {"N": "5.5"},
                            "dateTimeServerReceived": {"S": "2025-01-17 02:56:48"},
                            "last_sync_chest": {"S": "2024-12-02 03:42:54"},
                            "manual_data_body_temp": {"N": "34.6"},
                            "dateTime_latest_valid_chest": {"S": "2022-07-16 16:09:41"},
                            "datetime_manual_data_spo2": {"S": "2025-01-16 06:00:00"},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-23 08:30:16"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": "2023-08-23 08:30:16"},
                            "datetime_manual_data_blood_sugar": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "manual_data_weight": {"N": "85"},
                            "last_sync": {"S": "2025-01-17 02:56:48"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:56:48"},
                            "SpO2": {"N": "98"},
                            "bodyTemp": {"N": "36.7"},
                            "datetime_manual_data_bp_sys": {"S": "2025-01-16 06:00:00"},
                            "manual_data_bp_dia": {"N": "80"},
                            "manual_data_spo2": {"N": "93"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "na"},
                            "skin_contact": {"N": "1"},
                            "manual_data_hr": {"N": "200"},
                            "manual_data_bp_sys": {"N": "126"},
                            "skinTemp": {"N": "34.7"},
                            "battery_chest": {"N": "20"},
                            "datetime_manual_data_bp_dia": {"S": "2025-01-16 06:00:00"},
                            "dateTime_chest": {"S": "2022-07-16 16:09:41"},
                        },
                    },
                }
            ]
        }

        response = main_real_time_trigger.lambda_handler(event, None)
        response = json.loads(response["body"])[0]
        response_list_trigger = json.loads(response["list_trigger"])  # ["data"]

        list_trigger_data = response_list_trigger["data"]

        assert (
            str(response_list_trigger["patientIdInt"]) == user_id
        ), "incorret user id in the response"

        assert list_trigger_data["RR"] == 26.0, "incorrect RR"
        assert list_trigger_data["HR"] == -1, "incorrect HR"
        assert list_trigger_data["SpO2"] == -1, "incorrect SpO2"
        assert list_trigger_data["dashboardMode"] == "RR", "incorrect dashboardMode"
        assert list_trigger_data["bodyTemp"] == 36.0, "incorrect bodyTemp"
        assert list_trigger_data["battery"] == -1, "incorrect battery"
        assert list_trigger_data["battery_chest"] == -1, "incorrect battery_chest"
        assert list_trigger_data["skinTemp"] == 34.0, "incorrect skinTemp"
        assert list_trigger_data["skin_contact"] == -1, "incorrect skin_contact"

    def test_list_finger_with_recent_data(self):
        user_id = "0"
        utc_time_str = (datetime.datetime.utcnow() - timedelta(minutes=(settings.list_timedelta["MINUTES"] - 2))).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        event = {
            "Records": [
                {
                    "eventName": "MODIFY",
                    "dynamodb": {
                        "NewImage": {
                            "RR": {"N": "19"},
                            "dateTime": {"S": "2023-08-18 06:30:21"},
                            "last_sync": {"S": "2025-01-17 02:42:34"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:42:34"},
                            "SpO2": {"N": "98"},
                            "dashboardMode": {"S": "HR"},
                            "HR": {"N": "88"},
                            "bodyTemp": {"N": "36.7"},
                            "skin_contact_finger": {"N": "1"},
                            "battery": {"N": "20"},
                            "hardwareMode": {"S": "pulse-oximetry"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "na"},
                            "skin_contact": {"N": "1"},
                            "dateTimeServerReceived": {"S": "2025-01-17 02:42:34"},
                            "last_sync_chest": {"S": "2024-12-02 03:42:54"},
                            "dateTime_latest_valid_chest": {"S": "2022-07-16 16:09:41"},
                            "skinTemp": {"N": "34.7"},
                            "battery_chest": {"N": "20"},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-18 06:30:21"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": utc_time_str},
                            "dateTime_chest": {"S": utc_time_str},
                        },
                        "OldImage": {
                            "RR": {"N": "19"},
                            "dateTime": {"S": "2023-08-23 07:59:17"},
                            "last_sync": {"S": "2025-01-17 02:42:33"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:42:33"},
                            "SpO2": {"N": "99"},
                            "dashboardMode": {"S": "HR"},
                            "HR": {"N": "75"},
                            "bodyTemp": {"N": "36.7"},
                            "skin_contact_finger": {"N": "1"},
                            "battery": {"N": "20"},
                            "hardwareMode": {"S": "pulse-oximetry"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "na"},
                            "skin_contact": {"N": "1"},
                            "dateTimeServerReceived": {"S": "2025-01-17 02:42:33"},
                            "last_sync_chest": {"S": "2024-12-02 03:42:54"},
                            "dateTime_latest_valid_chest": {"S": "2022-07-16 16:09:41"},
                            "skinTemp": {"N": "34.7"},
                            "battery_chest": {"N": "20"},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-23 07:59:17"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": "2023-08-23 07:59:17"},
                            "dateTime_chest": {"S": "2022-07-16 16:09:41"},
                        },
                    },
                }
            ]
        }

        response = main_real_time_trigger.lambda_handler(event, None)
        response = json.loads(response["body"])[0]
        response_list_trigger = json.loads(response["list_trigger"])  # ["data"]

        list_trigger_data = response_list_trigger["data"]

        assert (
            str(response_list_trigger["patientIdInt"]) == user_id
        ), "incorret user id in the response"

        assert list_trigger_data["RR"] == 19.0, "incorrect RR"
        assert list_trigger_data["HR"] == 88.0, "incorrect HR"
        assert list_trigger_data["SpO2"] == 98.0, "incorrect SpO2"
        assert list_trigger_data["dashboardMode"] == "HR", "incorrect dashboardMode"
        assert list_trigger_data["bodyTemp"] == 36.7, "incorrect bodyTemp"
        assert list_trigger_data["battery"] == -1, "incorrect battery"
        assert list_trigger_data["battery_chest"] == -1, "incorrect battery_chest"
        assert list_trigger_data["skinTemp"] == 34.7, "incorrect skinTemp"
        assert list_trigger_data["skin_contact"] == -1, "incorrect skin_contact"

    def test_list_health_input_valid_with_recent_data(self):
        user_id = "0"
        utc_time_str = (datetime.datetime.utcnow() - timedelta(minutes=(settings.list_timedelta["MINUTES"] - 2))).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        event = {
            "Records": [
                {
                    "eventName": "MODIFY",
                    "dynamodb": {
                        "NewImage": {
                            "RR": {"N": "19"},
                            "dateTime": {"S": "2025-01-16 06:00:00"},
                            "datetime_manual_data_rr": {"S": utc_time_str},
                            "datetime_manual_data_body_temp": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "dashboardMode": {"S": "HR"},
                            "HR": {"N": "51"},
                            "manual_data_rr": {"N": "30"},
                            "skin_contact_finger": {"N": "1"},
                            "datetime_manual_data_hr": {"S": utc_time_str},
                            "battery": {"N": "20"},
                            "hardwareMode": {"S": "pulse-oximetry"},
                            "datetime_manual_data_weight": {"S": "2025-01-16 06:00:00"},
                            "manual_data_blood_sugar": {"N": "5.5"},
                            "dateTimeServerReceived": {"S": "2025-01-17 02:56:48"},
                            "last_sync_chest": {"S": "2024-12-02 03:42:54"},
                            "manual_data_body_temp": {"N": "34.6"},
                            "dateTime_latest_valid_chest": {"S": "2022-07-16 16:09:41"},
                            "datetime_manual_data_spo2": {"S": utc_time_str},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-23 08:30:16"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": "2023-08-23 08:30:16"},
                            "datetime_manual_data_blood_sugar": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "manual_data_weight": {"N": "85"},
                            "last_sync": {"S": "2025-01-17 02:56:48"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:56:48"},
                            "SpO2": {"N": "98"},
                            "bodyTemp": {"N": "36.7"},
                            "datetime_manual_data_bp_sys": {"S": utc_time_str},
                            "manual_data_bp_dia": {"N": "80"},
                            "manual_data_spo2": {"N": "93"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "na"},
                            "skin_contact": {"N": "1"},
                            "manual_data_hr": {"N": "200"},
                            "manual_data_bp_sys": {"N": "126"},
                            "skinTemp": {"N": "34.7"},
                            "battery_chest": {"N": "20"},
                            "datetime_manual_data_bp_dia": {"S": utc_time_str},
                            "dateTime_chest": {"S": utc_time_str},
                            "EWS": {"N": 11.0},
                        },
                        "OldImage": {
                            "RR": {"N": "19"},
                            "dateTime": {"S": "2023-08-23 08:30:16"},
                            "last_sync": {"S": "2025-01-17 02:56:48"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:56:48"},
                            "SpO2": {"N": "98"},
                            "dashboardMode": {"S": "HR"},
                            "HR": {"N": "51"},
                            "bodyTemp": {"N": "36.7"},
                            "skin_contact_finger": {"N": "1"},
                            "battery": {"N": "20"},
                            "hardwareMode": {"S": "pulse-oximetry"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "na"},
                            "skin_contact": {"N": "1"},
                            "dateTimeServerReceived": {"S": "2025-01-17 02:56:48"},
                            "last_sync_chest": {"S": "2024-12-02 03:42:54"},
                            "dateTime_latest_valid_chest": {"S": "2022-07-16 16:09:41"},
                            "skinTemp": {"N": "34.7"},
                            "battery_chest": {"N": "20"},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-23 08:30:16"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": "2023-08-23 08:30:16"},
                            "dateTime_chest": {"S": "2022-07-16 16:09:41"},
                        },
                    },
                }
            ]
        }

        response = main_real_time_trigger.lambda_handler(event, None)
        response = json.loads(response["body"])[0]
        response_list_trigger = json.loads(response["list_trigger"])  # ["data"]

        list_trigger_data = response_list_trigger["data"]

        assert (
            str(response_list_trigger["patientIdInt"]) == user_id
        ), "incorret user id in the response"

        assert list_trigger_data["RR"] == 19.0, "incorrect RR"
        assert list_trigger_data["HR"] == -1, "incorrect HR"
        assert list_trigger_data["SpO2"] == -1, "incorrect SpO2"
        assert list_trigger_data["dashboardMode"] == "HR", "incorrect dashboardMode"
        assert list_trigger_data["bodyTemp"] == 36.7, "incorrect bodyTemp"
        assert list_trigger_data["battery"] == -1, "incorrect battery"
        assert list_trigger_data["battery_chest"] == -1, "incorrect battery_chest"
        assert list_trigger_data["skinTemp"] == 34.7, "incorrect skinTemp"
        assert list_trigger_data["skin_contact"] == -1, "incorrect skin_contact"
        assert list_trigger_data["manual_data_bp_sys"] == 126, "incorrect manual_data_bp_sys"
        assert list_trigger_data["manual_data_bp_dia"] == 80, "incorrect manual_data_bp_dia"
        assert list_trigger_data["manual_data_rr"] == 30, "incorrect manual_data_rr"
        assert list_trigger_data["manual_data_hr"] == 200, "incorrect manual_data_hr"
        assert list_trigger_data["manual_data_spo2"] == 93, "incorrect manual_data_spo2"
        assert list_trigger_data["EWS"] == 11, "incorrect EWS"

    def test_list_invalid_missing_eventName(self):
        # test list trigger
        user_id = "0"
        event = {
            "Records": [
                {
                    "dynamodb": {
                        "NewImage": {
                            "RR": {"N": "22"},
                            "dateTime": {"S": "2023-03-08 07:45:16"},
                            "last_sync": {"S": "2023-03-08 09:06:14"},
                            "skin_contact_chest": {"N": "0"},
                            "dashboardMode": {"S": "RR"},
                            "bodyTemp": {"N": "34.5"},
                            "battery": {"N": "50"},
                            "hardwareMode": {"S": "respiratory-rate"},
                            "userId": {"S": user_id},
                            "sensorID": {"S": "80e1261d4f3b"},
                            "skin_contact": {"N": "0"},
                            "dateTimeServerReceived": {"S": "2023-03-08 09:06:20"},
                            "last_sync_chest": {"S": "2023-03-08 09:06:14"},
                            "dateTime_latest_valid_chest": {"S": "2023-03-08 07:15:50"},
                            "skinTemp": {"N": "32.5"},
                            "battery_chest": {"N": "93"},
                            "dateTime_chest": {"S": "2023-03-08 07:45:16"},
                        },
                    },
                }
            ]
        }

        with pytest.raises(KeyError):
            response = main_real_time_trigger.lambda_handler(event, None)

    def test_list_valid_no_recent_data(self):
        # test list trigger
        user_id = "0"
        utc_time_str = (datetime.datetime.utcnow() - timedelta(minutes=(settings.list_timedelta["MINUTES"] + 2))).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        event = {
            "Records": [
                {
                    "eventName": "MODIFY",
                    "dynamodb": {
                        "NewImage": {
                            "RR": {"N": "22"},
                            "BP_Sys": {"N": "100"},
                            "BP_Dia": {"N": "60"},
                            "dateTime": {"S": "2023-03-08 07:45:16"},
                            "last_sync": {"S": "2023-03-08 09:06:14"},
                            "skin_contact_chest": {"N": "0"},
                            "dashboardMode": {"S": "RR"},
                            "bodyTemp": {"N": "34.5"},
                            "battery": {"N": "50"},
                            "hardwareMode": {"S": "respiratory-rate"},
                            "userId": {"S": user_id},
                            "sensorID": {"S": "80e1261d4f3b"},
                            "skin_contact": {"N": "0"},
                            "dateTimeServerReceived": {"S": "2023-03-08 09:06:20"},
                            "last_sync_chest": {"S": "2023-03-08 09:06:14"},
                            "dateTime_latest_valid_chest": {"S": "2023-03-08 07:15:50"},
                            "skinTemp": {"N": "32.5"},
                            "battery_chest": {"N": "93"},
                            "dateTime_chest": {"S": utc_time_str},
                            "dateTime_finger": {"S": utc_time_str},
                        },
                    },
                }
            ]
        }

        response = main_real_time_trigger.lambda_handler(event, None)
        response = json.loads(response["body"])[0]
        response_list_trigger = json.loads(response["list_trigger"])  # ["data"]

        list_trigger_data = response_list_trigger["data"]

        assert (
            str(response_list_trigger["patientIdInt"]) == user_id
        ), "incorret user id in the response"

        assert list_trigger_data["RR"] == -1, "incorrect RR"
        assert list_trigger_data["dashboardMode"] == "RR", "incorrect dashboardMode"
        assert list_trigger_data["bodyTemp"] == -1, "incorrect bodyTemp"
        assert list_trigger_data["battery"] == -1, "incorrect battery"
        assert list_trigger_data["BP_Sys"] == 100, "incorrect BP_Sys"
        assert list_trigger_data["BP_Dia"] == 60, "incorrect BP_Dia"
        assert list_trigger_data["battery_chest"] == -1, "incorrect battery_chest"
        assert list_trigger_data["skinTemp"] == -1, "incorrect skinTemp"
        assert list_trigger_data["skin_contact"] == -1, "incorrect skin_contact"

    def test_list_chest_data_valid_no_recent_data(self):
        user_id = "0"
        utc_time_str = (datetime.datetime.utcnow() - timedelta(minutes=(settings.list_timedelta["MINUTES"] + 2))).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        event = {
            "Records": [
                {
                    "eventName": "MODIFY",
                    "dynamodb": {
                        "NewImage": {
                            "RR": {"N": "26"},
                            "dateTime": {"S": "2024-12-22 02:10:05"},
                            "datetime_manual_data_rr": {"S": "2025-01-16 06:00:00"},
                            "datetime_manual_data_body_temp": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "dashboardMode": {"S": "RR"},
                            "HR": {"N": "51"},
                            "manual_data_rr": {"N": "30"},
                            "skin_contact_finger": {"N": "1"},
                            "datetime_manual_data_hr": {"S": "2025-01-16 06:00:00"},
                            "battery": {"N": "100"},
                            "hardwareMode": {"S": "respiratory-rate"},
                            "datetime_manual_data_weight": {"S": "2025-01-16 06:00:00"},
                            "manual_data_blood_sugar": {"N": "5.5"},
                            "dateTimeServerReceived": {"S": "2025-01-17 03:08:40"},
                            "last_sync_chest": {"S": "2024-12-19 06:47:39"},
                            "manual_data_body_temp": {"N": "34.6"},
                            "dateTime_latest_valid_chest": {"S": "2024-12-22 02:10:05"},
                            "datetime_manual_data_spo2": {"S": "2025-01-16 06:00:00"},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-23 08:30:16"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": "2023-08-23 08:30:16"},
                            "datetime_manual_data_blood_sugar": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "manual_data_weight": {"N": "85"},
                            "last_sync": {"S": "2024-12-19 06:47:39"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:56:48"},
                            "SpO2": {"N": "98"},
                            "bodyTemp": {"N": "36"},
                            "datetime_manual_data_bp_sys": {"S": "2025-01-16 06:00:00"},
                            "manual_data_bp_dia": {"N": "80"},
                            "manual_data_spo2": {"N": "93"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "80e1279dac5a"},
                            "skin_contact": {"N": "1"},
                            "manual_data_hr": {"N": "200"},
                            "manual_data_bp_sys": {"N": "126"},
                            "skinTemp": {"N": "34"},
                            "battery_chest": {"N": "100"},
                            "datetime_manual_data_bp_dia": {"S": "2025-01-16 06:00:00"},
                            "dateTime_chest": {"S": utc_time_str},
                        },
                        "OldImage": {
                            "RR": {"N": "19"},
                            "dateTime": {"S": "2025-01-16 06:00:00"},
                            "datetime_manual_data_rr": {"S": "2025-01-16 06:00:00"},
                            "datetime_manual_data_body_temp": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "dashboardMode": {"S": "HR"},
                            "HR": {"N": "51"},
                            "manual_data_rr": {"N": "30"},
                            "skin_contact_finger": {"N": "1"},
                            "datetime_manual_data_hr": {"S": "2025-01-16 06:00:00"},
                            "battery": {"N": "20"},
                            "hardwareMode": {"S": "pulse-oximetry"},
                            "datetime_manual_data_weight": {"S": "2025-01-16 06:00:00"},
                            "manual_data_blood_sugar": {"N": "5.5"},
                            "dateTimeServerReceived": {"S": "2025-01-17 02:56:48"},
                            "last_sync_chest": {"S": "2024-12-02 03:42:54"},
                            "manual_data_body_temp": {"N": "34.6"},
                            "dateTime_latest_valid_chest": {"S": "2022-07-16 16:09:41"},
                            "datetime_manual_data_spo2": {"S": "2025-01-16 06:00:00"},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-23 08:30:16"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": "2023-08-23 08:30:16"},
                            "datetime_manual_data_blood_sugar": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "manual_data_weight": {"N": "85"},
                            "last_sync": {"S": "2025-01-17 02:56:48"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:56:48"},
                            "SpO2": {"N": "98"},
                            "bodyTemp": {"N": "36.7"},
                            "datetime_manual_data_bp_sys": {"S": "2025-01-16 06:00:00"},
                            "manual_data_bp_dia": {"N": "80"},
                            "manual_data_spo2": {"N": "93"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "na"},
                            "skin_contact": {"N": "1"},
                            "manual_data_hr": {"N": "200"},
                            "manual_data_bp_sys": {"N": "126"},
                            "skinTemp": {"N": "34.7"},
                            "battery_chest": {"N": "20"},
                            "datetime_manual_data_bp_dia": {"S": "2025-01-16 06:00:00"},
                            "dateTime_chest": {"S": "2022-07-16 16:09:41"},
                        },
                    },
                }
            ]
        }

        response = main_real_time_trigger.lambda_handler(event, None)
        response = json.loads(response["body"])[0]
        response_list_trigger = json.loads(response["list_trigger"])  # ["data"]

        list_trigger_data = response_list_trigger["data"]

        assert (
            str(response_list_trigger["patientIdInt"]) == user_id
        ), "incorret user id in the response"

        assert list_trigger_data["RR"] == -1, "incorrect RR"
        assert list_trigger_data["HR"] == -1, "incorrect HR"
        assert list_trigger_data["SpO2"] == -1, "incorrect SpO2"
        assert list_trigger_data["dashboardMode"] == "RR", "incorrect dashboardMode"
        assert list_trigger_data["bodyTemp"] == -1, "incorrect bodyTemp"
        assert list_trigger_data["battery"] == -1, "incorrect battery"
        assert list_trigger_data["battery_chest"] == -1, "incorrect battery_chest"
        assert list_trigger_data["skinTemp"] == -1, "incorrect skinTemp"
        assert list_trigger_data["skin_contact"] == -1, "incorrect skin_contact"

    def test_list_finger_no_recent_data(self):
        user_id = "0"
        utc_time_str = (datetime.datetime.utcnow() - timedelta(minutes=(settings.list_timedelta["MINUTES"] + 2))).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        event = {
            "Records": [
                {
                    "eventName": "MODIFY",
                    "dynamodb": {
                        "NewImage": {
                            "RR": {"N": "19"},
                            "dateTime": {"S": "2023-08-18 06:30:21"},
                            "last_sync": {"S": "2025-01-17 02:42:34"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:42:34"},
                            "SpO2": {"N": "98"},
                            "dashboardMode": {"S": "HR"},
                            "HR": {"N": "88"},
                            "bodyTemp": {"N": "36.7"},
                            "skin_contact_finger": {"N": "1"},
                            "battery": {"N": "20"},
                            "hardwareMode": {"S": "pulse-oximetry"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "na"},
                            "skin_contact": {"N": "1"},
                            "dateTimeServerReceived": {"S": "2025-01-17 02:42:34"},
                            "last_sync_chest": {"S": "2024-12-02 03:42:54"},
                            "dateTime_latest_valid_chest": {"S": "2022-07-16 16:09:41"},
                            "skinTemp": {"N": "34.7"},
                            "battery_chest": {"N": "20"},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-18 06:30:21"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": utc_time_str},
                            "dateTime_chest": {"S": utc_time_str},
                        },
                        "OldImage": {
                            "RR": {"N": "19"},
                            "dateTime": {"S": "2023-08-23 07:59:17"},
                            "last_sync": {"S": "2025-01-17 02:42:33"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:42:33"},
                            "SpO2": {"N": "99"},
                            "dashboardMode": {"S": "HR"},
                            "HR": {"N": "75"},
                            "bodyTemp": {"N": "36.7"},
                            "skin_contact_finger": {"N": "1"},
                            "battery": {"N": "20"},
                            "hardwareMode": {"S": "pulse-oximetry"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "na"},
                            "skin_contact": {"N": "1"},
                            "dateTimeServerReceived": {"S": "2025-01-17 02:42:33"},
                            "last_sync_chest": {"S": "2024-12-02 03:42:54"},
                            "dateTime_latest_valid_chest": {"S": "2022-07-16 16:09:41"},
                            "skinTemp": {"N": "34.7"},
                            "battery_chest": {"N": "20"},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-23 07:59:17"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": "2023-08-23 07:59:17"},
                            "dateTime_chest": {"S": "2022-07-16 16:09:41"},
                        },
                    },
                }
            ]
        }

        response = main_real_time_trigger.lambda_handler(event, None)
        response = json.loads(response["body"])[0]
        response_list_trigger = json.loads(response["list_trigger"])  # ["data"]

        list_trigger_data = response_list_trigger["data"]

        assert (
            str(response_list_trigger["patientIdInt"]) == user_id
        ), "incorret user id in the response"

        assert list_trigger_data["RR"] == -1, "incorrect RR"
        assert list_trigger_data["HR"] == -1, "incorrect HR"
        assert list_trigger_data["SpO2"] == -1, "incorrect SpO2"
        assert list_trigger_data["dashboardMode"] == "HR", "incorrect dashboardMode"
        assert list_trigger_data["bodyTemp"] == -1, "incorrect bodyTemp"
        assert list_trigger_data["battery"] == -1, "incorrect battery"
        assert list_trigger_data["battery_chest"] == -1, "incorrect battery_chest"
        assert list_trigger_data["skinTemp"] == -1, "incorrect skinTemp"
        assert list_trigger_data["skin_contact"] == -1, "incorrect skin_contact"

    def test_list_health_input_valid_no_recent_data(self):
        user_id = "0"
        utc_time_str = (datetime.datetime.utcnow() - timedelta(minutes=(settings.list_timedelta["MINUTES"] + 2))).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        event = {
            "Records": [
                {
                    "eventName": "MODIFY",
                    "dynamodb": {
                        "NewImage": {
                            "RR": {"N": "19"},
                            "dateTime": {"S": "2025-01-16 06:00:00"},
                            "datetime_manual_data_rr": {"S": utc_time_str},
                            "datetime_manual_data_body_temp": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "dashboardMode": {"S": "HR"},
                            "HR": {"N": "51"},
                            "manual_data_rr": {"N": "30"},
                            "skin_contact_finger": {"N": "1"},
                            "datetime_manual_data_hr": {"S": utc_time_str},
                            "battery": {"N": "20"},
                            "hardwareMode": {"S": "pulse-oximetry"},
                            "datetime_manual_data_weight": {"S": "2025-01-16 06:00:00"},
                            "manual_data_blood_sugar": {"N": "5.5"},
                            "dateTimeServerReceived": {"S": "2025-01-17 02:56:48"},
                            "last_sync_chest": {"S": "2024-12-02 03:42:54"},
                            "manual_data_body_temp": {"N": "34.6"},
                            "dateTime_latest_valid_chest": {"S": "2022-07-16 16:09:41"},
                            "datetime_manual_data_spo2": {"S": utc_time_str},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-23 08:30:16"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": "2023-08-23 08:30:16"},
                            "datetime_manual_data_blood_sugar": {
                                "S": "2025-01-16 06:00:00"
                            },
                            "manual_data_weight": {"N": "85"},
                            "last_sync": {"S": "2025-01-17 02:56:48"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:56:48"},
                            "SpO2": {"N": "98"},
                            "bodyTemp": {"N": "36.7"},
                            "datetime_manual_data_bp_sys": {"S": utc_time_str},
                            "manual_data_bp_dia": {"N": "80"},
                            "manual_data_spo2": {"N": "93"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "na"},
                            "skin_contact": {"N": "1"},
                            "manual_data_hr": {"N": "200"},
                            "manual_data_bp_sys": {"N": "126"},
                            "skinTemp": {"N": "34.7"},
                            "battery_chest": {"N": "20"},
                            "datetime_manual_data_bp_dia": {"S": utc_time_str},
                            "dateTime_chest": {"S": utc_time_str},
                            "EWS": {"N": 11.0},
                        },
                        "OldImage": {
                            "RR": {"N": "19"},
                            "dateTime": {"S": "2023-08-23 08:30:16"},
                            "last_sync": {"S": "2025-01-17 02:56:48"},
                            "skin_contact_chest": {"N": "1"},
                            "last_sync_finger": {"S": "2025-01-17 02:56:48"},
                            "SpO2": {"N": "98"},
                            "dashboardMode": {"S": "HR"},
                            "HR": {"N": "51"},
                            "bodyTemp": {"N": "36.7"},
                            "skin_contact_finger": {"N": "1"},
                            "battery": {"N": "20"},
                            "hardwareMode": {"S": "pulse-oximetry"},
                            "userId": {"S": "0"},
                            "sensorID": {"S": "na"},
                            "skin_contact": {"N": "1"},
                            "dateTimeServerReceived": {"S": "2025-01-17 02:56:48"},
                            "last_sync_chest": {"S": "2024-12-02 03:42:54"},
                            "dateTime_latest_valid_chest": {"S": "2022-07-16 16:09:41"},
                            "skinTemp": {"N": "34.7"},
                            "battery_chest": {"N": "20"},
                            "dateTime_latest_valid_finger": {
                                "S": "2023-08-23 08:30:16"
                            },
                            "battery_finger": {"N": "20"},
                            "dateTime_finger": {"S": "2023-08-23 08:30:16"},
                            "dateTime_chest": {"S": "2022-07-16 16:09:41"},
                        },
                    },
                }
            ]
        }

        response = main_real_time_trigger.lambda_handler(event, None)
        response = json.loads(response["body"])[0]
        response_list_trigger = json.loads(response["list_trigger"])  # ["data"]

        list_trigger_data = response_list_trigger["data"]

        assert (
            str(response_list_trigger["patientIdInt"]) == user_id
        ), "incorret user id in the response"

        assert list_trigger_data["RR"] == -1, "incorrect RR"
        assert list_trigger_data["HR"] == -1, "incorrect HR"
        assert list_trigger_data["SpO2"] == -1, "incorrect SpO2"
        assert list_trigger_data["dashboardMode"] == "HR", "incorrect dashboardMode"
        assert list_trigger_data["bodyTemp"] == -1, "incorrect bodyTemp"
        assert list_trigger_data["battery"] == -1, "incorrect battery"
        assert list_trigger_data["battery_chest"] == -1, "incorrect battery_chest"
        assert list_trigger_data["skinTemp"] == -1, "incorrect skinTemp"
        assert list_trigger_data["skin_contact"] == -1, "incorrect skin_contact"
        assert list_trigger_data["manual_data_bp_sys"] == -1, "incorrect manual_data_bp_sys"
        assert list_trigger_data["manual_data_bp_dia"] == -1, "incorrect manual_data_bp_dia"
        assert list_trigger_data["manual_data_rr"] == -1, "incorrect manual_data_rr"
        assert list_trigger_data["manual_data_hr"] == -1, "incorrect manual_data_hr"
        assert list_trigger_data["manual_data_spo2"] == -1, "incorrect manual_data_spo2"
        assert list_trigger_data["EWS"] == 11, "incorrect EWS"


if __name__ == "__main__":
    test_case_1()
    # test_case_2()
    test_case_3()
    test_case_4()
    TestRealTimeTrigger().test_list_valid_with_recent_data()
    TestRealTimeTrigger().test_list_valid_no_recent_data()
    TestRealTimeTrigger().test_list_chest_data_valid_with_recent_data()
    TestRealTimeTrigger().test_list_chest_data_valid_no_recent_data()
    TestRealTimeTrigger().test_list_finger_with_recent_data()
    TestRealTimeTrigger().test_list_finger_no_recent_data()
    TestRealTimeTrigger().test_list_health_input_valid_with_recent_data()
    TestRealTimeTrigger().test_list_health_input_valid_no_recent_data()
    TestRealTimeTrigger().test_list_invalid_missing_eventName()
