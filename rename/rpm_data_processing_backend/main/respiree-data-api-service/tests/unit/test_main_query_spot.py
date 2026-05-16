import requests
import boto3

import json
import os
import pandas as pd
import sys
from pathlib import Path
from decimal import Decimal
import numpy as np
import pytest
from datetime import datetime

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from configs import secrets
from all_functions import lib_settings as settings
from all_functions import main_query

from tests.unit.utils import (
    convert_floats_to_decimals,
    convert_nan,
    read_csv_data,
)

from all_functions.lib_settings import (
    table_health_input_name,
    table_data,
    table_spot_cache,
    table_device_readings
)
from lib_query import process_id_gateway_and_sensor_status

payload = json.dumps(secrets.auth_login)

event = {}
payload = json.dumps(secrets.auth_login)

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


# %% DynamoDB table

db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_table_data = boto3.resource("dynamodb").Table(table_data)
db_table_spot_cache = boto3.resource("dynamodb").Table(table_spot_cache)
db_table_device_readings = boto3.resource("dynamodb").Table(table_device_readings)


# %%

"""test output for signal_quality is -1 if input contains null signal_quality_status"""


def test_case_1():
    # test user id is -1
    user_id = "-1"
    # dateTime under test_data is "2023-05-09 03:50:27"
    event = {
        "path": "/dev/query/spot",
        "queryStringParameters": {
            "id": user_id,
            "date_time": "2023-05-09T03:50:27",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}

    event["headers"] = headers

    filepath_input = os.path.join(
        ".",
        "tests",
        "unit",
        "test_data",
        "test_data_main_query_spot",
        "test_data_invalid.json",
    )
    with open(filepath_input, "r") as f1:
        input_data = json.load(f1)
        converted_data = convert_floats_to_decimals(input_data)
        if isinstance(converted_data, dict):
            table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
            table.put_item(Item=converted_data)
            response = main_query.lambda_handler(event, None)
            json_response = json.loads(response["body"])["response"]
            # timestamp index in given datapoint corresponds to timestamp input so get the first index of signal_quality_status
            assert json_response["history"]["signal_quality_status"][0] == -1
            table.delete_item(
                Key={
                    "userId": user_id,
                    "dateTimeServerReceived": converted_data["dateTimeServerReceived"],
                }
            )
        else:
            raise ValueError("Invalid data format. Expected a dictionary.")


"""test case for valid signal quality input which should give corresponding output"""


def test_case_2():
    # test user id is -1
    user_id = "-1"
    # dateTime under test_data is "2023-05-09 03:50:27"
    event = {
        "path": "/dev/query/spot",
        "queryStringParameters": {
            "id": user_id,
            "date_time": "2023-06-09T03:50:27",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}

    event["headers"] = headers

    filepath_input = os.path.join(
        ".",
        "tests",
        "unit",
        "test_data",
        "test_data_main_query_spot",
        "test_data_valid.json",
    )
    with open(filepath_input, "r") as f1:
        input_data = json.load(f1)
        converted_data = convert_floats_to_decimals(input_data)
        if isinstance(converted_data, dict):
            table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
            table.put_item(Item=converted_data)
            response = main_query.lambda_handler(event, None)
            json_response = json.loads(response["body"])["response"]
            # timestamp index in given datapoint corresponds to timestamp input so get the first index of signal_quality_status
            assert json_response["history"]["signal_quality_status"][0] == "Good"
            table.delete_item(
                Key={
                    "userId": user_id,
                    "dateTimeServerReceived": converted_data["dateTimeServerReceived"],
                }
            )
        else:
            raise ValueError("Invalid data format. Expected a dictionary.")


"""test case for recordServerReceived for less than 1000 input which should give corresponding output of -1"""


def test_case_3():
    # test user id is -1
    user_id = "-1"
    # dateTime under test_data is "2023-05-09 03:50:27"
    event = {
        "path": "/dev/query/spot",
        "queryStringParameters": {
            "id": user_id,
            "date_time": "2023-06-09T03:50:27",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}

    event["headers"] = headers

    filepath_input = os.path.join(
        ".",
        "tests",
        "unit",
        "test_data",
        "test_data_main_query_spot",
        "test_data_1000_records.json",
    )
    with open(filepath_input, "r") as f1:
        input_data = json.load(f1)
        converted_data = convert_floats_to_decimals(input_data)
        if isinstance(converted_data, dict):
            table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
            table.put_item(Item=converted_data)
            response = main_query.lambda_handler(event, None)
            json_response = json.loads(response["body"])["response"]
            assert json_response["history"]["skin_contact"][0] == -1
            table.delete_item(
                Key={
                    "userId": user_id,
                    "dateTimeServerReceived": converted_data["dateTimeServerReceived"],
                }
            )
        else:
            raise ValueError("Invalid data format. Expected a dictionary.")


def test_case_4():
    """
    # chest sensor_onskin_status == -1
    # chest sensor_onskin_status == 0
    # chest sensor_onskin_status == 1
    # finger sensor_onskin_status == -1
    # finger sensor_onskin_status == 0
    # finger sensor_onskin_status == 1
    """

    # test user id is -1
    user_id = "-1"
    event = {
        "path": "/dev/query/spot",
        "queryStringParameters": {
            "id": user_id,
            "date_time": "2023-05-09T13:01:34",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}
    event["headers"] = headers

    # init
    csv_fname = os.path.join("test_data_main_query_spot", "test_case_004.csv")

    df_test_case = read_csv_data(csv_fname)

    list_pk = []
    list_sk = []

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]

        # convert df to dict
        dict_data = current_row.to_dict("records")[0]

        # convert float to decimal
        converted_data = convert_floats_to_decimals(dict_data)

        converted_data = convert_nan(converted_data, "remove")
        # converted_data = convert_nan(converted_data, "nan")

        converted_data["userId"] = str(converted_data["userId"])
        assert (
            isinstance(converted_data, dict) == True
        ), f"data format is incorrect. sample_number = {current_row['sample_number'][0]}"

        # ## put item to DB spot cache
        table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
        table.put_item(Item=converted_data)

        list_pk.append(converted_data["userId"])
        list_sk.append(converted_data["dateTimeServerReceived"])

    # query spot cache data
    response = main_query.lambda_handler(event, None)
    json_response = json.loads(response["body"])["response"]["history"]

    # assert response
    for i in range(len(df_test_case)):

        current_row = df_test_case.iloc[i]

        # extract expected outcome
        expected_spot_skin_contact_status = current_row["expected_sensor_onskin_status"]
        expected_spot_signal_quality_status = str(
            current_row["expected_signal_quality_status"]
        )
        expected_spot_datetime = current_row["expected_dateTime"]
        expected_rr = current_row["expected_rr"]
        expected_hr = current_row["expected_hr"]
        expected_spo2 = current_row["expected_spo2"]
        expected_rrtd = current_row["expected_rrtd"]

        if isinstance(expected_spot_datetime, str):
            expected_dt = datetime.strptime(expected_spot_datetime, "%Y-%m-%d %H:%M:%S")
        timestamps = [
            datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
            for ts in json_response["timestamp"]
        ]
        index_response = timestamps.index(expected_dt)

        current_signal_quality_status = str(
            json_response["signal_quality_status"][index_response]
        )
        current_skin_contact = str(json_response["skin_contact"][index_response])
        current_datetime = json_response["timestamp"][index_response]
        current_rr = json_response["RR"][index_response]
        current_hr = json_response["HR"][index_response]
        current_spo2 = json_response["SpO2"][index_response]
        current_rrtd = json_response["RR_TD"][index_response]

        # assert
        assert current_signal_quality_status == expected_spot_signal_quality_status
        assert current_skin_contact == expected_spot_skin_contact_status
        assert current_datetime == expected_spot_datetime
        assert current_rr == expected_rr
        assert current_hr == expected_hr
        assert current_spo2 == expected_spo2
        assert current_rrtd == expected_rrtd

    # delete record
    for i in range(len(list_pk)):
        table.delete_item(
            Key={"userId": list_pk[i], "dateTimeServerReceived": list_sk[i]}
        )


def test_case_5():
    """
    issue: https://github.com/Respiree/rpm_data_processing_backend/issues/257
    verify that there are RR_sd, HR_sd, and SpO2_sd
    """

    # test user id is -1
    user_id = "-1"
    event = {
        "path": "/dev/query/spot",
        "queryStringParameters": {
            "id": user_id,
            "date_time": "2023-05-09T13:01:34",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}
    event["headers"] = headers

    # init
    csv_fname = os.path.join("test_data_main_query_spot", "test_case_005.csv")

    df_test_case = read_csv_data(csv_fname)

    list_pk = []
    list_sk = []

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]

        # convert df to dict
        dict_data = current_row.to_dict("records")[0]

        # convert float to decimal
        converted_data = convert_floats_to_decimals(dict_data)
        converted_data["userId"] = str(converted_data["userId"])
        assert (
            isinstance(converted_data, dict) == True
        ), f"data format is incorrect. sample_number = {current_row['sample_number'][0]}"

        # ## put item to DB spot cache
        table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
        table.put_item(Item=converted_data)

        list_pk.append(converted_data["userId"])
        list_sk.append(converted_data["dateTimeServerReceived"])

    # query spot cache data
    response = main_query.lambda_handler(event, None)
    json_response = json.loads(response["body"])["response"]["history"]

    # assert response
    for i in range(len(df_test_case)):

        current_row = df_test_case.iloc[i]

        # extract expected outcome
        expected_spot_skin_contact_status = current_row["expected_sensor_onskin_status"]
        expected_spot_signal_quality_status = str(
            current_row["expected_signal_quality_status"]
        )
        expected_spot_datetime = current_row["expected_dateTime"]
        expected_spot_RR = current_row["expected_RR"]
        expected_spot_RR_sd = current_row["expected_RR_sd"]
        expected_spot_HR = current_row["expected_HR"]
        expected_spot_HR_sd = current_row["expected_HR_sd"]
        expected_spot_SpO2 = current_row["expected_SpO2"]
        expected_spot_SpO2_sd = current_row["expected_SpO2_sd"]

        if isinstance(expected_spot_datetime, str):
            expected_dt = datetime.strptime(expected_spot_datetime, "%Y-%m-%d %H:%M:%S")
        timestamps = [
            datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
            for ts in json_response["timestamp"]
        ]
        index_response = timestamps.index(expected_dt)

        # extarct computed metrics
        current_signal_quality_status = str(
            json_response["signal_quality_status"][index_response]
        )
        current_skin_contact = str(json_response["skin_contact"][index_response])
        current_datetime = json_response["timestamp"][index_response]
        current_RR = json_response["RR"][index_response]
        current_RR_sd = json_response["RR_sd"][index_response]
        current_HR = json_response["HR"][index_response]
        current_HR_sd = json_response["HR_sd"][index_response]
        current_SpO2 = json_response["SpO2"][index_response]
        current_SpO2_sd = json_response["SpO2_sd"][index_response]

        # assert
        assert current_signal_quality_status == expected_spot_signal_quality_status
        assert current_skin_contact == expected_spot_skin_contact_status
        assert current_datetime == expected_spot_datetime
        assert current_RR == expected_spot_RR
        assert current_RR_sd == expected_spot_RR_sd
        assert current_HR == expected_spot_HR
        assert current_HR_sd == expected_spot_HR_sd
        assert current_SpO2 == expected_spot_SpO2
        assert current_SpO2_sd == expected_spot_SpO2_sd

    # delete record
    for i in range(len(list_pk)):
        table.delete_item(
            Key={"userId": list_pk[i], "dateTimeServerReceived": list_sk[i]}
        )


def test_case_6():  # TODO:Than. test on finger data too
    """
    reference: https://github.com/Respiree/rpm_data_processing_backend/issues/190

    Summary
    - when sensor staus is not 'Good', spot table will not display any data (except RR_TD)
    """
    # test user id is -1
    user_id = "-1"
    event = {
        "path": "/dev/query/spot",
        "queryStringParameters": {
            "id": user_id,
            "date_time": "2023-06-09T03:50:27",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}
    event["headers"] = headers

    filepath = os.path.join(
        ".", "tests", "unit", "test_data", "test_data_main_query_spot", "test_case_006"
    )

    # read reference
    df = read_csv_data(os.path.join("test_data_main_query_spot", "test_case_006.csv"))

    list_pk = []
    list_sk = []

    # put item to DB
    for fname in df.filename:
        # load data
        temp_file = os.path.join(filepath, fname)
        with open(temp_file, "r") as f:
            data = json.load(f)

        # convert float to decimal
        converted_data = convert_floats_to_decimals(data)
        assert (
            isinstance(converted_data, dict) == True
        ), f"data format is incorrect. {fname}"

        # put item to DB spot cache
        table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
        table.put_item(Item=converted_data)

        list_pk.append(converted_data["userId"])
        list_sk.append(converted_data["dateTimeServerReceived"])

    # query spot cache data
    response = main_query.lambda_handler(event, None)
    json_response = json.loads(response["body"])["response"]["history"]

    # assert response
    for i in range(len(df)):

        index_response = len(json_response["skin_contact"]) - i - 1  # reverse

        current_row = df.iloc[i]

        current_filename = current_row["filename"]
        print(current_filename)

        # extract expected outcome
        expected_spot_skin_contact_status = current_row[
            "expected_spot_skin_contact_status"
        ]
        expected_spot_signal_quality_status = current_row[
            "expected_spot_signal_quality_status"
        ]
        expected_spot_rr = current_row["expected_spot_rr"]

        current_signal_quality_status = str(
            json_response["signal_quality_status"][index_response]
        )
        current_skin_contact = str(json_response["skin_contact"][index_response])
        current_rr = json_response["RR"][index_response]

        # assert
        assert current_signal_quality_status == expected_spot_signal_quality_status
        assert current_skin_contact == expected_spot_skin_contact_status
        assert current_rr == expected_spot_rr

    # delete record
    for i in range(len(list_pk)):
        table.delete_item(
            Key={"userId": list_pk[i], "dateTimeServerReceived": list_sk[i]}
        )


def test_case_7():  # TODO:Than. test on finger data too
    """
    reference: https://github.com/Respiree/rpm_data_processing_backend/issues/284
    chest data length is less than 1000, sensor_onskin_status must be -1
    """

    # test user id is -1
    user_id = "-1"
    event = {
        "path": "/dev/query/spot",
        "queryStringParameters": {
            "id": user_id,
            "date_time": "2023-09-11T10:07:35",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}
    event["headers"] = headers

    # init
    csv_fname = os.path.join("test_data_main_query_spot", "test_case_007.csv")

    df_test_case = read_csv_data(csv_fname)

    # convert RR from NaN to "nan"
    df_test_case["RR"].fillna(str("nan"), inplace=True)

    list_pk = []
    list_sk = []

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]

        # convert df to dict
        dict_data = current_row.to_dict("records")[0]

        # convert float to decimal
        converted_data = convert_floats_to_decimals(dict_data)
        converted_data["userId"] = str(converted_data["userId"])
        assert (
            isinstance(converted_data, dict) == True
        ), f"data format is incorrect. sample_number = {current_row['sample_number'][0]}"

        # ## put item to DB spot cache
        table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
        table.put_item(Item=converted_data)

        list_pk.append(converted_data["userId"])
        list_sk.append(converted_data["dateTimeServerReceived"])

    # query spot cache data
    response = main_query.lambda_handler(event, None)
    json_response = json.loads(response["body"])["response"]["history"]

    # assert response
    for i in range(len(df_test_case)):

        current_row = df_test_case.iloc[i]

        # extract expected outcome
        expected_spot_skin_contact_status = str(
            current_row["expected_sensor_onskin_status"]
        )
        expected_spot_signal_quality_status = str(
            current_row["expected_signal_quality_status"]
        )
        expected_spot_datetime = current_row["expected_dateTime"]
        expected_spot_RR = current_row["expected_RR"]
        expected_spot_RR_sd = current_row["expected_RR_sd"]
        expected_spot_HR = current_row["expected_HR"]
        expected_spot_HR_sd = current_row["expected_HR_sd"]
        expected_spot_SpO2 = current_row["expected_SpO2"]
        expected_spot_SpO2_sd = current_row["expected_SpO2_sd"]

        if isinstance(expected_spot_datetime, str):
            expected_dt = datetime.strptime(expected_spot_datetime, "%Y-%m-%d %H:%M:%S")
        timestamps = [
            datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
            for ts in json_response["timestamp"]
        ]
        index_response = timestamps.index(expected_dt)

        # extarct computed metrics
        current_signal_quality_status = str(
            json_response["signal_quality_status"][index_response]
        )
        current_skin_contact = str(json_response["skin_contact"][index_response])
        current_datetime = json_response["timestamp"][index_response]
        current_RR = json_response["RR"][index_response]
        current_RR_sd = json_response["RR_sd"][index_response]
        current_HR = json_response["HR"][index_response]
        current_HR_sd = json_response["HR_sd"][index_response]
        current_SpO2 = json_response["SpO2"][index_response]
        current_SpO2_sd = json_response["SpO2_sd"][index_response]

        # assert
        assert current_signal_quality_status == expected_spot_signal_quality_status
        assert current_skin_contact == expected_spot_skin_contact_status
        assert current_datetime == expected_spot_datetime
        assert current_RR == expected_spot_RR
        assert current_RR_sd == expected_spot_RR_sd
        assert current_HR == expected_spot_HR
        assert current_HR_sd == expected_spot_HR_sd
        assert current_SpO2 == expected_spot_SpO2
        assert current_SpO2_sd == expected_spot_SpO2_sd

    # delete record
    for i in range(len(list_pk)):
        table.delete_item(
            Key={"userId": list_pk[i], "dateTimeServerReceived": list_sk[i]}
        )


def test_case_8():
    # github issue #325 when finger data display_label is available (1,0)
    # test user id is -1
    user_id = "-1"
    event = {
        "path": "/dev/query/spot",
        "queryStringParameters": {
            "id": user_id,
            "date_time": "2023-05-09T13:01:34",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}
    event["headers"] = headers

    # init
    csv_fname = os.path.join("test_data_main_query_spot", "test_case_008.csv")

    df_test_case = read_csv_data(csv_fname)

    list_pk = []
    list_sk = []

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]

        # convert df to dict
        dict_data = current_row.to_dict("records")[0]

        # convert float to decimal
        converted_data = convert_floats_to_decimals(dict_data)

        converted_data = convert_nan(converted_data, "remove")
        # converted_data = convert_nan(converted_data, "nan")

        converted_data["userId"] = str(converted_data["userId"])
        assert (
            isinstance(converted_data, dict) == True
        ), f"data format is incorrect. sample_number = {current_row['sample_number'][0]}"

        # ## put item to DB spot cache
        table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
        table.put_item(Item=converted_data)

        list_pk.append(converted_data["userId"])
        list_sk.append(converted_data["dateTimeServerReceived"])

    # query spot cache data
    response = main_query.lambda_handler(event, None)
    json_response = json.loads(response["body"])["response"]["history"]

    # assert response
    for i in range(len(df_test_case)):

        current_row = df_test_case.iloc[i]

        # extract expected outcome
        expected_spot_skin_contact_status = current_row["expected_sensor_onskin_status"]
        expected_spot_datetime = current_row["expected_dateTime"]
        expected_hr = current_row["expected_hr"]
        expected_spo2 = current_row["expected_spo2"]

        if isinstance(expected_spot_datetime, str):
            expected_dt = datetime.strptime(expected_spot_datetime, "%Y-%m-%d %H:%M:%S")
        timestamps = [
            datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
            for ts in json_response["timestamp"]
        ]
        index_response = timestamps.index(expected_dt)

        current_signal_quality_status = str(
            json_response["signal_quality_status"][index_response]
        )
        current_skin_contact = str(json_response["skin_contact"][index_response])
        current_datetime = json_response["timestamp"][index_response]
        current_rr = json_response["RR"][index_response]
        current_hr = json_response["HR"][index_response]
        current_spo2 = json_response["SpO2"][index_response]

        # assert
        assert current_skin_contact == expected_spot_skin_contact_status
        assert current_datetime == expected_spot_datetime
        assert current_hr == expected_hr
        assert current_spo2 == expected_spo2

    # delete record
    for i in range(len(list_pk)):
        table.delete_item(
            Key={"userId": list_pk[i], "dateTimeServerReceived": list_sk[i]}
        )


def test_case_9():
    # github issue #325 when finger data display_label is not available
    # test user id is -1
    user_id = "-1"
    event = {
        "path": "/dev/query/spot",
        "queryStringParameters": {
            "id": user_id,
            "date_time": "2023-05-09T13:01:34",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}
    event["headers"] = headers

    # init
    csv_fname = os.path.join("test_data_main_query_spot", "test_case_009.csv")

    df_test_case = read_csv_data(csv_fname)

    list_pk = []
    list_sk = []

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]

        # convert df to dict
        dict_data = current_row.to_dict("records")[0]

        # convert float to decimal
        converted_data = convert_floats_to_decimals(dict_data)

        converted_data = convert_nan(converted_data, "remove")
        # converted_data = convert_nan(converted_data, "nan")

        converted_data["userId"] = str(converted_data["userId"])
        assert (
            isinstance(converted_data, dict) == True
        ), f"data format is incorrect. sample_number = {current_row['sample_number'][0]}"

        # ## put item to DB spot cache
        table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
        table.put_item(Item=converted_data)

        list_pk.append(converted_data["userId"])
        list_sk.append(converted_data["dateTimeServerReceived"])

    # query spot cache data
    response = main_query.lambda_handler(event, None)
    json_response = json.loads(response["body"])["response"]["history"]

    # assert response
    for i in range(len(json_response["skin_contact"])):

        index_response = len(json_response["skin_contact"]) - i - 1  # reverse

        current_row = df_test_case.iloc[i]

        # extract expected outcome
        expected_spot_skin_contact_status = current_row["expected_sensor_onskin_status"]
        expected_spot_datetime = current_row["expected_dateTime"]
        expected_hr = current_row["expected_hr"]
        expected_spo2 = current_row["expected_spo2"]

        if isinstance(expected_spot_datetime, str):
            expected_dt = datetime.strptime(expected_spot_datetime, "%Y-%m-%d %H:%M:%S")
        timestamps = [
            datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
            for ts in json_response["timestamp"]
        ]
        index_response = timestamps.index(expected_dt)

        current_signal_quality_status = str(
            json_response["signal_quality_status"][index_response]
        )
        current_skin_contact = str(json_response["skin_contact"][index_response])
        current_datetime = json_response["timestamp"][index_response]
        current_rr = json_response["RR"][index_response]
        current_hr = json_response["HR"][index_response]
        current_spo2 = json_response["SpO2"][index_response]

        # assert
        assert current_skin_contact == expected_spot_skin_contact_status
        assert current_datetime == expected_spot_datetime
        assert current_hr == expected_hr
        assert current_spo2 == expected_spo2

    # delete record
    for i in range(len(list_pk)):
        table.delete_item(
            Key={"userId": list_pk[i], "dateTimeServerReceived": list_sk[i]}
        )


def test_case_10():
    # check whether last_connection_chest or last_connection_finger is available in the spot response
    user_id = "-1"

    event = {
        "path": "/dev/query/spot",
        "queryStringParameters": {
            "id": user_id,
            "date_time": "2023-06-09T03:50:27",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}

    event["headers"] = headers

    filepath_input = os.path.join(
        ".",
        "tests",
        "unit",
        "test_data",
        "test_data_main_query_spot",
        "test_data_valid_chest.json",
    )
    with open(filepath_input, "r") as f1:
        input_data = json.load(f1)
        converted_data = convert_floats_to_decimals(input_data)
        if isinstance(converted_data, dict):
            table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
            table.put_item(Item=converted_data)
            response = main_query.lambda_handler(event, None)
            json_response = json.loads(response["body"])["response"]

            assert json_response["latest"]["last_connection_chest"] is not None

            table.delete_item(
                Key={
                    "userId": user_id,
                    "dateTimeServerReceived": converted_data["dateTimeServerReceived"],
                }
            )
        else:
            raise ValueError("Invalid data format. Expected a dictionary.")

    filepath_input = os.path.join(
        ".",
        "tests",
        "unit",
        "test_data",
        "test_data_main_query_spot",
        "test_data_valid_finger.json",
    )
    with open(filepath_input, "r") as f1:
        input_data = json.load(f1)
        converted_data = convert_floats_to_decimals(input_data)
        if isinstance(converted_data, dict):
            table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
            table.put_item(Item=converted_data)
            response = main_query.lambda_handler(event, None)
            json_response = json.loads(response["body"])["response"]

            assert json_response["latest"]["last_connection_finger"] is not None

            table.delete_item(
                Key={
                    "userId": user_id,
                    "dateTimeServerReceived": converted_data["dateTimeServerReceived"],
                }
            )
        else:
            raise ValueError("Invalid data format. Expected a dictionary.")


def convert_val_to_decimal(val):
    # Convert float values to Decimal
    if val is None:
        return None
    TWOPLACES = (
        Decimal(10) ** -2
    )  # fixed bug: https://stackoverflow.com/questions/73210189/dynamodb-inexact-class-decimal-inexact-class-decimal-rounded
    return Decimal(val).quantize(TWOPLACES)


class TestQuerySpot:

    def batch_write_items(self, table, items):
        with table.batch_writer() as batch:
            for item in items:
                item = {
                    k: v
                    for k, v in item.items()
                    if v is not None and not (isinstance(v, float) and np.isnan(v))
                }
                batch.put_item(Item=item)

    def batch_delete_sensor_data_items(self, table, df):
        items = df.to_dict(orient="records")
        with table.batch_writer() as batch:
            for item in items:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTime": item["dateTime"]}
                )

    def batch_delete_sensor_spot_cache_items(self, table, df):
        items = df.to_dict(orient="records")
        with table.batch_writer() as batch:
            for item in items:
                batch.delete_item(
                    Key={
                        "userId": item["userId"],
                        "dateTimeServerReceived": item["dateTimeServerReceived"],
                    }
                )

    def batch_delete_health_input_data_items(self, table, df):
        items = df.to_dict(orient="records")
        with table.batch_writer() as batch:
            for item in items:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )

    def convert_df_data_to_decimal(self, df):
        for col in df.columns:
            if col not in ["userId", "user_id"]:
                try:
                    df[col] = df[col].replace({float("nan"): None})
                    df[col] = df[col].apply(convert_val_to_decimal)
                except:
                    pass
        try:
            df["userId"] = df["userId"].astype(str)
        except:
            df["user_id"] = df["user_id"].astype(str)
        return df

    def read_dummy_valid_input_data(self):

        path = os.path.join(
            ".", "tests", "unit", "test_data", "test_data_main_query_spot"
        )
        if not os.path.exists(path):
            path = os.path.join(".", "test_data", "test_data_main_query_spot")

        df_sensor_data = pd.read_csv(
            os.path.join(path, "TestQuerySpot_valid_input_sensor_data.csv")
        )
        df_expected_historical_spot_data = pd.read_csv(
            os.path.join(
                path, "TestQuerySpot_valid_input_expected_historical_spot_data.csv"
            )
        )
        df_expected_latest_data = pd.read_csv(
            os.path.join(path, "TestQuerySpot_valid_input_expected_latest_data.csv")
        )

        return (
            df_sensor_data,
            df_expected_historical_spot_data,
            df_expected_latest_data,
        )

    def read_dummy_input_data_for_latest_data_from_sensor_case(self):

        path = os.path.join(
            ".", "tests", "unit", "test_data", "test_data_main_query_spot"
        )
        if not os.path.exists(path):
            path = os.path.join(".", "test_data", "test_data_main_query_spot")

        df_sensor_data = pd.read_csv(
            os.path.join(
                path, "TestQuerySpot_valid_latest_data_from_sensor_sensor_data.csv"
            )
        )
        df_health_input_data = pd.read_csv(
            os.path.join(
                path,
                "TestQuerySpot_valid_latest_data_from_sensor_health_input_data.csv",
            )
        )
        df_expected_latest_data = pd.read_csv(
            os.path.join(
                path,
                "TestQuerySpot_valid_latest_data_from_sensor_expected_latest_data.csv",
            )
        )

        return (
            df_sensor_data,
            df_health_input_data,
            df_expected_latest_data,
        )

    def read_dummy_input_data_for_latest_data_from_health_input_case(self):

        path = os.path.join(
            ".", "tests", "unit", "test_data", "test_data_main_query_spot"
        )
        if not os.path.exists(path):
            path = os.path.join(".", "test_data", "test_data_main_query_spot")

        df_sensor_data = pd.read_csv(
            os.path.join(
                path,
                "TestQuerySpot_valid_latest_data_from_health_input_sensor_data.csv",
            )
        )
        df_health_input_data = pd.read_csv(
            os.path.join(
                path,
                "TestQuerySpot_valid_latest_data_from_health_input_health_input_data.csv",
            )
        )
        df_expected_latest_data = pd.read_csv(
            os.path.join(
                path,
                "TestQuerySpot_valid_latest_data_from_health_input_expected_latest_data.csv",
            )
        )

        return (
            df_sensor_data,
            df_health_input_data,
            df_expected_latest_data,
        )


    def read_dummy_input_data_for_not_all_health_input_available_case(self):

        path = os.path.join(
            ".", "tests", "unit", "test_data", "test_data_main_query_spot"
        )
        if not os.path.exists(path):
            path = os.path.join(".", "test_data", "test_data_main_query_spot")

        df_health_input_data = pd.read_csv(
            os.path.join(
                path,
                "TestQuerySpot_test_not_all_health_input_available_health_input_data.csv",
            )
        )
        df_expected_latest_data = pd.read_csv(
            os.path.join(
                path,
                "TestQuerySpot_test_not_all_health_input_available_expected_latest_data.csv",
            )
        )

        return (
            df_health_input_data,
            df_expected_latest_data,
        )

    @pytest.fixture(autouse=True)
    def setup(self):
        # setup code
        df_sensor_data_1, _, _ = self.read_dummy_valid_input_data()
        df_sensor_data_1 = self.convert_df_data_to_decimal(df_sensor_data_1)
        self.batch_write_items(
            db_table_data, df_sensor_data_1.to_dict(orient="records")
        )
        self.batch_write_items(
            db_table_spot_cache, df_sensor_data_1.to_dict(orient="records")
        )

        df_sensor_data_2, df_health_input_data_2, _ = (
            self.read_dummy_input_data_for_latest_data_from_sensor_case()
        )
        df_sensor_data_2 = self.convert_df_data_to_decimal(df_sensor_data_2)
        df_health_input_data_2 = self.convert_df_data_to_decimal(df_health_input_data_2)
        self.batch_write_items(
            db_table_data, df_sensor_data_2.to_dict(orient="records")
        )
        self.batch_write_items(
            db_table_spot_cache, df_sensor_data_2.to_dict(orient="records")
        )
        self.batch_write_items(
            db_table_health_input, df_health_input_data_2.to_dict(orient="records")
        )

        df_sensor_data_3, df_health_input_data_3, _ = (
            self.read_dummy_input_data_for_latest_data_from_health_input_case()
        )
        df_sensor_data_3 = self.convert_df_data_to_decimal(df_sensor_data_3)
        df_health_input_data_3 = self.convert_df_data_to_decimal(df_health_input_data_3)
        self.batch_write_items(
            db_table_data, df_sensor_data_3.to_dict(orient="records")
        )
        self.batch_write_items(
            db_table_spot_cache, df_sensor_data_3.to_dict(orient="records")
        )
        self.batch_write_items(
            db_table_health_input, df_health_input_data_3.to_dict(orient="records")
        )


        df_health_input_data_4, _ = self.read_dummy_input_data_for_not_all_health_input_available_case()
        df_health_input_data_4 = self.convert_df_data_to_decimal(df_health_input_data_4)
        self.batch_write_items(
            db_table_health_input, df_health_input_data_4.to_dict(orient="records")
        )


        yield

        # teardown code
        self.batch_delete_sensor_data_items(db_table_data, df_sensor_data_1)
        self.batch_delete_sensor_spot_cache_items(db_table_spot_cache, df_sensor_data_1)

        self.batch_delete_sensor_data_items(db_table_data, df_sensor_data_2)
        self.batch_delete_sensor_spot_cache_items(db_table_spot_cache, df_sensor_data_2)
        self.batch_delete_health_input_data_items(
            db_table_health_input, df_health_input_data_2
        )

        self.batch_delete_sensor_data_items(db_table_data, df_sensor_data_3)
        self.batch_delete_sensor_spot_cache_items(db_table_spot_cache, df_sensor_data_3)
        self.batch_delete_health_input_data_items(
            db_table_health_input, df_health_input_data_3
        )

        self.batch_delete_health_input_data_items(
            db_table_health_input, df_health_input_data_4
        )

    def __assert_output_historical(self, spot, expected):

        assert (spot["RR"] == expected["RR"]).all(), "wrong RR"
        assert (spot["HR"] == expected["HR"]).all(), "wrong HR"
        assert (spot["SpO2"] == expected["SpO2"]).all(), "wrong SpO2"
        assert (spot["RR_TD"] == expected["RR_TD"]).all(), "wrong RR_TD"
        assert (
            spot["body_temperature"] == expected["body_temperature"]
        ).all(), "wrong body_temperature"
        assert (
            spot["skin_temperature"] == expected["skin_temperature"]
        ).all(), "wrong skin_temperature"
        assert (spot["mode"] == expected["mode"]).all(), "wrong mode"
        assert (spot["battery"] == expected["battery"]).all(), "wrong battery"
        assert (
            spot["skin_contact"] == expected["skin_contact"]
        ).all(), "wrong skin_contact"
        assert (
            spot["signal_quality_status"] == expected["signal_quality_status"]
        ).all(), "wrong signal_quality_status"
        assert (spot["timestamp"] == expected["timestamp"]).all(), "wrong timestamp"

    def __assert_output_latest(self, latest, expected):

        assert (latest["HR"] == expected["HR"]).all(), "wrong latest HR"
        assert (latest["RR"] == expected["RR"]).all(), "wrong latest RR"
        assert (latest["SpO2"] == expected["SpO2"]).all(), "wrong latest SpO2"
        assert (
            latest["body_temperature"] == expected["body_temperature"]
        ).all(), "wrong latest body_temperature"
        assert (
            latest["last_connection_chest"] == expected["last_connection_chest"]
        ).all(), "wrong latest last_connection_chest"
        assert (
            latest["last_connection_finger"] == expected["last_connection_finger"]
        ).all(), "wrong latest last_connection_finger"
        assert (
            latest["is_manual_submission_rr"] == expected["is_manual_submission_rr"]
        ).all(), "wrong latest is_manual_submission_rr"
        assert (
            latest["is_manual_submission_hr"] == expected["is_manual_submission_hr"]
        ).all(), "wrong latest is_manual_submission_hr"
        assert (
            latest["is_manual_submission_spo2"] == expected["is_manual_submission_spo2"]
        ).all(), "wrong latest is_manual_submission_spo2"
        assert (
            latest["is_manual_submission_body_temp"]
            == expected["is_manual_submission_body_temp"]
        ).all(), "wrong latest is_manual_submission_body_temp"

        assert (
            latest["timestamp_rr"] == expected["timestamp_rr"]
        ).all(), "wrong latest timestamp_rr"
        assert (
            latest["timestamp_hr"] == expected["timestamp_hr"]
        ).all(), "wrong latest timestamp_hr"
        assert (
            latest["timestamp_spo2"] == expected["timestamp_spo2"]
        ).all(), "wrong latest timestamp_spo2"
        assert (
            latest["timestamp_body_temperature"]
            == expected["timestamp_body_temperature"]
        ).all(), "wrong latest timestamp_body_temperature"
        assert (
            latest["timestamp_bp_sys"] == expected["timestamp_bp_sys"]
        ).all(), "wrong latest timestamp_bp_sys"
        assert (
            latest["timestamp_bp_dia"] == expected["timestamp_bp_dia"]
        ).all(), "wrong latest timestamp_bp_dia"


        # check that there is no np.int8, np.int16, np.int32, np.int64
        for key in latest.keys():
            assert not isinstance(latest[key], (np.int8, np.int16, np.int32, np.int64)), f"latest spot {key} is not int"
                

    def test_query_spot_valid(self):

        # valid input
        event = {
            "path": "/dev/query/spot",
            "queryStringParameters": {
                "id": "-1",
                "date_time": "2001-05-08T13:01:42",
                "utc_offset": "+08:00",
            },
        }

        _, df_expected_historical_spot_data, df_expected_latest_data = (
            self.read_dummy_valid_input_data()
        )

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        # expect history and latest keys
        assert {"latest", "history"}.issubset(
            response.keys()
        ), "'latest' or 'history' is not in the response"

        # Sort by 'listtime' in descending order
        df_expected_historical_spot_data = df_expected_historical_spot_data.sort_values(
            by="timestamp", ascending=False
        )
        self.__assert_output_historical(
            response["history"], df_expected_historical_spot_data
        )
        self.__assert_output_latest(response["latest"], df_expected_latest_data)

    def test_query_spot_valid_with_health_input_latest_data_from_sensor(self):

        # valid input
        event = {
            "path": "/dev/query/spot",
            "queryStringParameters": {
                "id": "-2",
                "date_time": "2001-06-08T13:01:36",
                "utc_offset": "+08:00",
            },
        }

        _, _, df_expected_latest_data = (
            self.read_dummy_input_data_for_latest_data_from_sensor_case()
        )

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        # expect history and latest keys
        assert {"latest", "history"}.issubset(
            response.keys()
        ), "'latest' or 'history' is not in the response"
        self.__assert_output_latest(response["latest"], df_expected_latest_data)

    def test_query_spot_valid_with_health_input_latest_data_from_health_input(self):

        # valid input
        event = {
            "path": "/dev/query/spot",
            "queryStringParameters": {
                "id": "-3",
                "date_time": "2001-07-08T13:01:35",
                "utc_offset": "+08:00",
            },
        }

        _, _, df_expected_latest_data = (
            self.read_dummy_input_data_for_latest_data_from_health_input_case()
        )

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        # expect history and latest keys
        assert {"latest", "history"}.issubset(
            response.keys()
        ), "'latest' or 'history' is not in the response"
        self.__assert_output_latest(response["latest"], df_expected_latest_data)

    def test_query_spot_invalid_wrong_timestamp_format(self):

        # test with invalid input, wrong timestamp format
        event = {
            "path": "/dev/query/spot",
            "queryStringParameters": {
                "id": "0",
                "date_time": "2023-03-09 03:05:59",
                "utc_offset": "+08:00",
            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        with pytest.raises(ValueError):
            response = main_query.lambda_handler(event, None)

    def test_query_spot_invalid_missing_parameters(self):

        # test with invalid input, missing date_time and id
        event = {
            "path": "/dev/query/spot",
            "queryStringParameters": {
                "utc_offset": "+08:00",
            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        with pytest.raises(UnboundLocalError):
            response = main_query.lambda_handler(event, None)

    def test_query_spot_chest_sqa_and_skin_contact(self):
        """
        - RR = 10, SQA = Good, SC = 1
        - RR = 11, SQA = Good, SC = 0
        - RR = 12, SQA = Good, SC = -1
        - RR = 13, SQA = Moderate, SC = 1
        - RR = 14, SQA = Moderate, SC = 0
        - RR = 15, SQA = Moderate, SC = -1
        - RR = 16, SQA = Poor, SC = 1
        - RR = 17, SQA = Poor, SC = 0
        - RR = 18, SQA = Poor, SC = -1
        - RR = 19, SQA = Motion, SC = 1
        - RR = 20, SQA = Motion, SC = 0
        - RR = 21, SQA = Motion, SC = -1
        """

        # test user id is -1
        user_id = "-21"
        event = {
            "path": "/dev/query/spot",
            "queryStringParameters": {
                "id": user_id,
                "date_time": "2000-05-08T13:01:34",
                "utc_offset": "+08:00",
            },
        }

        event["headers"] = {"Authorization": f"Bearer {token}"}

        # init
        csv_fname = os.path.join("test_data_main_query_spot", "TestQuerySpotChest.csv")

        df_test_case = read_csv_data(csv_fname)

        list_pk = []
        list_sk = []

        # dict_data = df_test_case.to_dict("records")

        for i in range(1, len(df_test_case) + 1):
            current_row = df_test_case.loc[df_test_case["sample_number"] == i]

            # convert df to dict
            dict_data = current_row.to_dict("records")[0]

            # convert float to decimal
            converted_data = convert_floats_to_decimals(dict_data)

            converted_data = convert_nan(converted_data, "remove")
            # converted_data = convert_nan(converted_data, "nan")

            converted_data["userId"] = str(converted_data["userId"])
            assert (
                isinstance(converted_data, dict) == True
            ), f"data format is incorrect. sample_number = {current_row['sample_number'][0]}"

            # ## put item to DB spot cache
            table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
            table.put_item(Item=converted_data)

            list_pk.append(converted_data["userId"])
            list_sk.append(converted_data["dateTimeServerReceived"])

        # query spot cache data
        response = main_query.lambda_handler(event, None)
        json_response = json.loads(response["body"])["response"]["history"]

        # assert response
        for i in range(len(json_response["skin_contact"])):

            index_response = len(json_response["skin_contact"]) - i - 1  # reverse

            current_row = df_test_case.iloc[i]

            # extract expected outcome
            expected_spot_skin_contact_status = current_row[
                "expected_sensor_onskin_status"
            ]
            expected_spot_signal_quality_status = str(
                current_row["expected_signal_quality_status"]
            )
            expected_spot_datetime = current_row["expected_dateTime"]
            expected_rr = current_row["expected_rr"]
            expected_rrtd = current_row["expected_rrtd"]

            current_signal_quality_status = str(
                json_response["signal_quality_status"][index_response]
            )
            current_skin_contact = str(json_response["skin_contact"][index_response])
            current_datetime = json_response["timestamp"][index_response]
            current_rr = json_response["RR"][index_response]
            current_rrtd = json_response["RR_TD"][index_response]

            # assert
            assert (
                current_signal_quality_status == expected_spot_signal_quality_status
            ), f"mismatched signal quality status. result is {current_signal_quality_status} but expect {expected_spot_signal_quality_status}"
            assert (
                current_skin_contact == expected_spot_skin_contact_status
            ), f"mismatched skin contact. result is {current_skin_contact} but expect {expected_spot_skin_contact_status}"
            assert (
                current_datetime == expected_spot_datetime
            ), f"mismatched datetime. result is {current_datetime} but expect {expected_spot_datetime}"
            assert (
                current_rr == expected_rr
            ), f"mismatched RR. result is {current_rr} but expect {expected_rr}"
            assert (
                current_rrtd == expected_rrtd
            ), f"mismatched RR TD. result is {current_rrtd} but expect {expected_rrtd}"

        # delete record
        for i in range(len(list_pk)):
            table.delete_item(
                Key={"userId": list_pk[i], "dateTimeServerReceived": list_sk[i]}
            )
    
    def test_not_all_health_input_available(self):
        # github issue: https://github.com/Respiree/rpm_data_processing_backend/issues/459

        event = {
            "path": "/dev/query/spot",
            "queryStringParameters": {
                "id": "-21",
                "date_time": "2000-09-17T07:50:36",
                "utc_offset": "+08:00",
            },
        }

        _, df_expected_latest_data = self.read_dummy_input_data_for_not_all_health_input_available_case()

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        # expect history and latest keys
        assert {"latest", "history"}.issubset(
            response.keys()
        ), "'latest' or 'history' is not in the response"
        self.__assert_output_latest(response["latest"], df_expected_latest_data)


def test_process_id_gateway_and_sensor_status():

    ''' test process_id_gateway_and_sensor_status '''

    # response from endpoint https://devenv1.respiree.com/api/data-server/patient-devices

    input_data = {
        "sensors": [
            {
                "id": "c5358d6e-51e8-45e0-92d9-6a65e3e006d4",
                "name": "1117D",
                "macId": "80e1261d4cf3",
                "fwVersion": None,
                "sensorType": "HR",
                "pollingTimeInSeconds": 125,
                "battery": None,
                "totalCycleTime": 900,
                "chestRecords": 2000,
                "fingerRecords": 3000,
                "maxDatasetStored": 0,
                "maxDatasetFlushed": 0,
                "isAvailable": False,
                "isActive": True,
                "lastConnectionTime": '2025-04-09T06:04:22.000Z',
                "registeredTime": "2025-03-25T03:00:23.000Z",
                "isRegistered": True,
                "lastProcessedState": "pair",
                "processedStateStatus": "success",
                "sensorState": "assign",
                "sensorStateStatus": "success",
                "connectionMode": "gateway_mode",
                "isPaired": True,
                "unassignRequest": False,
                "unassignRequestByUserId": None,
                "patientDeviceRegistration": True,
                "createdAt": "2025-03-25T02:42:13.049Z",
                "createdBy": None,
                "updatedAt": "2025-03-25T03:00:23.162Z",
                "updatedBy": None,
                "deletedAt": None,
                "deletedBy": None,
                "gatewayId": "e4ca5fd7-8ab9-4fbd-ad54-78d6b59fbde2",
                "patientId": -1,
                "organizationId": "d5e822dc-4844-43bc-8f45-f106953976d3",
                "gateway": {
                    "id": "e4ca5fd7-8ab9-4fbd-ad54-78d6b59fbde2",
                    "name": "AMG500_7FBE",
                    "macId": "c049eff57fbe",
                    "fwVersion": "3.1.0rc5.2a",
                    "isAvailable": False,
                    "isActive": True,
                    "isOnline": False,
                    "lastConnectionTime": '2025-04-09T06:04:22.000Z',
                    "registeredTime": "2025-03-24T08:45:04.000Z",
                    "isRegistered": True,
                    "unassignRequest": False,
                    "unassignRequestByUserId": None,
                    "type": "gateway",
                    "status": None,
                    "location": None,
                    "createdAt": "2024-12-17T07:58:03.606Z",
                    "createdBy": None,
                    "updatedAt": "2025-03-25T04:30:07.138Z",
                    "updatedBy": None,
                    "deletedAt": None,
                    "deletedBy": None,
                    "patientId": -1,
                    "organizationId": "d5e822dc-4844-43bc-8f45-f106953976d3",
                    "serverId": None,
                    "inProcessingState": False,
                },
            }
        ],
        "gateways": [
            {
                "id": "e4ca5fd7-8ab9-4fbd-ad54-78d6b59fbde2",
                "name": "AMG500_7FBE",
                "macId": "c049eff57fbe",
                "fwVersion": "3.1.0rc5.2a",
                "isAvailable": False,
                "isActive": True,
                "isOnline": False,
                "lastConnectionTime": "2025-03-25T04:30:07.000Z",
                "registeredTime": "2025-03-24T08:45:04.000Z",
                "isRegistered": True,
                "unassignRequest": False,
                "unassignRequestByUserId": None,
                "type": "gateway",
                "status": None,
                "location": None,
                "createdAt": "2024-12-17T07:58:03.606Z",
                "createdBy": None,
                "updatedAt": "2025-03-25T04:30:07.138Z",
                "updatedBy": None,
                "deletedAt": None,
                "deletedBy": None,
                "patientId": -1,
                "organizationId": "d5e822dc-4844-43bc-8f45-f106953976d3",
                "serverId": None,
                "inProcessingState": False,
                "sensors": [
                    {
                        "id": "c5358d6e-51e8-45e0-92d9-6a65e3e006d4",
                        "name": "1117D",
                        "macId": "80e1261d4cf3",
                        "fwVersion": None,
                        "sensorType": "HR",
                        "pollingTimeInSeconds": 125,
                        "battery": None,
                        "totalCycleTime": 900,
                        "chestRecords": 2000,
                        "fingerRecords": 3000,
                        "maxDatasetStored": 0,
                        "maxDatasetFlushed": 0,
                        "isAvailable": False,
                        "isActive": True,
                        "lastConnectionTime": '2025-04-09T06:04:22.000Z',
                        "registeredTime": "2025-03-25T03:00:23.000Z",
                        "isRegistered": True,
                        "lastProcessedState": "pair",
                        "processedStateStatus": "success",
                        "sensorState": "assign",
                        "sensorStateStatus": "success",
                        "connectionMode": "gateway_mode",
                        "isPaired": True,
                        "unassignRequest": False,
                        "unassignRequestByUserId": None,
                        "patientDeviceRegistration": True,
                        "createdAt": "2025-03-25T02:42:13.049Z",
                        "createdBy": None,
                        "updatedAt": "2025-03-25T03:00:23.162Z",
                        "updatedBy": None,
                        "deletedAt": None,
                        "deletedBy": None,
                        "gatewayId": "e4ca5fd7-8ab9-4fbd-ad54-78d6b59fbde2",
                        "patientId": -1,
                        "organizationId": "d5e822dc-4844-43bc-8f45-f106953976d3",
                    }
                ],
            }
        ],
    }

    gateway_status, last_gateway_connection, sensor_status, last_sensor_connection, two_sensor_mode = process_id_gateway_and_sensor_status(input_data,
        settings.check_gateway_if_online_within,
        settings.check_sensor_if_online_within)

    assert ( gateway_status == 0), "Mismatch in gateway_status"
    assert ( last_gateway_connection == '2025-03-25T04:30:07'), "Mismatch in last_gateway_connection"
    assert ( sensor_status == {'HR': 0}), "Mismatch in sensor_status"
    assert ( two_sensor_mode == True), "Mismatch in two_sensor_mode"

class TestLatestBPReadingsInSpot:
    """test latest bp values of spot api"""

    def test_latest_bp_with_bp_device_data_only(self):
        """test latest bp values of spot api  if only data from bp device is present """

        user_id = '-14'

        bp_device_data = {
         "pk": f"{user_id}#bp-device",
         "datetime": "2025-06-30 09:41:59",
         "bp_dia": 30,
         "bp_sys": 40,
         "user_id": user_id
        }
        db_table_device_readings.put_item(Item=bp_device_data)

        event = {
            "path": "/dev/query/spot",
            "queryStringParameters": {
                "id": "-14",
                "date_time": "2001-06-08T13:01:36",
            },
        }
        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}
        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        key = {"pk": bp_device_data["pk"], "datetime": bp_device_data["datetime"]}
        db_table_device_readings.delete_item(Key=key)

        assert "latest" in response, "latest not found in response"
        assert response["latest"]['BP_Sys'] == 40, "incorrect BP_Sys"
        assert response["latest"]['BP_Dia'] == 30, "incorrect BP_Dia"
        assert response["latest"]['timestamp_bp_sys'] == '2025-06-30 09:41:59', "incorrect timestamp_bp_sys"
        assert response["latest"]['timestamp_bp_dia'] == '2025-06-30 09:41:59', "incorrect timestamp_bp_dia"
        assert response["latest"]['is_manual_submission_bp_sys'] == 0, "incorrect is_manual_submission_bp_sys"
        assert response["latest"]['is_manual_submission_bp_dia'] == 0, "incorrect is_manual_submission_bp_dia"


    def test_latest_bp_with_mhi_data_only(self):
        """test latest bp values of spot api  if only data from mhi is present """

        user_id = '-14'

        mhi_data = {
         "user_id": user_id,
         "datetime": "2025-08-07 10:07:00",
         "data_bp_dia": 80,
         "data_bp_sys": 140,
         "datetime_server_received": "2025-08-07 11:27:47"
        }
        db_table_health_input.put_item(Item=mhi_data)

        event = {
            "path": "/dev/query/spot",
            "queryStringParameters": {
                "id": "-14",
                "date_time": "2001-06-08T13:01:36",
            },
        }
        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}
        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        key = {"user_id": mhi_data["user_id"], "datetime": mhi_data["datetime"]}
        db_table_health_input.delete_item(Key=key)

        assert "latest" in response, "latest not found in response"
        assert response["latest"]['BP_Sys'] == 140, "incorrect BP_Sys"
        assert response["latest"]['BP_Dia'] == 80, "incorrect BP_Dia"
        assert response["latest"]['timestamp_bp_sys'] == '2025-08-07 10:07:00', "incorrect timestamp_bp_sys"
        assert response["latest"]['timestamp_bp_dia'] == '2025-08-07 10:07:00', "incorrect timestamp_bp_dia"
        assert response["latest"]['is_manual_submission_bp_sys'] == 1, "incorrect is_manual_submission_bp_sys"
        assert response["latest"]['is_manual_submission_bp_dia'] == 1, "incorrect is_manual_submission_bp_dia"

    def test_latest_bp_with_mhi_and_bp_device_data(self):
        """test latest bp values of spot api  if both data from mhi & bp device are present """

        user_id = '-14'

        mhi_data = {
         "user_id": user_id,
         "datetime": "2025-08-07 10:07:00",
         "data_bp_dia": 80,
         "data_bp_sys": 140,
         "datetime_server_received": "2025-08-07 11:27:47"
        }
        db_table_health_input.put_item(Item=mhi_data)

        bp_device_data = {
         "pk": f"{user_id}#bp-device",
         "datetime": "2025-06-30 09:41:59",
         "bp_dia": 30,
         "bp_sys": 40,
         "user_id": user_id
        }
        db_table_device_readings.put_item(Item=bp_device_data)

        event = {
            "path": "/dev/query/spot",
            "queryStringParameters": {
                "id": "-14",
                "date_time": "2001-06-08T13:01:36",
            },
        }
        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}
        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        key = {"user_id": mhi_data["user_id"], "datetime": mhi_data["datetime"]}
        db_table_health_input.delete_item(Key=key)
        key = {"pk": bp_device_data["pk"], "datetime": bp_device_data["datetime"]}
        db_table_device_readings.delete_item(Key=key)

        assert "latest" in response, "latest not found in response"
        assert response["latest"]['BP_Sys'] == 140, "incorrect BP_Sys"
        assert response["latest"]['BP_Dia'] == 80, "incorrect BP_Dia"
        assert response["latest"]['timestamp_bp_sys'] == '2025-08-07 10:07:00', "incorrect timestamp_bp_sys"
        assert response["latest"]['timestamp_bp_dia'] == '2025-08-07 10:07:00', "incorrect timestamp_bp_dia"
        assert response["latest"]['is_manual_submission_bp_sys'] == 1, "incorrect is_manual_submission_bp_sys"
        assert response["latest"]['is_manual_submission_bp_dia'] == 1, "incorrect is_manual_submission_bp_dia"

    def test_latest_bp_with_no_mhi_and_bp_device_data(self):
        """test latest bp values of spot api  if no data from mhi & bp device are present """

        event = {
            "path": "/dev/query/spot",
            "queryStringParameters": {
                "id": "-14",
                "date_time": "2001-06-08T13:01:36",
            },
        }
        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}
        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        assert "latest" in response, "latest not found in response"
        assert response["latest"]['BP_Sys'] == -1, "incorrect BP_Sys"
        assert response["latest"]['BP_Dia'] == -1, "incorrect BP_Dia"
        assert response["latest"]['timestamp_bp_sys'] == -1, "incorrect timestamp_bp_sys"
        assert response["latest"]['timestamp_bp_dia'] == -1, "incorrect timestamp_bp_dia"
        assert response["latest"]['is_manual_submission_bp_sys'] == 0, "incorrect is_manual_submission_bp_sys"
        assert response["latest"]['is_manual_submission_bp_dia'] == 0, "incorrect is_manual_submission_bp_dia"

if __name__ == "__main__":
    test_case_1()
    test_case_2()
    test_case_3()
    test_case_4()  # when chest and finger sensor_onskin_status == -1,0,1
    test_case_5()  # verify that there are RR_sd, HR_sd, and SpO2_sd
    test_case_6()
    test_case_7()  # verify that sensor_onskin_status is -1
    test_case_8()  # when finger data display_label is available (-1,1,0)
    test_case_9()  # when finger data display_label is not available
    test_case_10()
    TestQuerySpot().test_query_spot_valid()
    TestQuerySpot().test_query_spot_valid_with_health_input_latest_data_from_sensor()
    TestQuerySpot().test_query_spot_valid_with_health_input_latest_data_from_health_input()
    TestQuerySpot().test_query_spot_invalid_wrong_timestamp_format()
    TestQuerySpot().test_query_spot_invalid_missing_parameters()
    TestQuerySpot().test_query_spot_chest_sqa_and_skin_contact()
    TestQuerySpot().test_not_all_health_input_available()
    test_process_id_gateway_and_sensor_status()
    TestLatestBPReadingsInSpot().test_latest_bp_with_bp_device_data_only()
    TestLatestBPReadingsInSpot().test_latest_bp_with_mhi_data_only()
    TestLatestBPReadingsInSpot().test_latest_bp_with_mhi_and_bp_device_data()
    TestLatestBPReadingsInSpot().test_latest_bp_with_no_mhi_and_bp_device_data()
