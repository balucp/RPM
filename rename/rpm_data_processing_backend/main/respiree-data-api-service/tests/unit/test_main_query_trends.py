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
from io import StringIO

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions import lib_settings as settings
from all_functions import main_query
from all_functions import main_real_time_trigger
from all_functions.lib_settings import (
    val_replace_NaN,
    table_data,
    table_metric_daily_cache,
    BOOL_DISPLAY_HR_FROM_CHEST_IN_TREND_MINUTES,
    UI_URL_REST_API_BASE,
    table_health_input_name,
    table_metric_hourly_cache,table_spot_cache,
    table_device_readings
)

from tests.unit.utils import (
    delete_record_from_table,
    read_csv_data,
    upload_record_to_dynamodb,
    batch_write_items,
)

from all_functions.lib_update_cache_incremental import (
    daily_start_stop_timeframe,
    handle_update_daily_cache,
    hourly_start_stop_timeframe,
    handle_update_hourly_cache,
)

from tests.unit.data.data_test_trends import *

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

# %% init params
db_table_data = boto3.resource("dynamodb").Table(table_data)
db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_table_metric_daily_cache = boto3.resource("dynamodb").Table(table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource('dynamodb').Table(table_metric_hourly_cache)
db_table_device_readings = boto3.resource("dynamodb").Table(table_device_readings)

val_nan = val_replace_NaN

# %% functions


def convert_floats_to_decimals(obj):
    if isinstance(obj, float):
        return Decimal(str(obj))
    elif isinstance(obj, dict):
        return {k: convert_floats_to_decimals(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [convert_floats_to_decimals(elem) for elem in obj]
    else:
        return obj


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


def read_dummy_sample(path):
    data = read_csv_data(path)
    data = data.sort_values("dateTime")
    return data


def read_exptected_output(path):
    data = read_csv_data(path)
    data = data.sort_values("dateTime")
    return data


def read_dummy_sample_and_expected_output(path_sample, path_expected_output):
    sample = read_dummy_sample(path_sample)
    sample["userId"] = sample["userId"].astype(str)

    expected = read_exptected_output(path_expected_output)

    return sample, expected


def upload_data_to_dynamodb(test_data):
    # Inject dummy data to DB
    for i in range(len(test_data)):
        upload_record_to_dynamodb(test_data, i + 1, db_table_data)


def upload_data_to_health_input(df):
    # Iterate over rows and remove columns with NaN values & insert to db
    for index, row in df.iterrows():
        cleaned_row = row.dropna().to_dict()
        converted_data = convert_floats_to_decimals(cleaned_row)
        db_table_health_input.put_item(Item=converted_data)


def upload_data_to_other_input(df):
    # Iterate over rows and remove columns with NaN values & insert to db
    for index, row in df.iterrows():
        cleaned_row = row.dropna().to_dict()
        converted_data = convert_floats_to_decimals(cleaned_row)
        db_table_device_readings.put_item(Item=converted_data)


def convert_to_decimal(val):
    # Convert float values to Decimal
    if val is None:
        return None
    TWOPLACES = (
        Decimal(10) ** -2
    )  # fixed bug: https://stackoverflow.com/questions/73210189/dynamodb-inexact-class-decimal-inexact-class-decimal-rounded
    return Decimal(val).quantize(TWOPLACES)


def upload_health_input_to_dynamodb(df, table):
    data_cols = [
        "data_bp_sys",
        "data_bp_dia",
        "data_weight",
        "data_blood_sugar",
        "data_rr",
        "data_hr",
        "data_spo2",
        "data_body_temp",
    ]
    # data_cols = ["data_bp_sys", "data_bp_dia"]

    for col in data_cols:
        df[col] = df[col].replace({float("nan"): None})
        df[col] = df[col].apply(convert_to_decimal)

    df["user_id"] = df["user_id"].astype(str)

    batch_write_items(table, df.to_dict(orient="records"))


def update_hourly_metric_cache(df,input_data_type):

    if input_data_type == 'sensor':

        user_id = str(df["userId"].iloc[0])
        for i in range(len(df)):
            start_date, stop_date = hourly_start_stop_timeframe(
                user_id=user_id, time_utc_str=df.iloc[i]["dateTime"]
            )
            handle_update_hourly_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )
    if input_data_type == 'health input':

        user_id = str(df["user_id"].iloc[0])
        for i in range(len(df)):
            start_date, stop_date = hourly_start_stop_timeframe(
                user_id=user_id, time_utc_str=df.iloc[i]["datetime"]
            )
            handle_update_hourly_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

    if input_data_type in ['other input', 'emr input']:

        user_id = str(df["pk"].iloc[0]).split('#')[0]
        for i in range(len(df)):
            start_date, stop_date = hourly_start_stop_timeframe(
                user_id=user_id, time_utc_str=df.iloc[i]["datetime"]
            )
            handle_update_hourly_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


def update_daily_metric_cache(df,input_data_type):
    if input_data_type == 'sensor':
        user_id = df["userId"].iloc[0]
        for i in range(len(df)):
            start_date, stop_date = daily_start_stop_timeframe(
                user_id=user_id, time_utc_str=df.iloc[i]["dateTime"]
            )
            handle_update_daily_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )
    if input_data_type == 'health input':
        user_id = str(df["user_id"].iloc[0])
        for i in range(len(df)):
            start_date, stop_date = daily_start_stop_timeframe(
                user_id=user_id, time_utc_str=df.iloc[i]["datetime"]
            )
            handle_update_daily_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )
    if input_data_type == 'other input':

        user_id = str(df["pk"].iloc[0]).split('#')[0]
        for i in range(len(df)):
            start_date, stop_date = daily_start_stop_timeframe(
                user_id=user_id, time_utc_str=df.iloc[i]["datetime"]
            )
            handle_update_daily_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


def clear_daily_metric_cache(df):

    user_id = df["userId"].iloc[0]
    for i in range(len(df)):
        start_date, stop_date = daily_start_stop_timeframe(
            user_id=user_id, time_utc_str=df.iloc[i]["dateTime"]
        )

        with db_table_metric_daily_cache.batch_writer() as batch:
            batch.delete_item(Key={'userId': user_id, 'dateTimeUpdated': start_date.strftime('%Y-%m-%d %H:%M:%S')})


def clear_hourly_metric_cache(df):

    user_id = df["userId"].iloc[0]
    for i in range(len(df)):
        start_date, stop_date = hourly_start_stop_timeframe(
            user_id=user_id, time_utc_str=df.iloc[i]["dateTime"]
        )

        with db_table_metric_hourly_cache.batch_writer() as batch:
            batch.delete_item(Key={'userId': user_id, 'dateTimeUpdated': start_date.strftime('%Y-%m-%d %H:%M:%S')})


"""main test case would be to verify if the output from existing query/trends function (only single id allowed) is the same for query/trends function (multiple id) for
a given id
"""
# TODO: assert response from multiple IDs
# TODO: clear dummy data after testing


# minutes
def test_case_1():
    # test user id is -1
    user_id = "-1"
    list_id = "-1, -2, -3"
    event_single_id = {
        "path": "/dev/query/trends",
        "queryStringParameters": {
            "id": user_id,
            "start_datetime": "2023-04-18T01:59:59",
            "stop_datetime": "2023-04-18T03:59:59",
            "resolution": "minutes",
            "utc_offset": "+08:00",
        },
    }

    event_multiple_id = {
        "path": "/dev/query/trends",
        "queryStringParameters": {
            "id": list_id,
            "start_datetime": "2023-04-18T01:59:59",
            "stop_datetime": "2023-04-18T03:59:59",
            "resolution": "minutes",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}

    event_single_id["headers"] = event_multiple_id["headers"] = headers
    filepath_input = os.path.join(
        ".",
        "tests",
        "unit",
        "test_data",
        "test_data_main_query_trends",
        "test_data.json",
    )

    if not os.path.exists(filepath_input):
        filepath_input = os.path.join(
            ".",
            "test_data",
            "test_data_main_query_trends",
            "test_data.json",
        )

    with open(filepath_input, "r") as f1:
        input_data = json.load(f1)
        converted_data = convert_floats_to_decimals(input_data)
        if isinstance(converted_data, dict):
            table = boto3.resource("dynamodb").Table(settings.table_data)
            table.put_item(Item=converted_data)
            response_single_id = main_query.lambda_handler(event_single_id, None)
            response_multiple_id = main_query.lambda_handler(event_multiple_id, None)
            json_response_single_id = json.loads(response_single_id["body"])[
                "response"
            ][user_id]
            json_response_multiple_id = json.loads(response_multiple_id["body"])[
                "response"
            ]
            assert json_response_single_id == json_response_multiple_id[user_id]
        else:
            raise ValueError("Invalid data format. Expected a dictionary.")

    delete_record_from_table(
        table=table,
        user_id=converted_data["userId"],
        date_time=converted_data["dateTime"],
    )  # delete test record


# hourly
def test_case_2():
    # test user id is -1
    user_id = "-1"
    list_id = "-1, -2, -3"
    event_single_id = {
        "path": "/dev/query/trends",
        "queryStringParameters": {
            "id": user_id,
            "start_datetime": "2023-04-18T01:59:59",
            "stop_datetime": "2023-04-18T03:59:59",
            "resolution": "hourly",
            "utc_offset": "+08:00",
        },
    }

    event_multiple_id = {
        "path": "/dev/query/trends",
        "queryStringParameters": {
            "id": list_id,
            "start_datetime": "2023-04-18T01:59:59",
            "stop_datetime": "2023-04-18T03:59:59",
            "resolution": "hourly",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}

    event_single_id["headers"] = event_multiple_id["headers"] = headers
    filepath_input = os.path.join(
        ".",
        "tests",
        "unit",
        "test_data",
        "test_data_main_query_trends",
        "test_data.json",
    )

    if not os.path.exists(filepath_input):
        filepath_input = os.path.join(
            ".",
            "test_data",
            "test_data_main_query_trends",
            "test_data.json",
        )

    with open(filepath_input, "r") as f1:
        input_data = json.load(f1)
        converted_data = convert_floats_to_decimals(input_data)
        if isinstance(converted_data, dict):
            table = boto3.resource("dynamodb").Table(settings.table_data)
            table.put_item(Item=converted_data)

            start_date, stop_date = hourly_start_stop_timeframe(
                user_id=input_data['userId'], time_utc_str=input_data['dateTime']
            )
            handle_update_hourly_cache(
                user_id=input_data['userId'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


            response_single_id = main_query.lambda_handler(event_single_id, None)
            response_multiple_id = main_query.lambda_handler(event_multiple_id, None)
            json_response_single_id = json.loads(response_single_id["body"])[
                "response"
            ][user_id]
            json_response_multiple_id = json.loads(response_multiple_id["body"])[
                "response"
            ]
            assert json_response_single_id == json_response_multiple_id[user_id]
        else:
            raise ValueError("Invalid data format. Expected a dictionary.")

    delete_record_from_table(
        table=table,
        user_id=converted_data["userId"],
        date_time=converted_data["dateTime"],
    )  # delete test record

    start_date, stop_date = hourly_start_stop_timeframe(
        user_id=input_data['userId'], time_utc_str=input_data['dateTime']
    )
    with db_table_metric_hourly_cache.batch_writer() as batch:
            batch.delete_item(
                Key={"userId": input_data['userId'], "dateTimeUpdated": start_date.strftime('%Y-%m-%d %H:%M:%S')}
            )


# daily
def test_case_3():
    # test user id is -1
    user_id = "-1"
    list_id = "-1, -2, -3"
    event_single_id = {
        "path": "/dev/query/trends",
        "queryStringParameters": {
            "id": user_id,
            "start_datetime": "2023-04-17T16:00:00",
            "stop_datetime": "2023-04-18T15:59:59",
            "resolution": "daily",
            "utc_offset": "+08:00",
        },
    }

    event_multiple_id = {
        "path": "/dev/query/trends",
        "queryStringParameters": {
            "id": list_id,
            "start_datetime": "2023-04-17T16:00:00",
            "stop_datetime": "2023-04-18T15:59:59",
            "resolution": "daily",
            "utc_offset": "+08:00",
        },
    }
    headers = {"Authorization": f"Bearer {token}"}

    event_single_id["headers"] = event_multiple_id["headers"] = headers
    filepath_input = os.path.join(
        ".",
        "tests",
        "unit",
        "test_data",
        "test_data_main_query_trends",
        "test_data.json",
    )

    if not os.path.exists(filepath_input):
        filepath_input = os.path.join(
            ".",
            "test_data",
            "test_data_main_query_trends",
            "test_data.json",
        )

    with open(filepath_input, "r") as f1:
        input_data = json.load(f1)
        converted_data = convert_floats_to_decimals(input_data)
        if isinstance(converted_data, dict):
            table = boto3.resource("dynamodb").Table(settings.table_data)
            table.put_item(Item=converted_data)


            start_date, stop_date = daily_start_stop_timeframe(
                user_id=input_data['userId'], time_utc_str=input_data['dateTime']
            )
            handle_update_daily_cache(
                user_id=input_data['userId'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


            response_single_id = main_query.lambda_handler(event_single_id, None)
            response_multiple_id = main_query.lambda_handler(event_multiple_id, None)
            json_response_single_id = json.loads(response_single_id["body"])[
                "response"
            ][user_id]
            json_response_multiple_id = json.loads(response_multiple_id["body"])[
                "response"
            ]
            assert json_response_single_id == json_response_multiple_id[user_id]
        else:
            raise ValueError("Invalid data format. Expected a dictionary.")

    delete_record_from_table(
        table=table,
        user_id=converted_data["userId"],
        date_time=converted_data["dateTime"],
    )  # delete test record

    start_date, stop_date = daily_start_stop_timeframe(
        user_id=input_data['userId'], time_utc_str=input_data['dateTime']
    )
    with db_table_metric_daily_cache.batch_writer() as batch:
            batch.delete_item(
                Key={"userId": input_data['userId'], "dateTimeUpdated": start_date.strftime('%Y-%m-%d %H:%M:%S')}
            )


def test_case_4():
    """
    Fix issue: https://github.com/Respiree/rpm_data_processing_backend/issues/280

    Expected
    - remove HR from Chest when displaying minutes trend
    """

    # read raw samples
    path_to_sample = os.path.join(
        "test_data_main_query_trends", "test_data_main_query_trends_004.csv"
    )
    test_data = read_csv_data(path_to_sample)
    test_data = test_data.sort_values("dateTime")

    test_data["userId"] = test_data["userId"].astype(str)

    # assume all records use same user id
    user_id = test_data["userId"].iloc[0]
    name_table_data = settings.table_data
    val_nan = settings.val_replace_NaN

    table_data = boto3.resource("dynamodb").Table(name_table_data)

    # Inject dummy data to DB
    for i in range(len(test_data)):
        upload_record_to_dynamodb(test_data, i + 1, table_data)

    # read expected output
    path_to_expected_output = os.path.join(
        "test_data_main_query_trends", "expected_output_case_004.csv"
    )
    expected_data = read_csv_data(path_to_expected_output)
    expected_data = expected_data.sort_values("dateTime")

    if not BOOL_DISPLAY_HR_FROM_CHEST_IN_TREND_MINUTES:
        expected_data.loc[expected_data["dashboardMode"] == "RR", "HR"] = (
            val_nan  # convert HR to -1
        )

    event = {
        "path": "/dev/query/trends",
        "queryStringParameters": {
            "id": "-2",
            "start_datetime": "2023-07-26T14:14:50",
            "stop_datetime": "2023-07-26T14:24:07",
            "resolution": "minutes",
            "utc_offset": "+08:00",
        },
    }

    headers = {"Authorization": f"Bearer {token}"}

    event["headers"] = event["headers"] = headers

    response = main_query.lambda_handler(event, None)
    response = json.loads(response["body"])["response"]  # convert response to dict

    # verify output
    assert (
        response[user_id]["metrics"]["RR"] == expected_data["RR"]
    ).all(), "mismatched RR"
    assert (
        response[user_id]["metrics"]["HR"] == expected_data["HR"]
    ).all(), "mismatched HR"
    assert (
        response[user_id]["metrics"]["SpO2"] == expected_data["SpO2"]
    ).all(), "mismatched SpO2"

    assert (
        response[user_id]["metrics_SD"]["RR"] == expected_data["RR_sd"]
    ).all(), "mismatched RR_sd"
    assert (
        response[user_id]["metrics_SD"]["HR"] == expected_data["HR_sd"]
    ).all(), "mismatched HR_sd"
    assert (
        response[user_id]["metrics_SD"]["SpO2"] == expected_data["SpO2_sd"]
    ).all(), "mismatched SpO2_sd"

    assert (
        response[user_id]["metrics"]["listtime"] == expected_data["dateTime"]
    ).all(), "mismatched date and time"

    # delete records from DB
    for i in range(len(test_data)):
        temp_record = test_data.loc[test_data["sample_number"] == i + 1]

        delete_record_from_table(
            table=table_data,
            user_id=temp_record["userId"].values[0],
            date_time=temp_record["dateTime"].values[0],
        )  # delete test record


class TestQueryTrendsMinutes:

    def read_dummy_data_01(self):
        test_data, expected_data = read_dummy_sample_and_expected_output(
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsMinutes_01_sensor_data.csv",
            ),
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsMinutes_01_expected_output.csv",
            ),
        )
        return test_data, expected_data


    def read_dummy_data_02(self):
        test_data, expected_data = read_dummy_sample_and_expected_output(
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsMinutes_02_sensor_data.csv",
            ),
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsMinutes_02_expected_output.csv",
            ),
        )

        # read and upload health input data
        test_data_health_input = read_csv_data(
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsMinutes_02_health_input.csv",
            )
        )
        return test_data, expected_data, test_data_health_input


    def read_dummy_data_03(self):
        test_data, expected_data = read_dummy_sample_and_expected_output(
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsMinutes_03_sensor_data.csv",
            ),
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsMinutes_03_expected_output.csv",
            ),
        )
        return test_data, expected_data


    def read_dummy_data_04(self):

        test_sensor_data = pd.read_csv(StringIO(minute_test_case_4_sensor_input))
        test_sensor_data = test_sensor_data.sort_values("dateTime")
        test_sensor_data["userId"] = test_sensor_data["userId"].astype(str)
        user_id = test_sensor_data["userId"].iloc[0]

        test_manual_data = pd.read_csv(StringIO(minute_test_case_4_health_input))
        test_manual_data = test_manual_data.sort_values("datetime")

        test_bp_data = pd.read_csv(StringIO(minute_test_case_4_bp_device_input))
        test_bp_data = test_bp_data.sort_values("datetime")

        test_emr_data = pd.read_csv(StringIO(minute_test_case_4_emr_input))
        test_emr_data = test_emr_data.sort_values("datetime")

        test_output = pd.read_csv(StringIO(minute_test_case_4_output))
        return test_sensor_data, test_manual_data, test_bp_data, test_emr_data, test_output

    @pytest.fixture(autouse=True)
    def setup(self):

        # setup code
        df_test_data_01, _ = self.read_dummy_data_01()
        upload_data_to_dynamodb(df_test_data_01)

        df_test_data_02, _, df_test_data_health_input_02 = self.read_dummy_data_02()
        upload_data_to_dynamodb(df_test_data_02)
        upload_health_input_to_dynamodb(
            df_test_data_health_input_02, db_table_health_input
        )

        df_test_data_03, _ = self.read_dummy_data_03()
        upload_data_to_dynamodb(df_test_data_03)

        df_test_sensor_data_04, df_test_data_health_input_04, df_test_bp_device_data_04, df_test_emr_data_04, df_test_output_04 = self.read_dummy_data_04()
        upload_data_to_dynamodb(df_test_sensor_data_04)
        upload_health_input_to_dynamodb(
            df_test_data_health_input_04, db_table_health_input
        )
        upload_data_to_other_input(
            df_test_bp_device_data_04
        )

        upload_data_to_other_input(
            df_test_emr_data_04
        )

        yield

        # teardown code
        item_to_delete_01 = df_test_data_01.to_dict(orient="records")
        with db_table_data.batch_writer() as batch:
            for item in item_to_delete_01:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTime": item["dateTime"]}
                )

        item_to_delete_02 = df_test_data_02.to_dict(orient="records")
        with db_table_data.batch_writer() as batch:
            for item in item_to_delete_02:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTime": item["dateTime"]}
                )

        item_to_delete_02_health_data = df_test_data_health_input_02.to_dict(
            orient="records"
        )
        with db_table_health_input.batch_writer() as batch:
            for item in item_to_delete_02_health_data:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )

        item_to_delete_03 = df_test_data_03.to_dict(orient="records")
        with db_table_data.batch_writer() as batch:
            for item in item_to_delete_03:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTime": item["dateTime"]}
                )


        item_to_delete_04 = df_test_sensor_data_04.to_dict(orient="records")
        with db_table_data.batch_writer() as batch:
            for item in item_to_delete_04:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTime": item["dateTime"]}
                )


        item_to_delete_04_health_data = df_test_data_health_input_04.to_dict(
            orient="records"
        )
        with db_table_health_input.batch_writer() as batch:
            for item in item_to_delete_04_health_data:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )


        item_to_delete_04_other_data = df_test_bp_device_data_04.to_dict(
            orient="records"
        )
        with db_table_device_readings.batch_writer() as batch:
            for item in item_to_delete_04_other_data:
                batch.delete_item(
                    Key={"pk": item["pk"], "datetime": item["datetime"]}
                )

        item_to_delete_04_emr_data = df_test_emr_data_04.to_dict(
            orient="records"
        )
        with db_table_device_readings.batch_writer() as batch:
            for item in item_to_delete_04_emr_data:
                batch.delete_item(
                    Key={"pk": item["pk"], "datetime": item["datetime"]}
                )

    def __assert_output(self, response, expected_data, user_id):
        metrics = response[user_id]["metrics"]
        metrics_sd = response[user_id]["metrics_SD"]
        # verify output
        assert (metrics["RR"] == expected_data["RR"]).all(), "mismatched RR"
        assert (metrics["HR"] == expected_data["HR"]).all(), "mismatched HR"
        assert (metrics["SpO2"] == expected_data["SpO2"]).all(), "mismatched SpO2"
        assert (metrics["BP_Sys"] == expected_data["BP_Sys"]).all(), "mismatched BP_Sys"
        assert (metrics["BP_Dia"] == expected_data["BP_Dia"]).all(), "mismatched BP_Dia"
        assert (metrics["bp_dia_device"] == expected_data["bp_dia_device"]).all(), "mismatched bp_dia_device"
        assert (metrics["bp_sys_device"] == expected_data["bp_sys_device"]).all(), "mismatched bp_sys_device"
        assert (metrics["activity"] == expected_data["activity"]).all(), "mismatched activity"
        assert (
            metrics["has_valid_other_reading"] == expected_data["has_valid_other_reading"]
        ).all(), "mismatched has_valid_other_reading"
        assert (
            metrics["RR_manual"] == expected_data["RR_manual"]
        ).all(), "mismatched RR_manual"
        assert (
            metrics["HR_manual"] == expected_data["HR_manual"]
        ).all(), "mismatched HR_manual"
        assert (
            metrics["SpO2_manual"] == expected_data["SpO2_manual"]
        ).all(), "mismatched SpO2_manual"
        assert (
            metrics["body_temp_manual"] == expected_data["body_temp_manual"]
        ).all(), "mismatched body_temp_manual"
        assert (
            metrics["weight_manual"] == expected_data["weight_manual"]
        ).all(), "mismatched weight_manual"
        assert (
            metrics["blood_sugar_manual"] == expected_data["blood_sugar_manual"]
        ).all(), "mismatched blood_sugar_manual"
        assert (
            metrics["has_manual_reading"] == expected_data["has_manual_reading"]
        ).all(), "mismatched has_manual_reading"

        assert (metrics_sd["RR"] == expected_data["RR_sd"]).all(), "mismatched RR_sd"
        assert (metrics_sd["HR"] == expected_data["HR_sd"]).all(), "mismatched HR_sd"
        assert (metrics_sd["activity"] == expected_data["activity_sd"]).all(), "mismatched activity_sd"
        assert (
            metrics_sd["SpO2"] == expected_data["SpO2_sd"]
        ).all(), "mismatched SpO2_sd"
        assert (
            metrics_sd["BP_Sys"] == expected_data["BP_Sys_sd"]
        ).all(), "mismatched BP_Sys_sd"
        assert (
            metrics_sd["BP_Dia"] == expected_data["BP_Dia_sd"]
        ).all(), "mismatched BP_Dia_sd"
        assert (
            metrics_sd["RR_manual"] == expected_data["RR_manual_sd"]
        ).all(), "mismatched RR_manual_sd"
        assert (
            metrics_sd["HR_manual"] == expected_data["HR_manual_sd"]
        ).all(), "mismatched HR_manual_sd"
        assert (
            metrics_sd["SpO2_manual"] == expected_data["SpO2_manual_sd"]
        ).all(), "mismatched SpO2_manual_sd"
        assert (
            metrics_sd["body_temp_manual"] == expected_data["body_temp_manual_sd"]
        ).all(), "mismatched body_temp_manual_sd"
        assert (
            metrics_sd["weight_manual"] == expected_data["weight_manual_sd"]
        ).all(), "mismatched weight_manual_sd"
        assert (
            metrics_sd["blood_sugar_manual"] == expected_data["blood_sugar_manual_sd"]
        ).all(), "mismatched blood_sugar_manual_sd"

        assert (
            metrics["listtime"] == expected_data["dateTime"]
        ).all(), "mismatched date and time (metrics)"
        assert (
            metrics_sd["listtime"] == expected_data["dateTime"]
        ).all(), "mismatched date and time (metrics_sd)"
        assert (
            metrics_sd["has_manual_reading"] == expected_data["has_manual_reading_sd"]
        ).all(), "mismatched has_manual_reading (sd)"
        assert (metrics_sd["bp_dia_device"] == expected_data["bp_dia_device_SD"]).all(), "mismatched bp_dia_device_SD"
        assert (metrics_sd["bp_sys_device"] == expected_data["bp_sys_device_SD"]).all(), "mismatched bp_sys_device_SD"


    def test_query_trend_minutes_valid(self):
        # same as test_case_4()

        # valid input
        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "2022-07-26T14:14:50",
                "stop_datetime": "2022-07-26T14:24:07",
                "resolution": "minutes",
                "utc_offset": "+08:00",
            },
        }

        test_data, expected_data = self.read_dummy_data_01()

        if not BOOL_DISPLAY_HR_FROM_CHEST_IN_TREND_MINUTES:
            expected_data.loc[expected_data["dashboardMode"] == "RR", "HR"] = (
                val_nan  # convert HR to -1
            )

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        self.__assert_output(response, expected_data, test_data["userId"].iloc[0])


    def test_query_trend_minutes_invalid_datetime_format(self):

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "0",
                "start_datetime": "2023-02-08 12:00:00",
                "stop_datetime": "2023-02-08 22:13:00",
                "resolution": "minutes",
                "utc_offset": "+08:00",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(ValueError):
            response = main_query.lambda_handler(event, None)


    def test_query_trend_minutes_valid_with_health_input(self):

        # valid input
        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "2021-07-26T14:14:50",
                "stop_datetime": "2021-07-26T14:30:07",
                "resolution": "minutes",
                "utc_offset": "+08:00",
            },
        }

        test_data, expected_data, _ = self.read_dummy_data_02()

        if not BOOL_DISPLAY_HR_FROM_CHEST_IN_TREND_MINUTES:
            expected_data.loc[expected_data["dashboardMode"] == "RR", "HR"] = (
                val_nan  # convert HR to -1
            )

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        self.__assert_output(response, expected_data, test_data["userId"].iloc[0])


    def test_query_trend_minutes_hr_chest(self):
        user_id = "-2"

        # valid input
        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": user_id,
                "start_datetime": "2022-07-26T14:14:50",
                "stop_datetime": "2022-07-26T14:24:07",
                "resolution": "minutes",
                "utc_offset": "+08:00",
            },
        }

        test_data, expected_data = self.read_dummy_data_03()

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        assert (response[user_id]['metrics']['hr_chest'] == expected_data["hr_chest"]).all(), "mismatched hr_chest"


    def test_query_trend_minutes_valid_with_health_input_and_bp_device_reading(self):

        # valid input
        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-3",
                "start_datetime": "2021-07-26T14:14:50",
                "stop_datetime": "2021-07-26T14:30:07",
                "resolution": "minutes",
                "utc_offset": "+08:00",
            },
        }

        test_sensor_data, test_health_data,test_bp_device_data, test_emr_data, expected_data = self.read_dummy_data_04()

        if not BOOL_DISPLAY_HR_FROM_CHEST_IN_TREND_MINUTES:
            expected_data.loc[expected_data["dashboardMode"] == "RR", "HR"] = (
                val_nan  # convert HR to -1
            )

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        self.__assert_output(response, expected_data, test_sensor_data["userId"].iloc[0])


    def test_query_trend_minutes_valid_with_health_input_and_emr_reading(self):

        # valid input
        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-3",
                "start_datetime": "2021-07-26T14:14:50",
                "stop_datetime": "2021-07-26T14:30:07",
                "resolution": "minutes",
                "utc_offset": "+08:00",
            },
        }

        test_sensor_data, test_health_data,test_bp_device_data, test_emr_data, expected_data = self.read_dummy_data_04()

        if not BOOL_DISPLAY_HR_FROM_CHEST_IN_TREND_MINUTES:
            expected_data.loc[expected_data["dashboardMode"] == "RR", "HR"] = (
                val_nan  # convert HR to -1
            )

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        self.__assert_output(response, expected_data, test_sensor_data["userId"].iloc[0])


class TestQueryTrendsHourly:

    def read_dummy_data_01(self):

        test_data, expected_data = read_dummy_sample_and_expected_output(
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsHourly_01_sensor_data.csv",
            ),
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsHourly_01_expected_data.csv",
            ),
        )
        return test_data, expected_data


    def read_dummy_data_02(self):
        test_data, expected_data = read_dummy_sample_and_expected_output(
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsHourly_02_sensor_data.csv",
            ),
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsHourly_02_expected_output.csv",
            ),
        )

        # read and upload health input data
        test_data_health_input = read_csv_data(
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsHourly_02_health_input.csv",
            )
        )
        return test_data, expected_data, test_data_health_input


    def read_dummy_data_03(self):

        test_sensor_data = pd.read_csv(StringIO(hourly_test_case_3_sensor_input))
        test_sensor_data = test_sensor_data.sort_values("dateTime")
        test_sensor_data["userId"] = test_sensor_data["userId"].astype(str)
        user_id = test_sensor_data["userId"].iloc[0]

        test_manual_data = pd.read_csv(StringIO(hourly_test_case_3_health_input))
        test_manual_data = test_manual_data.sort_values("datetime")

        test_bp_data = pd.read_csv(StringIO(hourly_test_case_3_bp_device_input))
        test_bp_data = test_bp_data.sort_values("datetime")

        test_output = pd.read_csv(StringIO(hourly_test_case_3_output))

        return test_sensor_data, test_manual_data, test_bp_data, test_output


    @pytest.fixture(autouse=True)
    def setup(self):

        # setup code
        df_test_data_01, _ = self.read_dummy_data_01()
        upload_data_to_dynamodb(df_test_data_01)
        update_hourly_metric_cache(df_test_data_01,'sensor')

        df_test_data_02, _, df_test_data_health_input_02 = self.read_dummy_data_02()
        upload_data_to_dynamodb(df_test_data_02)
        update_hourly_metric_cache(df_test_data_02,'sensor')
        df_test_data_health_input_02["user_id"] = df_test_data_health_input_02["user_id"].astype(str)
        upload_data_to_health_input(df_test_data_health_input_02)
        update_hourly_metric_cache(df_test_data_health_input_02,'health input')


        df_test_sensor_data_03, df_test_data_health_input_03, df_test_bp_device_data_03, df_test_output_03 = self.read_dummy_data_03()
        upload_data_to_dynamodb(df_test_sensor_data_03)
        update_hourly_metric_cache(df_test_sensor_data_03,'sensor')
        upload_health_input_to_dynamodb(
            df_test_data_health_input_03, db_table_health_input
        )
        update_hourly_metric_cache(df_test_data_health_input_03,'health input')

        upload_data_to_other_input(
            df_test_bp_device_data_03
        )
        update_hourly_metric_cache(df_test_bp_device_data_03,'other input')

        yield

        # # teardown code
        item_to_delete_01 = df_test_data_01.to_dict(orient="records")
        with db_table_data.batch_writer() as batch:
            for item in item_to_delete_01:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTime": item["dateTime"]}
                )

        item_to_delete_02 = df_test_data_02.to_dict(orient="records")
        with db_table_data.batch_writer() as batch:
            for item in item_to_delete_02:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTime": item["dateTime"]}
                )

        item_to_delete_health_input_02 = df_test_data_health_input_02.to_dict(orient="records")
        with db_table_health_input.batch_writer() as batch:
            for item in item_to_delete_health_input_02:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )

        item_to_delete_03 = df_test_sensor_data_03.to_dict(orient="records")
        with db_table_data.batch_writer() as batch:
            for item in item_to_delete_03:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTime": item["dateTime"]}
                )

        item_to_delete_health_input_03 = df_test_data_health_input_03.to_dict(orient="records")
        with db_table_health_input.batch_writer() as batch:
            for item in item_to_delete_health_input_03:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )

        item_to_delete_03_other_data = df_test_bp_device_data_03.to_dict(
            orient="records"
        )
        with db_table_device_readings.batch_writer() as batch:
            for item in item_to_delete_03_other_data:
                batch.delete_item(
                    Key={"pk": item["pk"], "datetime": item["datetime"]}
                )

        clear_hourly_metric_cache(df_test_data_01)

        clear_hourly_metric_cache(df_test_data_02)

        clear_hourly_metric_cache(df_test_sensor_data_03)


    def __assert_output(self, response, expected_data, user_id):
        metrics = response[user_id]["metrics"]
        metrics_sd = response[user_id]["metrics_SD"]

        # verify output
        assert (metrics["RR"] == expected_data["RR"]).all(), "mismatched RR"
        assert (metrics["HR"] == expected_data["HR"]).all(), "mismatched HR"
        assert (metrics["SpO2"] == expected_data["SpO2"]).all(), "mismatched SpO2"
        assert (metrics["BP_Sys"] == expected_data["BP_Sys"]).all(), "mismatched BP_Sys"
        assert (metrics["BP_Dia"] == expected_data["BP_Dia"]).all(), "mismatched BP_Dia"
        assert (metrics["activity"] == expected_data["activity"]).all(), "mismatched activity"
        assert (
            metrics["weight_manual"] == expected_data["weight_manual"]
        ).all(), "mismatched weight_manual"
        assert (
            metrics["blood_sugar_manual"] == expected_data["blood_sugar_manual"]
        ).all(), "mismatched blood_sugar_manual"
        assert (metrics["EWS"] == expected_data["EWS"]).all(), "mismatched EWS"
        assert (
            metrics["has_manual_reading"] == expected_data["has_manual_reading"]
        ).all(), "mismatched has_manual_reading"

        assert (metrics_sd["RR"] == expected_data["RR_sd"]).all(), "mismatched RR_sd"
        assert (metrics_sd["HR"] == expected_data["HR_sd"]).all(), "mismatched HR_sd"
        assert (
            metrics_sd["SpO2"] == expected_data["SpO2_sd"]
        ).all(), "mismatched SpO2_sd"
        assert (
            metrics_sd["BP_Sys"] == expected_data["BP_Sys_sd"]
        ).all(), "mismatched BP_Sys"
        assert (
            metrics_sd["BP_Dia"] == expected_data["BP_Dia_sd"]
        ).all(), "mismatched BP_Dia"
        assert (
            metrics_sd["weight_manual"] == expected_data["weight_manual_sd"]
        ).all(), "mismatched weight_manual_sd"
        assert (
            [round(val, 2) for val in metrics_sd["blood_sugar_manual"]]
            == expected_data["blood_sugar_manual_sd"]
        ).all(), "mismatched blood_sugar_manual_sd"
        assert (metrics_sd["EWS"] == expected_data["EWS_sd"]).all(), "mismatched EWS sd"
        assert (
            metrics["listtime"] == expected_data["dateTime"]
        ).all(), "mismatched date and time"

        assert (
            metrics_sd["listtime"] == expected_data["dateTime"]
        ).all(), "mismatched date and time"
        assert (
            metrics_sd["activity"] == expected_data["activity_sd"]
        ).all(), "mismatched activity"
        assert (
            metrics["has_valid_other_reading"] == expected_data["has_valid_other_reading"]
        ).all(), "mismatched has_valid_other_reading"

    def __assert_metric_output(self, response, expected_data, user_id):
        metrics = response[user_id]["metrics"]
        metrics_sd = response[user_id]["metrics_SD"]

        assert (metrics["RR"] == expected_data["RR"]).all(), "mismatched RR"
        assert (metrics["HR"] == expected_data["HR"]).all(), "mismatched HR"
        assert (metrics["SpO2"] == expected_data["SpO2"]).all(), "mismatched SpO2"
        assert (metrics["activity"] == expected_data["activity"]).all(), "mismatched activity"
        assert (metrics["EWS"] == expected_data["EWS"]).all(), "mismatched EWS"

        assert (metrics_sd["RR"] == expected_data["RR_sd"]).all(), "mismatched RR_sd"
        assert (metrics_sd["HR"] == expected_data["HR_sd"]).all(), "mismatched HR_sd"
        assert (
            metrics_sd["SpO2"] == expected_data["SpO2_sd"]
        ).all(), "mismatched SpO2_sd"
        assert (metrics_sd["EWS"] == expected_data["EWS_sd"]).all(), "mismatched EWS sd"
        assert (metrics_sd["activity"] == expected_data["activity_sd"]).all(), "mismatched activity sd"
        assert (
            metrics["has_valid_other_reading"] == expected_data["has_valid_other_reading"]
        ).all(), "mismatched has_valid_other_reading"

    def test_query_trend_hourly_valid(self):

        # valid input
        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "2023-02-17T09:00:00",
                "stop_datetime": "2023-02-17T16:59:59",
                "resolution": "hourly",
                "utc_offset": "8",
            },
        }

        test_data, expected_data = self.read_dummy_data_01()

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict
        self.__assert_output(response, expected_data, test_data["userId"].iloc[0])


    def test_query_trend_hourly_invalid_datetime_format(self):

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "2023-02-17 09:00:00",
                "stop_datetime": "2023-02-17 16:59:59",
                "resolution": "hourly",
                "utc_offset": "+08:00",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(ValueError):
            response = main_query.lambda_handler(event, None)


    def test_query_trend_hourly_valid_with_health_input(self):

        # valid input
        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "2000-01-01T00:00:00",
                "stop_datetime": "2000-01-01T06:59:59",
                "resolution": "hourly",
                "utc_offset": "+08:00",

            },
        }

        test_data, expected_data, _ = self.read_dummy_data_02()

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict
        self.__assert_metric_output(
            response, expected_data, test_data["userId"].iloc[0]
        )


    def test_query_trend_hourly_valid_with_health_input_and_bp_device_reading(self):

        # valid input
        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-3",
                "start_datetime": "2000-01-01T00:00:00",
                "stop_datetime": "2000-01-01T06:59:59",
                "resolution": "hourly",
                "utc_offset": "+08:00",

            },
        }

        # test_data, expected_data, _ = self.read_dummy_data_02()
        test_sensor_data, test_health_data,test_bp_device_data, expected_data = self.read_dummy_data_03()

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict
        self.__assert_metric_output(
            response, expected_data, test_sensor_data["userId"].iloc[0]
        )


class TestQueryTrendsDaily:


    def read_dummy_data_01(self):

        test_data, expected_data = read_dummy_sample_and_expected_output(
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsDaily_01_sensor_data.csv",
            ),
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsDaily_01_expected_data.csv",
            ),
        )
        return test_data, expected_data


    def read_dummy_data_02(self):
        test_data, expected_data = read_dummy_sample_and_expected_output(
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsDaily_02_sensor_data.csv",
            ),
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsDaily_02_expected_output.csv",
            ),
        )

        # read and upload health input data
        test_data_health_input = read_csv_data(
            os.path.join(
                "test_data_main_query_trends",
                "TestQueryTrendsDaily_02_health_input.csv",
            )
        )
        return test_data, expected_data, test_data_health_input


    def read_dummy_data_03(self):

        test_sensor_data = pd.read_csv(StringIO(daily_test_case_3_sensor_input))
        test_sensor_data = test_sensor_data.sort_values("dateTime")
        test_sensor_data["userId"] = test_sensor_data["userId"].astype(str)
        user_id = test_sensor_data["userId"].iloc[0]

        test_manual_data = pd.read_csv(StringIO(daily_test_case_3_health_input))
        test_manual_data = test_manual_data.sort_values("datetime")

        test_bp_data = pd.read_csv(StringIO(daily_test_case_3_bp_device_input))
        test_bp_data = test_bp_data.sort_values("datetime")

        test_output = pd.read_csv(StringIO(daily_test_case_3_output))

        return test_sensor_data, test_manual_data, test_bp_data, test_output


    @pytest.fixture(autouse=True)
    def setup(self):

        # setup code
        df_test_data_01, _ = self.read_dummy_data_01()
        upload_data_to_dynamodb(df_test_data_01)
        update_daily_metric_cache(df_test_data_01,'sensor')

        df_test_data_02, _, df_test_data_health_input_02 = self.read_dummy_data_02()
        upload_data_to_dynamodb(df_test_data_02)
        update_daily_metric_cache(df_test_data_02,'sensor')
        df_test_data_health_input_02["user_id"] = df_test_data_health_input_02["user_id"].astype(str)
        upload_data_to_health_input(df_test_data_health_input_02)
        update_daily_metric_cache(df_test_data_health_input_02,'health input')

        df_test_sensor_data_03, df_test_data_health_input_03, df_test_bp_device_data_03, df_test_output_03 = self.read_dummy_data_03()
        upload_data_to_dynamodb(df_test_sensor_data_03)
        update_daily_metric_cache(df_test_sensor_data_03,'sensor')
        upload_health_input_to_dynamodb(
            df_test_data_health_input_03, db_table_health_input
        )
        update_daily_metric_cache(df_test_data_health_input_03,'health input')

        upload_data_to_other_input(
            df_test_bp_device_data_03
        )

        update_daily_metric_cache(df_test_bp_device_data_03,'other input')

        yield

        # # teardown code
        item_to_delete_01 = df_test_data_01.to_dict(orient="records")
        with db_table_data.batch_writer() as batch:
            for item in item_to_delete_01:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTime": item["dateTime"]}
                )

        item_to_delete_02 = df_test_data_02.to_dict(orient="records")
        with db_table_data.batch_writer() as batch:
            for item in item_to_delete_02:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTime": item["dateTime"]}
                )

        item_to_delete_health_input_02 = df_test_data_health_input_02.to_dict(orient="records")
        with db_table_health_input.batch_writer() as batch:
            for item in item_to_delete_health_input_02:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )


        item_to_delete_03 = df_test_sensor_data_03.to_dict(orient="records")
        with db_table_data.batch_writer() as batch:
            for item in item_to_delete_03:
                batch.delete_item(
                    Key={"userId": item["userId"], "dateTime": item["dateTime"]}
                )

        item_to_delete_health_input_03 = df_test_data_health_input_03.to_dict(orient="records")
        with db_table_health_input.batch_writer() as batch:
            for item in item_to_delete_health_input_03:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )

        item_to_delete_03_other_data = df_test_bp_device_data_03.to_dict(
            orient="records"
        )
        with db_table_device_readings.batch_writer() as batch:
            for item in item_to_delete_03_other_data:
                batch.delete_item(
                    Key={"pk": item["pk"], "datetime": item["datetime"]}
                )

        clear_daily_metric_cache(df_test_data_01)

        clear_daily_metric_cache(df_test_data_02)

        clear_daily_metric_cache(df_test_sensor_data_03)


    def __assert_output(self, response, expected_data, user_id):
        metrics = response[user_id]["metrics"]
        metrics_sd = response[user_id]["metrics_SD"]

        # verify output
        assert (metrics["RR"] == expected_data["RR"]).all(), "mismatched RR"
        assert (metrics["HR"] == expected_data["HR"]).all(), "mismatched HR"
        assert (metrics["SpO2"] == expected_data["SpO2"]).all(), "mismatched SpO2"
        assert (metrics["activity"] == expected_data["activity"]).all(), "mismatched activity"
        assert (metrics["EWS"] == expected_data["EWS"]).all(), "mismatched EWS"
        assert (metrics["BP_Sys"] == expected_data["BP_Sys"]).all(), "mismatched BP_Sys"
        assert (metrics["BP_Dia"] == expected_data["BP_Dia"]).all(), "mismatched BP_Dia"
        assert (
            metrics["listdate"] == expected_data["dateTime"]
        ).all(), "mismatched date and time"
        assert (
            metrics["has_manual_reading"] == expected_data["has_manual_reading"]
        ).all(), "mismatched has_manual_reading"
        assert (
            metrics["has_valid_other_reading"] == expected_data["has_valid_other_reading"]
        ).all(), "mismatched has_valid_other_reading"

        assert (metrics_sd["RR"] == expected_data["RR_sd"]).all(), "mismatched RR"
        assert (metrics_sd["HR"] == expected_data["HR_sd"]).all(), "mismatched HR"
        assert (metrics_sd["SpO2"] == expected_data["SpO2_sd"]).all(), "mismatched SpO2"
        assert (metrics_sd["activity"] == expected_data["activity_sd"]).all(), "mismatched activity sd"
        assert (metrics_sd["EWS"] == expected_data["EWS_sd"]).all(), "mismatched EWS"
        assert (
            metrics_sd["BP_Sys"] == expected_data["BP_Sys_sd"]
        ).all(), "mismatched BP_Sys"
        assert (
            metrics_sd["BP_Dia"] == expected_data["BP_Dia_sd"]
        ).all(), "mismatched BP_Dia"
        assert (
            metrics_sd["listdate"] == expected_data["dateTime"]
        ).all(), "mismatched date and time"


    def __assert_metric_output(self, response, expected_data, user_id):
        metrics = response[user_id]["metrics"]
        metrics_sd = response[user_id]["metrics_SD"]

        assert (metrics["RR"] == expected_data["RR"]).all(), "mismatched RR"
        assert (metrics["HR"] == expected_data["HR"]).all(), "mismatched HR"
        assert (metrics["SpO2"] == expected_data["SpO2"]).all(), "mismatched SpO2"
        assert (metrics["activity"] == expected_data["activity"]).all(), "mismatched activity"
        assert (metrics["EWS"] == expected_data["EWS"]).all(), "mismatched EWS"

        assert (metrics_sd["RR"] == expected_data["RR_sd"]).all(), "mismatched RR_sd"
        assert (metrics_sd["HR"] == expected_data["HR_sd"]).all(), "mismatched HR_sd"
        assert (
            metrics_sd["SpO2"] == expected_data["SpO2_sd"]
        ).all(), "mismatched SpO2_sd"
        assert (metrics_sd["EWS"] == expected_data["EWS_sd"]).all(), "mismatched EWS sd"
        assert (metrics_sd["activity"] == expected_data["activity_sd"]).all(), "mismatched activity sd"
        assert (
            metrics["has_valid_other_reading"] == expected_data["has_valid_other_reading"]
        ).all(), "mismatched has_valid_other_reading"

    def test_query_trend_daily_valid(self):

        user_id = "-2"
        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": user_id,
                "start_datetime": "1999-02-01T00:00:00",
                "stop_datetime": "1999-02-09T00:00:00",
                "resolution": "daily",
                "utc_offset": "+00:00",
            },
        }

        test_data, expected_data = self.read_dummy_data_01()

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict
        self.__assert_output(response, expected_data, test_data["userId"].iloc[0])


    def test_query_trend_daily_invalid_datetime_format(self):

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "0",
                "start_datetime": "2022-09-25 16:00:00",
                "stop_datetime": "2022-10-04 15:59:59",
                "resolution": "daily",
                "utc_offset": "+08:00",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(ValueError):
            response = main_query.lambda_handler(event, None)


    def test_query_trend_daily_valid_with_health_input(self):

        # valid input
        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "1999-01-01T00:00:00",
                "stop_datetime": "1999-01-07T00:00:00",
                "resolution": "daily",
                "utc_offset": "+00:00",
            },
        }

        test_data, expected_data, _ = self.read_dummy_data_02()

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict
        self.__assert_metric_output(
            response, expected_data, test_data["userId"].iloc[0]
        )


    def test_query_trend_daily_valid_with_health_input_and_bp_device_reading(self):

        # valid input
        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-3",
                "start_datetime": "1999-01-01T00:00:00",
                "stop_datetime": "1999-01-07T00:00:00",
                "resolution": "daily",
                "utc_offset": "+00:00",
            },
        }

        test_sensor_data, test_health_data,test_bp_device_data, expected_data = self.read_dummy_data_03()

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict
        self.__assert_metric_output(
            response, expected_data, test_sensor_data["userId"].iloc[0]
        )


class TestQueryTrendsHealthInput:

    @pytest.fixture(autouse=True)
    def setup(self):

        # setup code
        user_id = "-2"

        # input data for minutes test
        data_input_minutes = [
            {
                "user_id": user_id,
                "datetime": "1900-08-01 10:10:01",
                "data_bp_sys": 100,
                "data_bp_dia": 60,
                "data_weight": 56,
                "data_blood_sugar": 6.6,
                "data_rr": 32,
                "data_hr": 64,
                "data_spo2": 95,
                "data_body_temp": 36.3,
                "datetime_server_received": "2024-03-19 09:26:01",
            },
            {
                "user_id": user_id,
                "datetime": "1900-08-01 10:10:02",
                "data_bp_sys": 102,
                "data_bp_dia": 62,
                "data_weight": 58,
                "data_blood_sugar": 6.8,
                "data_rr": 34,
                "data_hr": 66,
                "data_spo2": 97,
                "data_body_temp": 36.5,
                "datetime_server_received": "2024-03-19 09:26:02",
            },
            {
                "user_id": user_id,
                "datetime": "1900-08-01 10:10:03",
                "data_bp_sys": 104,
                "data_bp_dia": 64,
                "data_weight": 60,
                "data_blood_sugar": 7.0,
                "data_rr": 36,
                "data_hr": 68,
                "data_spo2": 99,
                "data_body_temp": 36.7,
                "datetime_server_received": "2024-03-19 09:26:03",
            },
            {
                "user_id": user_id,
                "datetime": "1900-08-01 10:10:04",
                "data_bp_sys": 106,
                "data_bp_dia": 66,
                "data_weight": 62,
                "data_blood_sugar": 7.2,
                "data_rr": 38,
                "data_hr": 70,
                "data_spo2": 100,
                "data_body_temp": 36.9,
                "datetime_server_received": "2024-03-19 09:26:04",
            },
        ]

        data_input_minutes_missing_some_data = [
            {
                "user_id": user_id,
                "datetime": "1900-08-01 10:10:07",
                "data_bp_sys": 100,
                "data_bp_dia": 60,
                "datetime_server_received": "2024-03-19 09:26:01",
            },
            {
                "user_id": user_id,
                "datetime": "1900-08-01 10:10:08",
                "data_bp_sys": 102,
                "datetime_server_received": "2024-03-19 09:26:02",
            },
            {
                "user_id": user_id,
                "datetime": "1900-08-01 10:10:09",
                "data_bp_dia": 62,
                "datetime_server_received": "2024-03-19 09:26:03",
            },
            {
                "user_id": user_id,
                "datetime": "1900-08-01 10:10:10",
                "datetime_server_received": "2024-03-19 09:26:04",
            },
        ]

        data_input_minutes = convert_floats_to_decimals(data_input_minutes)
        data_input_minutes_missing_some_data = convert_floats_to_decimals(
            data_input_minutes_missing_some_data
        )

        batch_write_items(db_table_health_input, data_input_minutes)
        batch_write_items(db_table_health_input, data_input_minutes_missing_some_data)

        # input data for hourly test
        data_input_hourly = [
            {
                "user_id": user_id,
                "datetime": "1901-08-01 10:10:01",
                "data_bp_sys": 100,
                "data_bp_dia": 60,
                "data_weight": 50,
                "data_blood_sugar": 5.2,
                "data_rr": 30,
                "data_hr": 70,
                "data_spo2": 86,
                "data_body_temp": 36.2,
                "datetime_server_received": "2024-03-19 09:26:01",
            },
            {
                "user_id": user_id,
                "datetime": "1901-08-01 10:10:02",
                "data_bp_sys": 101,
                "data_bp_dia": 61,
                "data_weight": 51,
                "data_blood_sugar": 5.4,
                "data_rr": 31,
                "data_hr": 71,
                "data_spo2": 87,
                "data_body_temp": 36.4,
                "datetime_server_received": "2024-03-19 09:26:01",
            },
            {
                "user_id": user_id,
                "datetime": "1901-08-01 11:10:02",
                "data_bp_sys": 102,
                "data_hr": 72,
                "data_rr": 12,
                "data_spo2": 90,
                "data_weight": 80,
                "datetime_server_received": "2024-03-19 09:26:02",
            },
            {
                "user_id": user_id,
                "datetime": "1901-08-01 11:10:03",
                "data_bp_sys": 104,
                "data_hr": 74,
                "data_rr": 14,
                "data_spo2": 92,
                "data_weight": 82,
                "datetime_server_received": "2024-03-19 09:26:02",
            },
            {
                "user_id": user_id,
                "datetime": "1901-08-01 12:10:03",
                "data_bp_dia": 62,
                "data_blood_sugar": 5.5,
                "data_body_temp": 36.5,
                "datetime_server_received": "2024-03-19 09:26:03",
            },
            {
                "user_id": user_id,
                "datetime": "1901-08-01 12:10:04",
                "data_bp_dia": 64,
                "data_blood_sugar": 5.7,
                "data_body_temp": 36.7,
                "datetime_server_received": "2024-03-19 09:26:04",
            },
            {
                "user_id": user_id,
                "datetime": "1901-08-01 13:10:03",
                "datetime_server_received": "2024-03-19 09:26:03",
            },
            {
                "user_id": user_id,
                "datetime": "1901-08-01 13:10:04",
                "datetime_server_received": "2024-03-19 09:26:04",
            },
        ]

        converted_data_input_hourly = convert_floats_to_decimals(data_input_hourly)
        batch_write_items(db_table_health_input, converted_data_input_hourly)

        for data in data_input_hourly:
            start_date, stop_date = hourly_start_stop_timeframe(
                user_id=user_id, time_utc_str=data["datetime"]
            )
            handle_update_hourly_cache(
                user_id=data['user_id'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        # input data for daily test
        data_input_daily = [
            {
                "user_id": user_id,
                "datetime": "1901-09-01 16:10:01",
                "data_bp_sys": 100,
                "data_bp_dia": 60,
                "data_weight": 50,
                "data_blood_sugar": 5.2,
                "data_rr": 30,
                "data_hr": 70,
                "data_spo2": 86,
                "data_body_temp": 36.2,
                "datetime_server_received": "2024-03-19 09:26:01",
            },
            {
                "user_id": user_id,
                "datetime": "1901-09-01 16:10:02",
                "data_bp_sys": 101,
                "data_bp_dia": 61,
                "data_weight": 51,
                "data_blood_sugar": 5.4,
                "data_rr": 31,
                "data_hr": 71,
                "data_spo2": 87,
                "data_body_temp": 36.4,
                "datetime_server_received": "2024-03-19 09:26:01",
            },
            {
                "user_id": user_id,
                "datetime": "1901-09-02 11:10:02",
                "data_bp_sys": 102,
                "data_hr": 72,
                "data_rr": 32,
                "data_spo2": 90,
                "data_weight": 52,
                "datetime_server_received": "2024-03-19 09:26:02",
            },
            {
                "user_id": user_id,
                "datetime": "1901-09-02 11:10:03",
                "data_bp_sys": 103,
                "data_hr": 73,
                "data_rr": 33,
                "data_spo2": 92,
                "data_weight": 53,
                "datetime_server_received": "2024-03-19 09:26:02",
            },
            {
                "user_id": user_id,
                "datetime": "1901-09-03 12:10:03",
                "data_bp_dia": 62,
                "data_blood_sugar": 5.5,
                "data_body_temp": 36.5,
                "datetime_server_received": "2024-03-19 09:26:03",
            },
            {
                "user_id": user_id,
                "datetime": "1901-09-03 12:10:04",
                "data_bp_dia": 64,
                "data_blood_sugar": 5.7,
                "data_body_temp": 36.7,
                "datetime_server_received": "2024-03-19 09:26:04",
            },
            {
                "user_id": user_id,
                "datetime": "1901-09-04 13:10:03",
                "datetime_server_received": "2024-03-19 09:26:03",
            },
            {
                "user_id": user_id,
                "datetime": "1901-09-04 13:10:04",
                "datetime_server_received": "2024-03-19 09:26:04",
            },
            {
                "user_id": user_id,
                "datetime": "1901-09-05 13:10:03",
                "data_bp_sys": 110,
                "datetime_server_received": "2024-03-19 09:26:03",
            },
            {
                "user_id": user_id,
                "datetime": "1901-09-05 13:10:04",
                "data_bp_sys": 112,
                "datetime_server_received": "2024-03-19 09:26:04",
            },
        ]

        converted_data_input_daily = convert_floats_to_decimals(data_input_daily)
        batch_write_items(db_table_health_input, converted_data_input_daily)

        for data in data_input_daily:
            start_date, stop_date = daily_start_stop_timeframe(
                user_id=user_id, time_utc_str=data["datetime"]
            )
            handle_update_daily_cache(
                user_id=data['user_id'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        yield

        # teardown code
        with db_table_health_input.batch_writer() as batch:
            for item in data_input_minutes:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )

        with db_table_health_input.batch_writer() as batch:
            for item in data_input_minutes_missing_some_data:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )

        # teardown code
        with db_table_health_input.batch_writer() as batch:
            for item in data_input_hourly:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )
        for data in data_input_hourly:
            start_date, stop_date = hourly_start_stop_timeframe(
                user_id=user_id, time_utc_str=data['datetime']
            )

            with db_table_metric_hourly_cache.batch_writer() as batch:
                batch.delete_item(Key={'userId': data["user_id"], 'dateTimeUpdated': start_date.strftime('%Y-%m-%d %H:%M:%S')})


        # teardown code
        with db_table_health_input.batch_writer() as batch:
            for item in data_input_daily:
                batch.delete_item(
                    Key={"user_id": item["user_id"], "datetime": item["datetime"]}
                )

        for data in data_input_daily:
            start_date, stop_date = daily_start_stop_timeframe(
                user_id=user_id, time_utc_str=data['datetime']
            )

            with db_table_metric_daily_cache.batch_writer() as batch:
                batch.delete_item(Key={'userId': data["user_id"], 'dateTimeUpdated': start_date.strftime('%Y-%m-%d %H:%M:%S')})


    def test_minutes_available_health_input_data_valid(self):
        # missing some health input data
        # missing sensor data

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "1900-08-01T10:10:01",
                "stop_datetime": "1900-08-01T10:10:05",
                "resolution": "minutes",
            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        metrics = response[event["queryStringParameters"]["id"]]["metrics"]
        metrics_sd = response[event["queryStringParameters"]["id"]]["metrics_SD"]

        assert metrics["listtime"] == [
            "1900-08-01 10:10:01",
            "1900-08-01 10:10:02",
            "1900-08-01 10:10:03",
            "1900-08-01 10:10:04",
        ], "incorrect datetime"
        assert metrics["BP_Sys"] == [
            100,
            102,
            104,
            106,
        ], "incorrect BP Sys"
        assert metrics["BP_Dia"] == [60, 62, 64, 66], "incorrect BP Dia"
        assert metrics["RR"] == [-1, -1, -1, -1], "incorrect RR"
        assert metrics["HR"] == [-1, -1, -1, -1], "incorrect HR"
        assert metrics["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2"
        assert metrics["activity"] == [-1, -1, -1, -1], "incorrect activity"
        assert metrics["RR_manual"] == [32, 34, 36, 38], "incorrect RR_manual"
        assert metrics["HR_manual"] == [64, 66, 68, 70], "incorrect HR_manual"
        assert metrics["SpO2_manual"] == [95, 97, 99, 100], "incorrect SpO2_manual"
        assert metrics["body_temp_manual"] == [
            36.3,
            36.5,
            36.7,
            36.9,
        ], "incorrect body_temp_manual"
        assert metrics["weight_manual"] == [56, 58, 60, 62], "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == [
            6.6,
            6.8,
            7,
            7.2,
        ], "incorrect blood_sugar_manual"
        assert metrics["signal_quality_status"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect signal_quality_status"
        assert metrics["has_manual_reading"] == [
            1,
            1,
            1,
            1,
        ], "incorrect has_manual_reading"

        assert metrics_sd["listtime"] == [
            "1900-08-01 10:10:01",
            "1900-08-01 10:10:02",
            "1900-08-01 10:10:03",
            "1900-08-01 10:10:04",
        ], "incorrect datetime"
        assert metrics_sd["BP_Sys"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect BP Sys"
        assert metrics_sd["BP_Dia"] == [-1, -1, -1, -1], "incorrect BP Dia"
        assert metrics_sd["RR"] == [-1, -1, -1, -1], "incorrect RR"
        assert metrics_sd["HR"] == [-1, -1, -1, -1], "incorrect HR"
        assert metrics_sd["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2"
        assert metrics_sd["activity"] == [-1, -1, -1, -1], "incorrect activity sd"
        assert metrics_sd["RR_manual"] == [-1, -1, -1, -1], "incorrect RR_manual_sd"
        assert metrics_sd["HR_manual"] == [-1, -1, -1, -1], "incorrect HR_manual_sd"
        assert metrics_sd["SpO2_manual"] == [-1, -1, -1, -1], "incorrect SpO2_manual_sd"
        assert metrics_sd["body_temp_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect body_temp_manual_sd"
        assert metrics_sd["weight_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect weight_manual_sd"
        assert metrics_sd["blood_sugar_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect blood_sugar_manual_sd"
        assert metrics_sd["signal_quality_status"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect signal_quality_status"
        assert metrics_sd["has_manual_reading"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect has_manual_reading (sd)"


    def test_minutes_missing_some_health_input_data_valid(self):
        # missing some health input data
        # missing sensor data

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "1900-08-01T10:10:07",
                "stop_datetime": "1900-08-01T10:10:11",
                "resolution": "minutes",
            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        metrics = response[event["queryStringParameters"]["id"]]["metrics"]
        metrics_sd = response[event["queryStringParameters"]["id"]]["metrics_SD"]

        assert metrics["listtime"] == [
            "1900-08-01 10:10:07",
            "1900-08-01 10:10:08",
            "1900-08-01 10:10:09",
            "1900-08-01 10:10:10",
        ], "incorrect datetime"
        assert metrics["BP_Sys"] == [
            100,
            102,
            -1,
            -1,
        ], "incorrect BP Sys"
        assert metrics["BP_Dia"] == [60, -1, 62, -1], "incorrect BP Dia"
        assert metrics["RR"] == [-1, -1, -1, -1], "incorrect RR"
        assert metrics["HR"] == [-1, -1, -1, -1], "incorrect HR"
        assert metrics["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2"
        assert metrics["activity"] == [-1, -1, -1, -1], "incorrect activity"
        assert metrics["RR_manual"] == [-1, -1, -1, -1], "incorrect RR_manual"
        assert metrics["HR_manual"] == [-1, -1, -1, -1], "incorrect HR_manual"
        assert metrics["SpO2_manual"] == [-1, -1, -1, -1], "incorrect SpO2_manual"
        assert metrics["body_temp_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect body_temp_manual"
        assert metrics["weight_manual"] == [-1, -1, -1, -1], "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect blood_sugar_manual"
        assert metrics["signal_quality_status"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect signal_quality_status"
        assert metrics["has_manual_reading"] == [
            1,
            1,
            1,
            -1,
        ], "incorrect has_manual_reading"

        assert metrics_sd["listtime"] == [
            "1900-08-01 10:10:07",
            "1900-08-01 10:10:08",
            "1900-08-01 10:10:09",
            "1900-08-01 10:10:10",
        ], "incorrect datetime"
        assert metrics_sd["BP_Sys"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect BP Sys_sd"
        assert metrics_sd["BP_Dia"] == [-1, -1, -1, -1], "incorrect BP_Dia_sd"
        assert metrics_sd["RR"] == [-1, -1, -1, -1], "incorrect RR_sd"
        assert metrics_sd["HR"] == [-1, -1, -1, -1], "incorrect HR_sd"
        assert metrics_sd["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2_sd"
        assert metrics_sd["activity"] == [-1, -1, -1, -1], "incorrect activity_sd"
        assert metrics_sd["RR_manual"] == [-1, -1, -1, -1], "incorrect RR_manual_sd"
        assert metrics_sd["HR_manual"] == [-1, -1, -1, -1], "incorrect HR_manual_sd"
        assert metrics_sd["SpO2_manual"] == [-1, -1, -1, -1], "incorrect SpO2_manual_sd"
        assert metrics_sd["body_temp_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect body_temp_manual_sd"
        assert metrics_sd["weight_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect weight_manual_sd"
        assert metrics_sd["blood_sugar_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect blood_sugar_manual_sd"
        assert metrics_sd["signal_quality_status"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect signal_quality_status"
        assert metrics_sd["has_manual_reading"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect has_manual_reading (sd)"


    def test_minutes_missing_all_health_input_data_valid(self):
        # missing health input data
        # missing sensor data

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "1800-08-01T10:10:01",
                "stop_datetime": "1800-08-01T10:10:05",
                "resolution": "minutes",
            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        metrics = response[event["queryStringParameters"]["id"]]["metrics"]
        metrics_sd = response[event["queryStringParameters"]["id"]]["metrics_SD"]

        assert metrics["listtime"] == "1800-08-01 10:10:05", "incorrect datetime"
        assert metrics["BP_Sys"] == -1, "incorrect BP Sys"
        assert metrics["BP_Dia"] == -1, "incorrect BP Dia"
        assert metrics["RR"] == -1, "incorrect RR"
        assert metrics["HR"] == -1, "incorrect HR"
        assert metrics["SpO2"] == -1, "incorrect SpO2"
        assert metrics["activity"] == -1, "incorrect activity"
        assert metrics["RR_manual"] == -1, "incorrect RR_manual"
        assert metrics["HR_manual"] == -1, "incorrect HR_manual"
        assert metrics["SpO2_manual"] == -1, "incorrect SpO2_manual"
        assert metrics["body_temp_manual"] == -1, "incorrect body_temp_manual"
        assert metrics["weight_manual"] == -1, "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual"
        assert metrics["signal_quality_status"] == -1, "incorrect signal_quality_status"
        assert metrics["has_manual_reading"] == -1, "incorrect has_manual_reading"

        assert (
            metrics_sd["listtime"] == "1800-08-01 10:10:05"
        ), "incorrect datetime (metrics sd)"
        assert metrics_sd["BP_Sys"] == -1, "incorrect BP Sys (metrics sd)"
        assert metrics_sd["BP_Dia"] == -1, "incorrect BP Dia (metrics sd)"
        assert metrics_sd["RR"] == -1, "incorrect RR (metrics sd)"
        assert metrics_sd["HR"] == -1, "incorrect HR (metrics sd)"
        assert metrics_sd["SpO2"] == -1, "incorrect SpO2 (metrics sd)"
        assert metrics_sd["activity"] == -1, "incorrect activity (metrics sd)"
        assert metrics_sd["RR_manual"] == -1, "incorrect RR_manual_sd"
        assert metrics_sd["HR_manual"] == -1, "incorrect HR_manual_sd"
        assert metrics_sd["SpO2_manual"] == -1, "incorrect SpO2_manual_sd"
        assert metrics_sd["body_temp_manual"] == -1, "incorrect body_temp_manual_sd"
        assert metrics_sd["weight_manual"] == -1, "incorrect weight_manual_sd"
        assert metrics_sd["blood_sugar_manual"] == -1, "incorrect blood_sugar_manual_sd"
        assert (
            metrics_sd["signal_quality_status"] == -1
        ), "incorrect signal_quality_status"
        assert (
            metrics_sd["has_manual_reading"] == -1
        ), "incorrect has_manual_reading (sd)"


    def test_hourly_available_health_input_data_valid(self):
        # available health input data
        # missing sensor data

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "1901-08-01T10:10:00",
                "stop_datetime": "1901-08-01T13:59:59",
                "resolution": "hourly",
                "utc_offset": "+08:00",

            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        metrics = response[event["queryStringParameters"]["id"]]["metrics"]
        metrics_sd = response[event["queryStringParameters"]["id"]]["metrics_SD"]

        assert metrics["listtime"] == [
            "1901-08-01 10:00:00",
            "1901-08-01 11:00:00",
            "1901-08-01 12:00:00",
            "1901-08-01 13:00:00",
        ], "incorrect datetime"
        assert metrics["BP_Sys"] == [
            101,
            103,
            -1,
            -1,
        ], "incorrect BP Sys"
        assert metrics["BP_Dia"] == [61, -1, 63, -1], "incorrect BP Dia"
        assert metrics["RR"] == [31, 13, -1, -1], "incorrect RR"
        assert metrics["HR"] == [71, 73, -1, -1], "incorrect HR"
        assert metrics["SpO2"] == [87, 91, -1, -1], "incorrect SpO2"
        assert metrics["activity"] == [-1, -1, -1, -1], "incorrect activity"
        assert metrics["weight_manual"] == [51, 81, -1, -1], "incorrect weight_manual"
        assert [round(val, 2) for val in metrics["blood_sugar_manual"]] == [
            5.3,
            -1,
            5.6,
            -1,
        ], "incorrect blood_sugar_manual"
        assert metrics["has_manual_reading"] == [
            1,
            1,
            1,
            1,
        ], "incorrect has_manual_reading"

        assert metrics_sd["listtime"] == [
            "1901-08-01 10:00:00",
            "1901-08-01 11:00:00",
            "1901-08-01 12:00:00",
            "1901-08-01 13:00:00",
        ], "incorrect datetime"
        assert metrics_sd["BP_Sys"] == [
            1,
            1,
            -1,
            -1,
        ], "incorrect BP Sys_sd"

        assert metrics_sd["BP_Dia"] == [1, -1, 1, -1], "incorrect BP_Dia_sd"
        assert metrics_sd["RR"] == [1, 1, -1, -1], "incorrect RR_sd"
        assert metrics_sd["HR"] == [1, 1, -1, -1], "incorrect HR_sd"
        assert metrics_sd["SpO2"] == [1, 1, -1, -1], "incorrect SpO2_sd"
        assert metrics_sd["activity"] == [-1, -1, -1, -1], "incorrect activity_sd"
        assert metrics_sd["weight_manual"] == [
            1,
            1,
            -1,
            -1,
        ], "incorrect weight_manual_sd"
        assert [round(val, 2) for val in metrics_sd["blood_sugar_manual"]] == [
            0,
            -1,
            0,
            -1,
        ], "incorrect blood_sugar_manual_sd"


    def test_hourly_missing_all_health_input_data_valid(self):
        # missing health input data
        # missing sensor data

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "1800-08-01T10:10:01",
                "stop_datetime": "1800-08-01T10:10:05",
                "resolution": "hourly",
                "utc_offset": "+08:00",
            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict
        
        metrics = response[event["queryStringParameters"]["id"]]["metrics"]
        metrics_sd = response[event["queryStringParameters"]["id"]]["metrics_SD"]

        assert metrics["listtime"] == ['1800-08-01 10:00:00'], "incorrect datetime"
        assert metrics["BP_Sys"] == [-1], "incorrect BP Sys"
        assert metrics["BP_Dia"] == [-1], "incorrect BP Dia"
        assert metrics["RR"] == [-1], "incorrect RR"
        assert metrics["HR"] == [-1], "incorrect HR"
        assert metrics["SpO2"] == [-1], "incorrect SpO2"
        assert metrics["activity"] == [-1], "incorrect activity"
        assert metrics["weight_manual"] == [-1], "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == [-1], "incorrect blood_sugar_manual"
        assert metrics["has_manual_reading"] == [-1], "incorrect has_manual_reading"

        assert (
            metrics_sd["listtime"] == ['1800-08-01 10:00:00']
        ), "incorrect datetime (metrics sd)"
        assert metrics_sd["BP_Sys"] == [-1], "incorrect BP Sys (metrics sd)"
        assert metrics_sd["BP_Dia"] == [-1], "incorrect BP Dia (metrics sd)"
        assert metrics_sd["RR"] == [-1], "incorrect RR (metrics sd)"
        assert metrics_sd["HR"] == [-1], "incorrect HR (metrics sd)"
        assert metrics_sd["SpO2"] == [-1], "incorrect SpO2 (metrics sd)"
        assert metrics_sd["activity"] == [-1], "incorrect activity (metrics sd)"
        assert metrics_sd["weight_manual"] == [-1], "incorrect weight_manual_sd"
        assert metrics_sd["blood_sugar_manual"] == [-1], "incorrect blood_sugar_manual_sd"


    def test_daily_available_health_input_data_valid(self):
        # available health input data
        # missing sensor data

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "1901-09-01T00:00:00",
                "stop_datetime": "1901-09-05T00:00:00",
                "resolution": "daily",
                "utc_offset": "00:00",
            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        metrics = response[event["queryStringParameters"]["id"]]["metrics"]
        metrics_sd = response[event["queryStringParameters"]["id"]]["metrics_SD"]

        assert metrics["listdate"] == [
            "1901-09-01 00:00:00",
            "1901-09-02 00:00:00",
            "1901-09-03 00:00:00",
            "1901-09-04 00:00:00",
            "1901-09-05 00:00:00",
        ], "incorrect datetime"
        assert metrics["BP_Sys"] == [101, 103, -1, -1, 111], "incorrect BP Sys"
        assert metrics["BP_Dia"] == [61, -1, 63, -1, -1], "incorrect BP Dia"
        assert metrics["RR"] == [31, 33, -1, -1, -1], "incorrect RR"
        assert metrics["HR"] == [71, 73, -1, -1, -1], "incorrect HR"
        assert metrics["SpO2"] == [87, 91, -1, -1, -1], "incorrect SpO2"
        assert metrics["activity"] == [-1, -1, -1, -1, -1], "incorrect activity"
        assert metrics["weight_manual"] == [
            51,
            53,
            -1,
            -1,
            -1,
        ], "incorrect weight_manual"
        assert [round(val, 2) for val in metrics["blood_sugar_manual"]] == [
            5.3,
            -1,
            5.6,
            -1,
            -1,
        ], "incorrect blood_sugar_manual"
        assert metrics["has_manual_reading"] == [
            1,
            1,
            1,
            1,
            1,
        ], "incorrect has_manual_reading"


        assert metrics_sd["listdate"] == [
            "1901-09-01 00:00:00",
            "1901-09-02 00:00:00",
            "1901-09-03 00:00:00",
            "1901-09-04 00:00:00",
            "1901-09-05 00:00:00",
        ], "incorrect datetime"
        assert [round(val, 2) for val in metrics_sd["BP_Sys"]] == [1, 1, -1, -1, 1], "incorrect BP_Sys_sd"
        assert metrics_sd["BP_Dia"] == [1, -1, 1, -1, -1], "incorrect BP Dia"
        assert metrics_sd["RR"] == [1, 1, -1, -1, -1], "incorrect RR"
        assert metrics_sd["HR"] == [1, 1, -1, -1, -1], "incorrect HR"
        assert metrics_sd["SpO2"] == [1, 1, -1, -1, -1], "incorrect SpO2"
        assert metrics_sd["activity"] == [-1, -1, -1, -1, -1], "incorrect activity"
        assert [round(val, 2) for val in metrics_sd["weight_manual"]] == [
            1,
            1,
            -1,
            -1,
            -1,
        ], "incorrect weight_manual_sd"
        assert [round(val, 2) for val in metrics_sd["blood_sugar_manual"]] == [
            0,
            -1,
            0,
            -1,
            -1,
        ], "incorrect blood_sugar_manual_sd"


    def test_daily_missing_all_health_input_data_valid(self):
        # missing health input data
        # missing sensor data

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-2",
                "start_datetime": "1701-09-01T00:00:00",
                "stop_datetime": "1701-09-05T00:00:00",
                "resolution": "daily",
                "utc_offset": "00:00",
            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        metrics = response[event["queryStringParameters"]["id"]]["metrics"]
        metrics_sd = response[event["queryStringParameters"]["id"]]["metrics_SD"]

        assert metrics["listdate"] == [
            "1701-09-01 00:00:00",
            "1701-09-02 00:00:00",
            "1701-09-03 00:00:00",
            "1701-09-04 00:00:00",
            "1701-09-05 00:00:00",
        ], "incorrect datetime"
        assert metrics["BP_Sys"] == [-1, -1, -1, -1, -1], "incorrect BP Sys"
        assert metrics["BP_Dia"] == [-1, -1, -1, -1, -1], "incorrect BP Dia"
        assert metrics["RR"] == [-1, -1, -1, -1, -1], "incorrect RR"
        assert metrics["HR"] == [-1, -1, -1, -1, -1], "incorrect HR"
        assert metrics["SpO2"] == [-1, -1, -1, -1, -1], "incorrect SpO2"
        assert metrics["activity"] == [-1, -1, -1, -1, -1], "incorrect activity"
        assert metrics["weight_manual"] == [
            -1,
            -1,
            -1,
            -1,
            -1,
        ], "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == [
            -1,
            -1,
            -1,
            -1,
            -1,
        ], "incorrect blood_sugar_manual"
        assert metrics["has_manual_reading"] == [
            -1,
            -1,
            -1,
            -1,
            -1,
        ], "incorrect has_manual_reading"

        assert metrics["has_valid_other_reading"] == [-1, -1, -1, -1, -1], "incorrect has_valid_other_reading"

        assert metrics_sd["listdate"] == [
            "1701-09-01 00:00:00",
            "1701-09-02 00:00:00",
            "1701-09-03 00:00:00",
            "1701-09-04 00:00:00",
            "1701-09-05 00:00:00",
        ], "incorrect datetime (metrics sd)"
        assert metrics_sd["BP_Sys"] == [
            -1,
            -1,
            -1,
            -1,
            -1,
        ], "incorrect BP Sys (metrics sd)"
        assert metrics_sd["BP_Dia"] == [
            -1,
            -1,
            -1,
            -1,
            -1,
        ], "incorrect BP Dia (metrics sd)"
        assert metrics_sd["RR"] == [-1, -1, -1, -1, -1], "incorrect RR (metrics sd)"
        assert metrics_sd["HR"] == [-1, -1, -1, -1, -1], "incorrect HR (metrics sd)"
        assert metrics_sd["SpO2"] == [-1, -1, -1, -1, -1], "incorrect SpO2 (metrics sd)"
        assert metrics_sd["activity"] == [-1, -1, -1, -1, -1], "incorrect activity (metrics sd)"
        assert metrics_sd["weight_manual"] == [
            -1,
            -1,
            -1,
            -1,
            -1,
        ], "incorrect weight_manual_sd"
        assert metrics_sd["blood_sugar_manual"] == [
            -1,
            -1,
            -1,
            -1,
            -1,
        ], "incorrect blood_sugar_manual_sd"


class TestQueryTrendsBPDevice:

    @pytest.fixture(autouse=True)
    def setup(self):

        # setup code
        user_id = "-21"
        pk = f'{user_id}#bp-device'

        # input data for minutes test
        bp_device_minutes_inputs = [
            {
                "pk": pk,
                "datetime": "1900-08-01 10:10:01",
                "bp_sys": 100,
                "bp_dia": 60,
            },
            {
                "pk": pk,
                "datetime": "1900-08-01 10:10:02",
                "bp_sys": 102,
                "bp_dia": 62,
            },
            {
                "pk": pk,
                "datetime": "1900-08-01 10:10:03",
                "bp_sys": 104,
                "bp_dia": 64,
            },
            {
                "pk": pk,
                "datetime": "1900-08-01 10:10:04",
                "bp_sys": 106,
                "bp_dia": 66,
            },
        ]


        # input data for hourly test
        bp_device_hourly_inputs = [
            {
                "pk": pk,
                "datetime": "1901-08-01 10:10:01",
                "bp_sys": 100,
                "bp_dia": 60,

            },
            {
                "pk": pk,
                "datetime": "1901-08-01 10:10:02",
                "bp_sys": 101,
                "bp_dia": 61,

            },
            {
                "pk": pk,
                "datetime": "1901-08-01 11:11:01",
                "bp_sys": 102,
                "bp_dia": 62,

            },
            {
                "pk": pk,
                "datetime": "1901-08-01 11:11:02",
                "bp_sys": 102,
                "bp_dia": 62,

            },
            {
                "pk": pk,
                "datetime": "1901-08-01 11:12:00",
                "bp_sys": 103,
                "bp_dia": 63,

            },

        ]

        # input data for daily test
        bp_device_daily_inputs = [
            {
                "pk": pk,
                "datetime": "1901-08-01 10:10:01",
                "bp_sys": 100,
                "bp_dia": 60,

            },
            {
                "pk": pk,
                "datetime": "1901-08-01 10:10:02",
                "bp_sys": 101,
                "bp_dia": 61,

            },
            {
                "pk": pk,
                "datetime": "1901-08-02 11:11:01",
                "bp_sys": 102,
                "bp_dia": 62,

            },
            {
                "pk": pk,
                "datetime": "1901-08-02 11:11:02",
                "bp_sys": 103,
                "bp_dia": 63,

            },
            {
                "pk": pk,
                "datetime": "1901-08-02 11:12:00",
                "bp_sys": 104,
                "bp_dia": 64,

            },

        ]


        bp_device_minutes_inputs = convert_floats_to_decimals(bp_device_minutes_inputs)
        batch_write_items(db_table_device_readings, bp_device_minutes_inputs)

        bp_device_hourly_inputs = convert_floats_to_decimals(bp_device_hourly_inputs)
        batch_write_items(db_table_device_readings, bp_device_hourly_inputs)

        for data in bp_device_hourly_inputs:
            start_date, stop_date = hourly_start_stop_timeframe(
                user_id=user_id, time_utc_str=data["datetime"]
            )
            handle_update_hourly_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        bp_device_daily_inputs = convert_floats_to_decimals(bp_device_daily_inputs)
        batch_write_items(db_table_device_readings, bp_device_daily_inputs)

        for data in bp_device_daily_inputs:
            start_date, stop_date = daily_start_stop_timeframe(
                user_id=user_id, time_utc_str=data["datetime"]
            )
            handle_update_daily_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        yield

        # teardown code
        with db_table_device_readings.batch_writer() as batch:
            for item in bp_device_minutes_inputs:
                batch.delete_item(
                    Key={"pk": item["pk"], "datetime": item["datetime"]}
                )

        with db_table_device_readings.batch_writer() as batch:
            for item in bp_device_hourly_inputs:
                batch.delete_item(
                    Key={"pk": item["pk"], "datetime": item["datetime"]}
                )

        for data in bp_device_hourly_inputs:
            start_date, stop_date = hourly_start_stop_timeframe(
                user_id=user_id, time_utc_str=data['datetime']
            )

            with db_table_metric_hourly_cache.batch_writer() as batch:
                batch.delete_item(Key={'userId': user_id, 'dateTimeUpdated': start_date.strftime('%Y-%m-%d %H:%M:%S')})



        with db_table_device_readings.batch_writer() as batch:
            for item in bp_device_daily_inputs:
                batch.delete_item(
                    Key={"pk": item["pk"], "datetime": item["datetime"]}
                )

        for data in bp_device_daily_inputs:
            start_date, stop_date = daily_start_stop_timeframe(
                user_id=user_id, time_utc_str=data['datetime']
            )

            with db_table_metric_daily_cache.batch_writer() as batch:
                batch.delete_item(Key={'userId': user_id, 'dateTimeUpdated': start_date.strftime('%Y-%m-%d %H:%M:%S')})


    def test_minutes_available_bp_device_input(self):
        # missing some health input data
        # missing sensor data

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-21",
                "start_datetime": "1900-08-01T10:10:01",
                "stop_datetime": "1900-08-01T10:10:05",
                "resolution": "minutes",
            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        metrics = response[event["queryStringParameters"]["id"]]["metrics"]
        metrics_sd = response[event["queryStringParameters"]["id"]]["metrics_SD"]

        assert metrics["listtime"] == [
            "1900-08-01 10:10:01",
            "1900-08-01 10:10:02",
            "1900-08-01 10:10:03",
            "1900-08-01 10:10:04",
        ], "incorrect datetime"
        assert metrics["BP_Sys"] == [-1, -1, -1, -1], "incorrect BP Sys"
        assert metrics["BP_Dia"] == [-1, -1, -1, -1], "incorrect BP Dia"
        assert metrics["RR"] == [-1, -1, -1, -1], "incorrect RR"
        assert metrics["HR"] == [-1, -1, -1, -1], "incorrect HR"
        assert metrics["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2"
        assert metrics["activity"] == [-1, -1, -1, -1], "incorrect activity"
        assert metrics["RR_manual"] == [-1, -1, -1, -1], "incorrect RR_manual"
        assert metrics["HR_manual"] == [-1, -1, -1, -1], "incorrect HR_manual"
        assert metrics["SpO2_manual"] == [-1, -1, -1, -1], "incorrect SpO2_manual"
        assert metrics["body_temp_manual"] == [-1, -1, -1, -1], "incorrect body_temp_manual"
        assert metrics["weight_manual"] == [-1, -1, -1, -1], "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == [-1, -1, -1, -1], "incorrect blood_sugar_manual"
        assert metrics["signal_quality_status"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect signal_quality_status"
        assert metrics["has_manual_reading"] == [-1, -1, -1, -1], "incorrect has_manual_reading"

        assert metrics_sd["listtime"] == [
            "1900-08-01 10:10:01",
            "1900-08-01 10:10:02",
            "1900-08-01 10:10:03",
            "1900-08-01 10:10:04",
        ], "incorrect datetime"
        assert metrics_sd["BP_Sys"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect BP Sys"
        assert metrics_sd["BP_Dia"] == [-1, -1, -1, -1], "incorrect BP Dia"
        assert metrics_sd["RR"] == [-1, -1, -1, -1], "incorrect RR"
        assert metrics_sd["HR"] == [-1, -1, -1, -1], "incorrect HR"
        assert metrics_sd["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2"
        assert metrics_sd["activity"] == [-1, -1, -1, -1], "incorrect activity sd"
        assert metrics_sd["RR_manual"] == [-1, -1, -1, -1], "incorrect RR_manual_sd"
        assert metrics_sd["HR_manual"] == [-1, -1, -1, -1], "incorrect HR_manual_sd"
        assert metrics_sd["SpO2_manual"] == [-1, -1, -1, -1], "incorrect SpO2_manual_sd"
        assert metrics_sd["body_temp_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect body_temp_manual_sd"
        assert metrics_sd["weight_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect weight_manual_sd"
        assert metrics_sd["blood_sugar_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect blood_sugar_manual_sd"
        assert metrics_sd["signal_quality_status"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect signal_quality_status"
        assert metrics_sd["has_manual_reading"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect has_manual_reading (sd)"
        assert metrics["bp_sys_device"] == [100,102,104,106,], "incorrect BP bp_sys_device"
        assert metrics["bp_dia_device"] == [60, 62, 64, 66], "incorrect bp_dia_device"
        assert metrics["has_valid_other_reading"] == [1, 1, 1, 1], "incorrect metrics"


    def test_hourly_available_bp_device_input(self):
        # available health input data
        # missing sensor data

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-21",
                "start_datetime": "1901-08-01T10:10:00",
                "stop_datetime": "1901-08-01T13:59:59",
                "resolution": "hourly",
                "utc_offset": "+08:00",

            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        metrics = response[event["queryStringParameters"]["id"]]["metrics"]
        metrics_sd = response[event["queryStringParameters"]["id"]]["metrics_SD"]

        assert metrics["listtime"] == [
            "1901-08-01 10:00:00",
            "1901-08-01 11:00:00",
            "1901-08-01 12:00:00",
            "1901-08-01 13:00:00",
        ], "incorrect datetime"
        assert metrics["BP_Sys"] == [
            101,
            102,
            -1,
            -1,
        ], "incorrect BP Sys"
        assert metrics["BP_Dia"] == [61, 62, -1, -1], "incorrect BP Dia"
        assert metrics["RR"] == [-1, -1, -1, -1], "incorrect RR"
        assert metrics["HR"] == [-1, -1, -1, -1], "incorrect HR"
        assert metrics["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2"
        assert metrics["activity"] == [-1, -1, -1, -1], "incorrect activity"
        assert metrics["weight_manual"] == [-1, -1, -1, -1], "incorrect weight_manual"
        assert [round(val, 2) for val in metrics["blood_sugar_manual"]] == [-1, -1, -1, -1], "incorrect blood_sugar_manual"
        assert metrics["has_manual_reading"] == [-1, -1, -1, -1], "incorrect has_manual_reading"
        assert metrics["has_valid_other_reading"] == [1, 1, -1, -1], "incorrect has_valid_other_reading"

        assert metrics_sd["listtime"] == [
            "1901-08-01 10:00:00",
            "1901-08-01 11:00:00",
            "1901-08-01 12:00:00",
            "1901-08-01 13:00:00",
        ], "incorrect datetime"
        assert metrics_sd["BP_Sys"] == [
            1,
            1,
            -1,
            -1,
        ], "incorrect BP Sys_sd"

        assert metrics_sd["BP_Dia"] == [1, 1, -1, -1], "incorrect BP_Dia_sd"
        assert metrics_sd["RR"] == [-1, -1, -1, -1], "incorrect RR_sd"
        assert metrics_sd["HR"] == [-1, -1, -1, -1], "incorrect HR_sd"
        assert metrics_sd["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2_sd"
        assert metrics_sd["activity"] == [-1, -1, -1, -1], "incorrect activity_sd"
        assert metrics_sd["weight_manual"] == [-1, -1, -1, -1], "incorrect weight_manual_sd"
        assert [round(val, 2) for val in metrics_sd["blood_sugar_manual"]] == [-1, -1, -1, -1], "incorrect blood_sugar_manual_sd"


    def test_daily_available_bp_device_input(self):
        # available health input data
        # missing sensor data

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-21",
                "start_datetime": "1901-08-01T00:00:00",
                "stop_datetime": "1901-08-04T00:00:00",
                "resolution": "daily",
                "utc_offset": "00:00",
            },
        }


        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        metrics = response[event["queryStringParameters"]["id"]]["metrics"]
        metrics_sd = response[event["queryStringParameters"]["id"]]["metrics_SD"]

        assert metrics["listdate"] == [
            "1901-08-01 00:00:00",
            "1901-08-02 00:00:00",
            "1901-08-03 00:00:00",
            "1901-08-04 00:00:00",
        ], "incorrect datetime"
        assert metrics["BP_Sys"] == [
            102,
            103,
            -1,
            -1,
        ], "incorrect BP Sys"
        assert metrics["BP_Dia"] == [62, 63, -1, -1], "incorrect BP Dia"
        assert metrics["RR"] == [-1, -1, -1, -1], "incorrect RR"
        assert metrics["HR"] == [-1, -1, -1, -1], "incorrect HR"
        assert metrics["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2"
        assert metrics["activity"] == [-1, -1, -1, -1], "incorrect activity"
        assert metrics["weight_manual"] == [-1, -1, -1, -1], "incorrect weight_manual"
        assert [round(val, 2) for val in metrics["blood_sugar_manual"]] == [-1, -1, -1, -1], "incorrect blood_sugar_manual"
        assert metrics["has_manual_reading"] == [-1, -1, -1, -1], "incorrect has_manual_reading"
        assert metrics["has_valid_other_reading"] == [1, 1, -1, -1], "incorrect has_valid_other_reading"

        assert metrics_sd["listdate"] == [
            "1901-08-01 00:00:00",
            "1901-08-02 00:00:00",
            "1901-08-03 00:00:00",
            "1901-08-04 00:00:00",
        ], "incorrect datetime"
        assert metrics_sd["BP_Sys"] == [
            1,
            1,
            -1,
            -1,
        ], "incorrect BP Sys_sd"

        assert metrics_sd["BP_Dia"] == [1, 1, -1, -1], "incorrect BP_Dia_sd"
        assert metrics_sd["RR"] == [-1, -1, -1, -1], "incorrect RR_sd"
        assert metrics_sd["HR"] == [-1, -1, -1, -1], "incorrect HR_sd"
        assert metrics_sd["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2_sd"
        assert metrics_sd["activity"] == [-1, -1, -1, -1], "incorrect activity_sd"
        assert metrics_sd["weight_manual"] == [-1, -1, -1, -1], "incorrect weight_manual_sd"
        assert [round(val, 2) for val in metrics_sd["blood_sugar_manual"]] == [-1, -1, -1, -1], "incorrect blood_sugar_manual_sd"


class TestQueryTrendsEMR:

    @pytest.fixture(autouse=True)
    def setup(self):

        # setup code
        user_id = "-20"
        pk = f'{user_id}#emr'

        # input data for minutes test
        emr_minutes_inputs = [
            {
                "pk": pk,
                "datetime": "1900-08-01 10:10:01",
                "bp_sys": 100,
                "bp_dia": 60,
                "rr": 60,
                "hr": 20,
                "spo2": 70,
                "weight": 70,
                "body_temperature": 36.0,
                "blood_sugar": 90,
                "datetime_data_collected": "1900-08-01 10:10:00"
            },
            {
                "pk": pk,
                "datetime": "1900-08-01 10:10:02",
                "bp_sys": 102,
                "bp_dia": 62,
                "rr": 62,
                "hr": 22,
                "spo2": 72,
                "weight": 72,
                "body_temperature": 38.0,
                "blood_sugar": 92,
                "datetime_data_collected": "1900-08-01 10:10:00"
            },
            {
                "pk": pk,
                "datetime": "1900-08-01 10:10:03",
                "bp_sys": 104,
                "bp_dia": 64,
                "rr": 64,
                "hr": 24,
                "spo2": 74,
                "weight": 74,
                "body_temperature": 40.0,
                "blood_sugar": 94,
                "datetime_data_collected": "1900-08-01 10:10:00"
            },
            {
                "pk": pk,
                "datetime": "1900-08-01 10:10:04",
                "bp_sys": 106,
                "bp_dia": 66,
                "rr": 66,
                "hr": 26,
                "spo2": 76,
                "weight": 76,
                "body_temperature": 42.0,
                "blood_sugar": 96,
                "datetime_data_collected": "1900-08-01 10:10:00"                
            },
        ]


        # input data for hourly test
        emr_hourly_inputs = [
            {
                "pk": pk,
                "datetime": "1901-08-01 10:10:01",
                "bp_sys": 100,
                "bp_dia": 60,
                "rr": 60,
                "hr": 20,
                "spo2": 70,
                "weight": 70,
                "body_temperature": 40.0,
                "blood_sugar": 90

            },
            {
                "pk": pk,
                "datetime": "1901-08-01 10:10:02",
                "bp_sys": 101,
                "bp_dia": 61,
                "rr": 61,
                "hr": 21,
                "spo2": 71,
                "weight": 71,
                "body_temperature": 41.0,
                "blood_sugar": 91
            },
            {
                "pk": pk,
                "datetime": "1901-08-01 11:11:01",
                "bp_sys": 102,
                "bp_dia": 62,
                "rr": 62,
                "hr": 22,
                "spo2": 72,
                "weight": 72,
                "body_temperature": 42.0,
                "blood_sugar": 92
            },
            {
                "pk": pk,
                "datetime": "1901-08-01 11:11:02",
                "bp_sys": 102,
                "bp_dia": 62,
                "rr": 62,
                "hr": 22,
                "spo2": 72,
                "weight": 72,
                "body_temperature": 42.0,
                "blood_sugar": 92
            },
            {
                "pk": pk,
                "datetime": "1901-08-01 11:12:00",
                "bp_sys": 103,
                "bp_dia": 63,
                "rr": 63,
                "hr": 23,
                "spo2": 73,
                "weight": 73,
                "body_temperature": 43.0,
                "blood_sugar": 93
            },

        ]

        # input data for daily test
        emr_daily_inputs = [
            {
                "pk": pk,
                "datetime": "1901-08-01 10:10:01",
                "bp_sys": 100,
                "bp_dia": 60,
                "rr": 60,
                "hr": 20,
                "spo2": 70,
                "weight": 70,
                "body_temperature": 40.0,
                "blood_sugar": 90
            },
            {
                "pk": pk,
                "datetime": "1901-08-01 10:10:02",
                "bp_sys": 101,
                "bp_dia": 61,
                "rr": 61,
                "hr": 21,
                "spo2": 71,
                "weight": 71,
                "body_temperature": 41.0,
                "blood_sugar": 91

            },
            {
                "pk": pk,
                "datetime": "1901-08-02 11:11:01",
                "bp_sys": 102,
                "bp_dia": 62,
                "rr": 62,
                "hr": 22,
                "spo2": 72,
                "weight": 72,
                "body_temperature": 42.0,
                "blood_sugar": 92
            },
            {
                "pk": pk,
                "datetime": "1901-08-02 11:11:02",
                "bp_sys": 103,
                "bp_dia": 63,
                "rr": 63,
                "hr": 23,
                "spo2": 73,
                "weight": 73,
                "body_temperature": 43.0,
                "blood_sugar": 93
            },
            {
                "pk": pk,
                "datetime": "1901-08-02 11:12:00",
                "bp_sys": 104,
                "bp_dia": 64,
                "rr": 64,
                "hr": 24,
                "spo2": 74,
                "weight": 74,
                "body_temperature": 44.0,
                "blood_sugar": 94
            },

        ]


        emr_minutes_inputs = convert_floats_to_decimals(emr_minutes_inputs)
        batch_write_items(db_table_device_readings, emr_minutes_inputs)

        yield

        # teardown code
        with db_table_device_readings.batch_writer() as batch:
            for item in emr_minutes_inputs:
                batch.delete_item(
                    Key={"pk": item["pk"], "datetime": item["datetime"]}
                )


    def test_minutes_available_emr_input(self):
        # missing some health input data
        # missing sensor data

        event = {
            "path": "/dev/query/trends",
            "queryStringParameters": {
                "id": "-20",
                "start_datetime": "1900-08-01T10:10:01",
                "stop_datetime": "1900-08-01T10:10:05",
                "resolution": "minutes",
            },
        }

        event["headers"] = event["headers"] = {"Authorization": f"Bearer {token}"}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]  # convert response to dict

        metrics = response[event["queryStringParameters"]["id"]]["metrics"]
        metrics_sd = response[event["queryStringParameters"]["id"]]["metrics_SD"]

        assert metrics["listtime"] == [
            "1900-08-01 10:10:00",
            "1900-08-01 10:10:00",
            "1900-08-01 10:10:00",
            "1900-08-01 10:10:00",
        ], "incorrect datetime"
        assert metrics["BP_Sys"] == [-1, -1, -1, -1], "incorrect BP Sys"
        assert metrics["BP_Dia"] == [-1, -1, -1, -1], "incorrect BP Dia"
        assert metrics["RR"] == [-1, -1, -1, -1], "incorrect RR"
        assert metrics["HR"] == [-1, -1, -1, -1], "incorrect HR"
        assert metrics["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2"
        assert metrics["activity"] == [-1, -1, -1, -1], "incorrect activity"
        assert metrics["RR_manual"] == [-1, -1, -1, -1], "incorrect RR_manual"
        assert metrics["HR_manual"] == [-1, -1, -1, -1], "incorrect HR_manual"
        assert metrics["SpO2_manual"] == [-1, -1, -1, -1], "incorrect SpO2_manual"
        assert metrics["body_temp_manual"] == [-1, -1, -1, -1], "incorrect body_temp_manual"
        assert metrics["weight_manual"] == [-1, -1, -1, -1], "incorrect weight_manual"
        assert metrics["blood_sugar_manual"] == [-1, -1, -1, -1], "incorrect blood_sugar_manual"
        assert metrics["signal_quality_status"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect signal_quality_status"
        assert metrics["has_manual_reading"] == [-1, -1, -1, -1], "incorrect has_manual_reading"

        assert metrics_sd["listtime"] == [
            "1900-08-01 10:10:00",
            "1900-08-01 10:10:00",
            "1900-08-01 10:10:00",
            "1900-08-01 10:10:00",
        ], "incorrect datetime"
        assert metrics_sd["BP_Sys"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect BP Sys"
        assert metrics_sd["BP_Dia"] == [-1, -1, -1, -1], "incorrect BP Dia"
        assert metrics_sd["RR"] == [-1, -1, -1, -1], "incorrect RR"
        assert metrics_sd["HR"] == [-1, -1, -1, -1], "incorrect HR"
        assert metrics_sd["SpO2"] == [-1, -1, -1, -1], "incorrect SpO2"
        assert metrics_sd["activity"] == [-1, -1, -1, -1], "incorrect activity sd"
        assert metrics_sd["RR_manual"] == [-1, -1, -1, -1], "incorrect RR_manual_sd"
        assert metrics_sd["HR_manual"] == [-1, -1, -1, -1], "incorrect HR_manual_sd"
        assert metrics_sd["SpO2_manual"] == [-1, -1, -1, -1], "incorrect SpO2_manual_sd"
        assert metrics_sd["body_temp_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect body_temp_manual_sd"
        assert metrics_sd["weight_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect weight_manual_sd"
        assert metrics_sd["blood_sugar_manual"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect blood_sugar_manual_sd"
        assert metrics_sd["signal_quality_status"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect signal_quality_status"
        assert metrics_sd["has_manual_reading"] == [
            -1,
            -1,
            -1,
            -1,
        ], "incorrect has_manual_reading (sd)"
        assert metrics["bp_sys_emr"] == [100,102,104,106,], "incorrect BP bp_sys_emr"
        assert metrics["bp_dia_emr"] == [60, 62, 64, 66], "incorrect bp_dia_emr"
        assert metrics["RR_emr"] == [60, 62, 64, 66], "incorrect RR_emr"
        assert metrics["HR_emr"] == [20, 22, 24, 26], "incorrect HR_emr"
        assert metrics["SpO2_emr"] == [70, 72, 74, 76], "incorrect SpO2_emr"
        assert metrics["body_temp_emr"] == [36.0, 38.0, 40.0, 42.0], "incorrect body_temp_emr"
        assert metrics["weight_emr"] == [70.0, 72.0, 74.0, 76.0], "incorrect weight_emr"
        assert metrics["blood_sugar_emr"] == [90.0, 92.0, 94.0, 96.0], "incorrect blood_sugar_emr"


if __name__ == "__main__":
    test_case_1()
    test_case_2()
    test_case_3()
    test_case_4()  # check that RR_sd, HR_sd, SpO2_sd are available in minutes trend
    TestQueryTrendsMinutes().test_query_trend_minutes_valid()
    TestQueryTrendsMinutes().test_query_trend_minutes_invalid_datetime_format()
    TestQueryTrendsMinutes().test_query_trend_minutes_valid_with_health_input()
    TestQueryTrendsMinutes().test_query_trend_minutes_valid_with_health_input_and_bp_device_reading()
    TestQueryTrendsMinutes().test_query_trend_minutes_valid_with_health_input_and_emr_reading()
    TestQueryTrendsHourly().test_query_trend_hourly_valid()
    TestQueryTrendsHourly().test_query_trend_hourly_invalid_datetime_format()
    TestQueryTrendsHourly().test_query_trend_hourly_valid_with_health_input()
    TestQueryTrendsHourly().test_query_trend_hourly_valid_with_health_input_and_bp_device_reading()
    TestQueryTrendsDaily().test_query_trend_daily_valid()
    TestQueryTrendsDaily().test_query_trend_daily_invalid_datetime_format()
    TestQueryTrendsDaily().test_query_trend_daily_valid_with_health_input()
    TestQueryTrendsDaily().test_query_trend_daily_valid_with_health_input_and_bp_device_reading()
    TestQueryTrendsHealthInput().test_minutes_available_health_input_data_valid()
    TestQueryTrendsHealthInput().test_minutes_missing_some_health_input_data_valid()
    TestQueryTrendsHealthInput().test_minutes_missing_all_health_input_data_valid()
    TestQueryTrendsHealthInput().test_hourly_available_health_input_data_valid()
    TestQueryTrendsHealthInput().test_hourly_missing_all_health_input_data_valid()
    TestQueryTrendsHealthInput().test_daily_available_health_input_data_valid()
    TestQueryTrendsHealthInput().test_daily_missing_all_health_input_data_valid()
    TestQueryTrendsBPDevice().test_minutes_available_bp_device_input()
    TestQueryTrendsBPDevice().test_hourly_available_bp_device_input()
    TestQueryTrendsBPDevice().test_daily_available_bp_device_input()
    TestQueryTrendsEMR().test_minutes_available_emr_input()
