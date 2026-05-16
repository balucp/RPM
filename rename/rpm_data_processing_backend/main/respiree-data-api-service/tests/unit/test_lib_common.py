import boto3
from boto3.dynamodb.conditions import Key, Attr
import os
import json
import sys
import requests
import pandas as pd
import datetime as dt
import pytz
from pathlib import Path
from botocore.exceptions import ParamValidationError

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions import lib_common as common
from all_functions import lib_settings as settings
from unittest.mock import patch

cache_table = boto3.resource("dynamodb").Table(settings.table_metric_minutes_cache)
user_id = "-1"
filter_items = (
    "#dT",
    "dateTime_latest_valid_chest",
    "dateTime_latest_valid_finger",
    "RR",
    "RR_DC",
    "BP_Sys",
    "last_sync",
    "HR",
    "RR_TD",
    "flag",
    "SpO2",
    "BP_Dia",
    "userId",
    "flag_notification",
    "skinTemp",
    "bodyTemp, battery, battery_finger, battery_chest",
)
key_condition_expression = Key("userId").eq(user_id)
projection_expression = ("{}," * len(filter_items))[:-1].format(*filter_items)
expression_attribute_names = {"#dT": "dateTime"}

"""In a boto3 query, if a filter expression is defined in the table.query, a string value must be included for it or leave the filter expression out of the query entirely"""


def test_case_1():
    # set empty expression
    filter_expression = ""
    try:
        common.query_dynamodb_table(
            cache_table,
            key_condition_expression,
            filter_expression,
            projection_expression,
            expression_attribute_names,
        )

    except ParamValidationError as e:
        assert "Invalid filter expression" in str(e), f"Unexpected error message: {e}"


"""valid filter expression"""


def test_case_2():
    start_date_str = "2023-04-03 07:35:59"
    stop_date_str = "2023-04-03 07:50:59"
    filter_expression = Attr("dateTimeSensor").between(
        str(start_date_str), str(stop_date_str)
    )
    try:
        common.query_dynamodb_table(
            cache_table,
            key_condition_expression,
            filter_expression,
            projection_expression,
            expression_attribute_names,
        )

    except ParamValidationError as e:
        assert "Invalid filter expression" in str(e), f"Unexpected error message: {e}"


""" test check_valid_server_server_auth response given header structure of app backend"""


def test_case_3():

    @common.check_valid_server_server_auth
    def test_function(event):
        return {
            "statusCode": requests.codes.ok,
            "body": json.dumps(
                {
                    "response": "Function executed successfully",
                }
            ),
        }

    expected_result = {
        "statusCode": requests.codes.ok,
        "body": json.dumps(
            {
                "response": "Function executed successfully",
            }
        ),
    }

    event_data = {
        "headers": {"server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"]}
    }
    response = test_function(event_data)
    assert response == expected_result


"""
tests for different scenarios of skin contact with 0 as off-skin, 1 as on-skin, -1 as invalid
"""


def test_case_4():
    filepath = os.path.join(
        ".", "tests", "unit", "test_data", "test_data_lib_common", "test_case_5.json"
    )
    with open(filepath, "r") as f:
        data = json.load(f)

    # TEST CASE FOR ALL INVALID SKIN_CONTACT
    on_skin = common.check_skin_status_sequence(data["ALL_INV"], 4)
    assert on_skin == -1

    # TEST CASE FOR ALL OFF SKIN_CONTACT
    on_skin = common.check_skin_status_sequence(data["ALL_OFF"], 4)
    assert on_skin == 0

    # TEST CASE FOR ALL OFF SKIN_CONTACT
    on_skin = common.check_skin_status_sequence(data["ALL_ON"], 4)
    assert on_skin == 1

    # TEST CASE FOR EARLIEST THREE SKIN CONTACT AS OFF AND LAST IS ON
    on_skin = common.check_skin_status_sequence(data["FIRST_THREE_OFF_LAST_ON"], 4)
    assert on_skin == 0

    # TEST CASE FOR EARLIEST THREE SKIN CONTACT AS ON AND LAST IS OFF
    on_skin = common.check_skin_status_sequence(data["FIRST_THREE_ON_LAST_OFF"], 4)
    assert on_skin == 1

    # TEST CASE FOR SKIN CONTACT DATA POINTS CONSISTING OF INVALID AND OFF
    on_skin = common.check_skin_status_sequence(data["MIXED_INVALID_AND_OFF"], 4)
    assert on_skin == 0

    # TEST CASE FOR SKIN CONTACT DATA POINTS CONSISTING OF MIXED INVALID AND ON
    on_skin = common.check_skin_status_sequence(data["MIXED_INVALID_AND_ON"], 4)
    assert on_skin == 1

    # TEST CASE FOR SKIN CONTACT DATA POINTS CONSISTING OF MIXED INVALID, ON AND OFF
    on_skin = common.check_skin_status_sequence(data["MIXED_INVALID_AND_ON_AND_OFF"], 4)
    assert on_skin == 1

def test_impute_listtime_in_hourly():
    '''test to include missing listtime in hourly trends '''
    cache_data = [
        {
            "userId": "-1",
            "dateTimeUpdated": "1900-08-01 10:10:07",
            "listtime": "1900-08-01 10:10:07",
            "RR": 100
        },
        {
            "userId": "-1",
            "dateTimeUpdated": "1900-08-01 11:10:07",
            "listtime": "1900-08-02 10:10:07",
            "RR": 100
        },
        {
            "userId": "-1",
            "dateTimeUpdated": "1900-08-01 12:10:07",
            "listtime": "1900-08-03 10:10:07",
            "RR": 100
        },
    ]
    userId = "-1"
    start_datetime = "1900-07-31 23:10:07"
    end_datetime = "1900-08-01 14:10:07"
    resolution = "hourly"
    datetime_col = "listtime"
    expected_data =  ['1900-07-31 23:10:07', '1900-08-01 00:10:07', '1900-08-01 01:10:07', '1900-08-01 02:10:07', '1900-08-01 03:10:07', '1900-08-01 04:10:07', '1900-08-01 05:10:07', '1900-08-01 06:10:07', '1900-08-01 07:10:07', '1900-08-01 08:10:07', '1900-08-01 09:10:07', '1900-08-01 10:10:07', '1900-08-01 11:10:07', '1900-08-01 12:10:07', '1900-08-01 13:10:07', '1900-08-01 14:10:07']

    df = pd.DataFrame(cache_data)
    res = common.impute_missing_times(userId, start_datetime, end_datetime, resolution, df, datetime_col, fmt='%Y-%m-%d %H:%M:%S')
    assert res[datetime_col].tolist() ==expected_data

def test_impute_listdate_in_daily():
    '''test to include missing listdate in daily trends '''
    cache_data = [
        {
            "userId": "-1",
            "dateTimeUpdated": "1900-08-01 10:10:07",
            "listdate": "1900-08-01",
            "RR": 100
        },
        {
            "userId": "-1",
            "dateTimeUpdated": "1900-08-02 11:10:07",
            "listdate": "1900-08-02",
            "RR": 100
        },
        {
            "userId": "-1",
            "dateTimeUpdated": "1900-08-03 12:10:07",
            "listdate": "1900-08-03",
            "RR": 100
        },
    ]
    userId = "-1"
    start_datetime = "1900-07-30 09:10:07"
    end_datetime = "1900-08-05 15:10:07"
    resolution = "daily"
    datetime_col = "listdate"
    expected_data = ['1900-07-30 09:10:07', '1900-07-31 09:10:07', '1900-08-01 09:10:07', '1900-08-02 09:10:07', '1900-08-03 09:10:07', '1900-08-04 09:10:07', '1900-08-05 09:10:07']
    df = pd.DataFrame(cache_data)
    res = common.impute_missing_times(userId, start_datetime, end_datetime, resolution, df, datetime_col, fmt='%Y-%m-%d %H:%M:%S')
    assert res[datetime_col].tolist() == expected_data


def test_impute_missing_times_handles_dst_offset_mismatch():
    """Ensure DST offsets are handled when stored utc_offset differs from current tz offset."""
    
    class FixedDateTime(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            base = dt.datetime(2025, 12, 15, 12, 0, 0)
            if tz is not None:
                return tz.localize(base)
            return base

    with patch.object(common, "datetime", FixedDateTime):
        with patch.object(common, "get_patient_timezone", return_value="America/Vancouver"):
            df = pd.DataFrame(
                [
                    {
                        "dateTimeUpdated": "2025-10-16 00:00:00",  # within DST period (-07:00)
                        "utc_offset": "-07:00",
                    }
                ]
            )

            res = common.impute_missing_times(
                "patient-id",
                "2025-10-16 00:00:00",
                "2025-10-16 00:00:00",
                "daily",
                df,
                "dateTimeUpdated",
            )

            assert res["dateTimeUpdated"].tolist() == ["2025-10-16 00:00:00"]

if __name__ == "__main__":
    # test_case_1()
    # test_case_2()
    # test_case_3()
    # test_case_4()
    # test_impute_listtime_in_hourly()
    # test_impute_listdate_in_daily()
    test_impute_missing_times_handles_dst_offset_mismatch()
