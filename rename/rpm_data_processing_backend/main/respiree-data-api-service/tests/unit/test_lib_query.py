import json
import boto3
from boto3.dynamodb.conditions import Key, Attr
import os
import sys
import numpy as np
from pathlib import Path
import pandas as pd
import datetime
import pytest
from decimal import Decimal
from botocore.exceptions import ParamValidationError
from io import StringIO

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions.lib_query import handle_spot_trend_query
from tests.unit.utils import (
    delete_record_from_table,
    convert_floats_to_decimals,
)
from all_functions.lib_settings import *
from all_functions.main_query import handle_trend_query
from all_functions.lib_query import (
    get_spot_data,
    get_spot_data_from_cache_v2,
    get_devices_data_multiple,
    get_devices_data,
    EarlyWarningScore,
    load_from_cache,
    get_other_spot_data,
    display_battery
)
from all_functions.lib_settings import (
    table_data,
    table_spot_cache,
    val_replace_NaN,
)
from tests.unit.utils import upload_record_to_dynamodb
from all_functions.lib_update_cache_incremental import (
    hourly_start_stop_timeframe,
    handle_update_hourly_cache,
)

from tests.unit.data.data_lib_query import *

"""Define constants"""
RESOURCE_PATH_QUERY_TREND = "/dev/query/trends"
DATETIME_FORMAT = "%Y-%m-%dT%H:%M:%S"

db_table_metric_daily_cache = boto3.resource("dynamodb").Table(table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource("dynamodb").Table(table_metric_hourly_cache)
db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_table_sensor = boto3.resource("dynamodb").Table(table_data)


def get_response_query_trends(
    user_id, start_datetime, end_datetime, resolution, utc_offset
):
    """get trend response"""
    event = {
        "params": {
            "querystring": {
                "id": user_id,
                "start_datetime": start_datetime,
                "stop_datetime": end_datetime,
                "resolution": resolution,
                "utc_offset": utc_offset,
            }
        },
        "context": {
            "resource-path": RESOURCE_PATH_QUERY_TREND,
        },
    }

    date_time = datetime.datetime.strptime(
        event["params"]["querystring"]["stop_datetime"], DATETIME_FORMAT
    )
    response = handle_trend_query(event, date_time)
    return response



class TestHandleSpotTrend:

    def test_valid_finger_data(self):
        """check minutes resolution for handle_spot_trend_query function does not return additional temperature"""

        table = boto3.resource("dynamodb").Table(table_data)
        userID = "-23"
        startDateTime = "2022-11-24 07:00:00"
        stopDateTime = "2022-11-24 09:00:00"
        desired_attr = ["HR"]
        cond_attr = ["HR"]
        response = handle_spot_trend_query(
            table,
            userID,
            startDateTime,
            stopDateTime,
            desired_attr,
            cond_attr,
            True,
            True,
            False,
        )

        # Check if the value in `cond_attr` is equal to any key in `response["metrics"]`
        cond_attr_found = any(attr == cond_attr[0] for attr in response["metrics"])

        # Assert that the value is present as a key in the dictionary
        assert cond_attr_found, f"The value '{cond_attr[0]}' is not a key in the dictionary"

        # assert that temperature isnt part of the dict keys
        temperature_found = "temperature" in response["metrics"]
        assert not temperature_found

    def test_valid_finger_and_chest_data(self):
        table = boto3.resource("dynamodb").Table(table_data)
        userID = "-25"
        startDateTime = "2022-11-24 07:00:00"
        stopDateTime = "2022-11-24 09:00:00"
        desired_attr = ["HR", "temperature"]
        cond_attr = ["HR", "temperature"]
        response = handle_spot_trend_query(
            table,
            userID,
            startDateTime,
            stopDateTime,
            desired_attr,
            cond_attr,
            True,
            True,
            False,
        )

        # Check if "temperature" and "HR" are keys in `response["metrics"]`
        found_temperature = "temperature" in response["metrics"]
        found_hr = "HR" in response["metrics"]

        # Assert that "temperature" and "HR" are present as keys in the dictionary
        assert found_temperature, "The key 'temperature' is not present in the dictionary"
        assert found_hr, "The key 'HR' is not present in the dictionary"

    def test_valid_data(self):
        """
        refer to github issue: https://github.com/Respiree/rpm_data_processing_backend/issues/212
        """

        # read raw samples
        test_data = pd.read_csv(StringIO(test_case_3))

        test_data = test_data.sort_values("dateTime")

        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]
        val_nan = val_replace_NaN

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)
        table_sensor_spot_cache = boto3.resource("dynamodb").Table(table_spot_cache)

        data_cols = ["userId","dateTime","dateTimeServerReceived","battery","RR","sensor_onskin_status","signal_quality_status","body_temperature","dashboardMode","HR","RR_DC","RR_TD","skin_temperature"]

        # Iterate over rows and remove columns with NaN values & insert to db
        for index, row in test_data.iterrows():
            cleaned_row = row[data_cols].dropna().to_dict()
            converted_data = convert_floats_to_decimals(cleaned_row)
            table_sensor_data.put_item(Item=converted_data)
            table_sensor_spot_cache.put_item(Item=converted_data)

        """
        Query (24 Permutations)
        - contact Good, BAD, -1
        - RR      20, -1
        - SQS     Good, Moderate, Poor, Motion
        """

        start_datetime = "2023-02-17 00:00:00"
        end_datetime = "2023-02-17 23:59:59"

        # get response from SPOT
        # TODO:Than. convert skin_contact to text string
        response_spot = get_spot_data(
            table_sensor_data, user_id, start_datetime, end_datetime, val_nan, None
        )
        df_spot = pd.DataFrame(response_spot["history"])
        df_spot = df_spot.sort_values("timestamp")

        # get response from SPOT cache
        response_spot_cache = get_spot_data_from_cache_v2(user_id)
        df_spot_cache = pd.DataFrame(response_spot_cache["history"])
        df_spot_cache = df_spot_cache.sort_values("timestamp")

        # Filter records for the test window only
        # userId = 0 is shared across test cases, so we rely on timestamp isolation
        df_spot_cache = df_spot_cache[
            df_spot_cache["timestamp"].between(start_datetime, end_datetime)
        ]

        # extract expected values
        expected_datetime = test_data["expected_datetime"]
        expected_mode = test_data["expected_mode"]
        expected_sensor_onskin_status = test_data["expected_sensor_onskin_status"]
        expected_signal_quality_status = test_data["expected_signal_quality_status"]
        expected_RR = test_data["expected_RR"]
        expected_RR_TD = test_data["expected_RR_TD"]
        expected_HR = test_data["expected_HR"]
        expected_SpO2 = test_data["expected_SpO2"]
        expected_skin_temperature = test_data["expected_skin_temperature"]
        expected_body_temperature = test_data["expected_body_temperature"]

        # compare SPOT with expected result
        # TODO:Than. compare response_spot with expected outcome

        # compare SPOT cache with expected result
        # TODO:Than. confirm if skin_contact is not available, display all metrics as NaN
        assert (
            df_spot_cache["timestamp"].values == expected_datetime.values
        ).all(), "timestamp mismatched"
        assert (
            df_spot_cache["mode"].values == expected_mode.values
        ).all(), "mode mismatched"
        assert (
            (df_spot_cache["skin_contact"].values).astype(str)
            == expected_sensor_onskin_status.values
        ).all(), "sensor_onskin_status mismatched"
        assert (
            (df_spot_cache["signal_quality_status"].values).astype(str)
            == expected_signal_quality_status.values
        ).all(), "signal_quality_status mismatched"
        assert (df_spot_cache["RR"].values == expected_RR.values).all(), "RR mismatched"
        assert (
            df_spot_cache["RR_TD"].values == expected_RR_TD.values
        ).all(), "RR_TD mismatched"
        assert (df_spot_cache["HR"].values == expected_HR.values).all(), "HR mismatched"
        assert (
            df_spot_cache["SpO2"].values == expected_SpO2.values
        ).all(), "SpO2 mismatched"
        assert (
            df_spot_cache["skin_temperature"].values == expected_skin_temperature.values
        ).all(), "skin_temperature mismatched"
        assert (
            df_spot_cache["body_temperature"].values == expected_body_temperature.values
        ).all(), "body_temperature mismatched"

        # delete records from DB

        for index, row in test_data.iterrows():

            key = {
                "userId": row["userId"],
                "dateTimeServerReceived": row["dateTimeServerReceived"]
            }

            table_sensor_spot_cache.delete_item(Key=key)
            key = {
                "userId": row["userId"],
                "dateTime": row["dateTime"]
            }

            table_sensor_data.delete_item(Key=key)

    def test_output_when_attr_is_disabled(self):

        """
        test whether output does not contains sqa and skin status if setting is disabled for them and vice versa
        """
        user_id = "-1"

        desired_attr = ["HR", "RR"]
        cond_attr = ["HR", "RR"]
        bool_remove_bad_data = True
        bool_keep_bad_data_as_NaN = True
        replace_NaN_with_value = (False,)

        # initially disable these
        add_sqa_to_trend = False
        add_skin_status_to_trend = False

        start_datetime = "2023-06-09 03:50:26"
        end_datetime = "2023-06-09 05:50:26"

        input_data = test_case_4
        converted_data = convert_floats_to_decimals(input_data)
        if isinstance(converted_data, dict):
            table = boto3.resource("dynamodb").Table(table_data)
            table.put_item(Item=converted_data)

            response = handle_spot_trend_query(
                table,
                user_id,
                start_datetime,
                end_datetime,
                desired_attr,
                cond_attr,
                bool_remove_bad_data,
                bool_keep_bad_data_as_NaN,
                replace_NaN_with_value,
                add_sqa_to_trend,
                add_skin_status_to_trend,
            )

            # should not contain sensor_onskin_status and signal_quality_status
            assert all(
                key in response["metrics"] for key in ["HR", "RR", "listtime"]
            ) and all(
                key not in response["metrics"]
                for key in ["signal_quality_status", "sensor_onskin_status"]
            ), "Keys are missing or present incorrectly in 'metrics' dictionary."

            # reenable this
            add_sqa_to_trend = True
            add_skin_status_to_trend = True

            response = handle_spot_trend_query(
                table,
                user_id,
                start_datetime,
                end_datetime,
                desired_attr,
                cond_attr,
                bool_remove_bad_data,
                bool_keep_bad_data_as_NaN,
                replace_NaN_with_value,
                add_sqa_to_trend,
                add_skin_status_to_trend,
            )

            # should contain sensor_onskin_status and signal_quality_status
            assert all(
                key in response["metrics"]
                for key in [
                    "signal_quality_status",
                    "sensor_onskin_status",
                    "HR",
                    "RR",
                    "listtime",
                ]
            ), "Keys are missing in 'metrics' dictionary."

            table.delete_item(
                Key={"userId": user_id, "dateTime": input_data["dateTime"]}
            )

    def test_skin_contact_is_not_nan_when_no_skin_contact(self):
        """
        test whether output does not contain nan values and instead is replaced with 0 for skin contact
        """
        user_id = "-1"
        desired_attr = ["HR", "RR"]
        cond_attr = ["HR", "RR"]
        bool_remove_bad_data = True
        bool_keep_bad_data_as_NaN = True
        replace_NaN_with_value = (False,)

        # initially disable these
        add_sqa_to_trend = True
        add_skin_status_to_trend = True

        start_datetime = "2023-07-25 06:00:00"
        end_datetime = "2023-07-25 06:30:00"
        # with open(filepath_input, "r") as f1:
        # input_data = json.load(f1)
        input_data = test_case_5
        converted_data = convert_floats_to_decimals(input_data)
        if isinstance(converted_data, dict):
            table = boto3.resource("dynamodb").Table(table_data)
            table.put_item(Item=converted_data)


            response = handle_spot_trend_query(
                table,
                user_id,
                start_datetime,
                end_datetime,
                desired_attr,
                cond_attr,
                bool_remove_bad_data,
                bool_keep_bad_data_as_NaN,
                replace_NaN_with_value,
                add_sqa_to_trend,
                add_skin_status_to_trend,
            )

            assert response["metrics"]["sensor_onskin_status"] == [
                0
            ], "NaN skin contact is not set to zero"

            table.delete_item(
                Key={"userId": user_id, "dateTime": input_data["dateTime"]}
            )

class TestGetStartDateTimeInLoadFromCache:

    """test that start dates are correct based on resolution provided in load_from_cache function"""

    def test_list_resolution_minutes(self):

        stop_date = datetime.datetime(2023, 4, 3, 7, 50, 59)
        expected_start_date_minutes = datetime.datetime(2023, 4, 2, 23, 50, 59)

        list_resolution = "minutes"

        if list_resolution == "minutes":
            list_timedelta_resolution = "MINUTES"
            start_date = stop_date - datetime.timedelta(
                minutes=list_timedelta[list_timedelta_resolution]
            )

        assert expected_start_date_minutes == start_date

    def test_list_resolution_days(self):

        stop_date = datetime.datetime(2023, 4, 3, 7, 50, 59)
        expected_start_date_days = datetime.datetime(2023, 3, 28, 7, 50, 59)
        list_resolution = "daily"

        if list_resolution == "daily":
            list_timedelta_resolution = "DAYS"
            start_date = stop_date - datetime.timedelta(
                days=list_timedelta[list_timedelta_resolution] - 1
            )

        assert expected_start_date_days == start_date

    def test_list_resolution_hours(self):

        stop_date = datetime.datetime(2023, 4, 3, 7, 50, 59)
        expected_start_date_days = datetime.datetime(2023, 4, 2, 7, 50, 59)
        list_resolution = "hourly"

        if list_resolution == "hourly":
            list_timedelta_resolution = "HOURS"
            start_date = stop_date - datetime.timedelta(
                hours=list_timedelta[list_timedelta_resolution]
            )

        assert expected_start_date_days == start_date


class TestHandleQueryMinutes:

    def test_valid_chest_with_hr_data(self):

        """
        Fix issue: https://github.com/Respiree/rpm_data_processing_backend/issues/255
        """

        # read raw samples
        test_data = pd.read_csv(StringIO(test_case_9_input))
        test_data = test_data.sort_values("dateTime")

        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        # Iterate over rows and remove columns with NaN values & insert to db
        for index, row in test_data.iterrows():
            cleaned_row = row.dropna().to_dict()
            converted_data = convert_floats_to_decimals(cleaned_row)
            table_sensor_data.put_item(Item=converted_data)

        expected_data = pd.read_csv(StringIO(test_case_9_output))

        expected_data = expected_data.sort_values("dateTime")

        expected_data["HR"] = expected_data["HR"].fillna(
            val_replace_NaN
        )  # convert HR from NaN to -1

        if not BOOL_DISPLAY_HR_FROM_CHEST_IN_TREND_MINUTES:
            expected_data["HR"] = val_replace_NaN  # convert HR to -1

        event = {
            "params": {
                "querystring": {
                    "id": "-2",
                    "start_datetime": "2023-08-07T20:36:02",
                    "stop_datetime": "2023-08-07T20:55:59",
                    "resolution": "minutes",
                    "utc_offset": "+08:00",
                }
            },
            "context": {
                "resource-path": "/dev/query/trends",
            },
        }

        date_time = datetime.datetime.strptime(
            event["params"]["querystring"]["stop_datetime"], "%Y-%m-%dT%H:%M:%S"
        )

        response = handle_trend_query(event, date_time)

        # verify output
        assert (
            response[user_id]["metrics"]["RR"] == expected_data["RR"]
        ).all(), "mismatched RR"
        assert (
            response[user_id]["metrics"]["HR"] == expected_data["HR"]
        ).all(), "mismatched HR"
        assert (
            response[user_id]["metrics"]["listtime"] == expected_data["dateTime"]
        ).all(), "mismatched date and time"


        for index, row in test_data.iterrows():
            key = {
                "userId": row["userId"],
                "dateTime": row["dateTime"]
            }
            table_sensor_data.delete_item(Key=key)

    def test_valid_chest_without_hr_data(self):
        """
        Fix issue: https://github.com/Respiree/rpm_data_processing_backend/issues/255
        """

        # read raw samples
        test_data = pd.read_csv(StringIO(test_case_10_input))

        test_data = test_data.sort_values("dateTime")

        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        # Iterate over rows and remove columns with NaN values & insert to db
        for index, row in test_data.iterrows():
            cleaned_row = row.dropna().to_dict()
            converted_data = convert_floats_to_decimals(cleaned_row)
            table_sensor_data.put_item(Item=converted_data)

        # read expected output
        expected_data = pd.read_csv(StringIO(test_case_10_output))

        expected_data = expected_data.sort_values("dateTime")

        expected_data["HR"] = expected_data["HR"].fillna(
            val_replace_NaN
        )  # convert HR from NaN to -1

        if not BOOL_DISPLAY_HR_FROM_CHEST_IN_TREND_MINUTES:
            expected_data["HR"] = val_replace_NaN  # convert HR to -1

        event = {
            "params": {
                "querystring": {
                    "id": "-2",
                    "start_datetime": "2023-08-07T20:36:02",
                    "stop_datetime": "2023-08-07T20:55:59",
                    "resolution": "minutes",
                    "utc_offset": "+08:00",
                }
            },
            "context": {
                "resource-path": "/dev/query/trends",
            },
        }

        date_time = datetime.datetime.strptime(
            event["params"]["querystring"]["stop_datetime"], "%Y-%m-%dT%H:%M:%S"
        )

        response = handle_trend_query(event, date_time)

        # verify output
        assert (
            response[user_id]["metrics"]["RR"] == expected_data["RR"]
        ).all(), "mismatched RR"
        assert (
            response[user_id]["metrics"]["HR"] == expected_data["HR"]
        ).all(), "mismatched HR"
        assert (
            response[user_id]["metrics"]["listtime"] == expected_data["dateTime"]
        ).all(), "mismatched date and time"

        for index, row in test_data.iterrows():
            key = {
                "userId": row["userId"],
                "dateTime": row["dateTime"]
            }
            table_sensor_data.delete_item(Key=key)

    def test_valid_chest_without_hr_and_finger_data (self):
        """
        Fix issue: https://github.com/Respiree/rpm_data_processing_backend/issues/255
        """

        # read raw samples
        test_data = pd.read_csv(StringIO(test_case_11_input))
        test_data = test_data.sort_values("dateTime")

        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]
        # name_table_data = table_data
        # val_nan = val_replace_NaN

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        # Iterate over rows and remove columns with NaN values & insert to db
        for index, row in test_data.iterrows():
            cleaned_row = row.dropna().to_dict()
            converted_data = convert_floats_to_decimals(cleaned_row)
            table_sensor_data.put_item(Item=converted_data)

        # read expected output
        expected_data = pd.read_csv(StringIO(test_case_11_output))

        expected_data = expected_data.sort_values("dateTime")

        expected_data["HR"] = expected_data["HR"].fillna(
            val_replace_NaN
        )  # convert HR from NaN to -1

        if not BOOL_DISPLAY_HR_FROM_CHEST_IN_TREND_MINUTES:
            expected_data.loc[expected_data["dashboardMode"] == "RR", "HR"] = (
                val_replace_NaN  # convert HR to -1
            )

        event = {
            "params": {
                "querystring": {
                    "id": "-2",
                    "start_datetime": "2023-07-26T14:14:50",
                    "stop_datetime": "2023-07-26T14:24:07",
                    "resolution": "minutes",
                    "utc_offset": "+08:00",
                }
            },
            "context": {
                "resource-path": "/dev/query/trends",
            },
        }

        date_time = datetime.datetime.strptime(
            event["params"]["querystring"]["stop_datetime"], "%Y-%m-%dT%H:%M:%S"
        )

        response = handle_trend_query(event, date_time)

        # verify output
        assert (
            response[user_id]["metrics"]["RR"] == expected_data["RR"]
        ).all(), "mismatched RR"
        assert (
            response[user_id]["metrics"]["HR"] == expected_data["HR"]
        ).all(), "mismatched HR"
        assert (
            response[user_id]["metrics"]["SpO2"] == expected_data["SpO2"]
        ).all(), "mismatched HR"
        assert (
            response[user_id]["metrics"]["listtime"] == expected_data["dateTime"]
        ).all(), "mismatched date and time"

        for index, row in test_data.iterrows():
            key = {
                "userId": row["userId"],
                "dateTime": row["dateTime"]
            }
            table_sensor_data.delete_item(Key=key)


class TestHandleQueryHourly :

    def test_valid_chest_data(self):
        """
        Test hourly trends for this Pull Request: https://github.com/Respiree/rpm_data_processing_backend/pull/236

        Expected
        - remove BAD skin contact
        - remove POOR signal quality
        """

        # read raw samples
        test_data = pd.read_csv(StringIO(test_case_12_input))
        test_data = test_data.sort_values("dateTime")

        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        # Iterate over rows and remove columns with NaN values & insert to db
        for index, row in test_data.iterrows():
            cleaned_row = row.dropna().to_dict()
            converted_data = convert_floats_to_decimals(cleaned_row)
            table_sensor_data.put_item(Item=converted_data)

            #trigger hourly cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=row['userId'], time_utc_str=row["dateTime"])

            handle_update_hourly_cache(
                user_id=row['userId'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


        # read expected output
        expected_data = pd.read_csv(StringIO(test_case_12_output))
        expected_data = expected_data.sort_values("dateTime")

        event = {
            "params": {
                "querystring": {
                    "id": "-2",
                    "start_datetime": "2023-02-17T09:00:00",
                    "stop_datetime": "2023-02-17T16:59:59",
                    "resolution": "hourly",
                    "utc_offset": "08:00",
                }
            },
            "context": {
                "resource-path": "/dev/query/trends",
            },
        }

        date_time = datetime.datetime.strptime(
            event["params"]["querystring"]["stop_datetime"], "%Y-%m-%dT%H:%M:%S"
        )

        response = handle_trend_query(event, date_time)

        # verify output
        assert (
            response[user_id]["metrics"]["RR"] == expected_data["RR"]
        ).all(), "mismatched RR"
        assert (
            response[user_id]["metrics"]["listtime"] == expected_data["dateTime"]
        ).all(), "mismatched date and time"

        # delete records from DB
        for index, row in test_data.iterrows():
            key = {
                "userId": row["userId"],
                "dateTime": row["dateTime"]
            }
            table_sensor_data.delete_item(Key=key)

            # delete test record from metric_hourly_cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=row['userId'], time_utc_str=row["dateTime"])
            db_table_metric_hourly_cache.delete_item(
            Key={
                'userId': row["userId"], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )

    def test_valid_chest_finger_ews_data(self):
        """test EWS (NEWS) - hourly trend
        * when rr, hr, spo2, temp are available
        * when hr, spo2, temp are available
        * when rr, spo2, temp are available
        * when rr, hr, temp are available
        * when rr, hr, spo2 are available
        * when no data available
        """

        # read sample csv data
        test_data = pd.read_csv(StringIO(test_case_13_input))
        test_data = test_data.sort_values("dateTime")

        # read expected output csv
        expected_data = pd.read_csv(StringIO(test_case_13_output))
        expected_data = expected_data.sort_values("dateTime")

        # convert userId to str
        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]

        # create DynamoDB instance
        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        # Inject dummy data to DB
        for i in range(len(test_data)):
            upload_record_to_dynamodb(test_data, i + 1, table_sensor_data)

            start_date, stop_date = hourly_start_stop_timeframe(
                user_id=user_id, time_utc_str=test_data.iloc[i]["dateTime"]
            )

            handle_update_hourly_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        response = get_response_query_trends(
            user_id="-2",
            start_datetime="2000-01-01T00:00:00",
            end_datetime="2000-01-01T06:59:59",
            resolution="hourly",
            utc_offset="08:00",
        )

        # verify output
        assert (
            response[user_id]["metrics"]["listtime"] == expected_data["dateTime"]
        ).all(), "date and time mismatch."

        assert (
            response[user_id]["metrics"]["HR"] == expected_data["HR"]
        ).all(), "HR mismatches"

        assert (
            response[user_id]["metrics"]["RR"] == expected_data["RR"]
        ).all(), "RR mismatches"

        assert (
            response[user_id]["metrics"]["SpO2"] == expected_data["SpO2"]
        ).all(), "SpO2 mismatches"

        assert (
            response[user_id]["metrics"]["EWS"] == expected_data["EWS"]
        ).all(), "EWS mismatches"

        # delete records from DB
        for i in range(len(test_data)):
            temp_record = test_data.loc[test_data["sample_number"] == i + 1]

            delete_record_from_table(
                table=table_sensor_data,
                user_id=temp_record["userId"].values[0],
                date_time=temp_record["dateTime"].values[0],
            )

            # delete test record from metric_hourly_cache
            start_date, stop_date = hourly_start_stop_timeframe(
                user_id=temp_record["userId"].values[0],
                time_utc_str=temp_record["dateTime"].values[0],
            )
            db_table_metric_hourly_cache.delete_item(
                Key={
                    "userId": temp_record["userId"].values[0],
                    "dateTimeUpdated": start_date.strftime("%Y-%m-%d %H:%M:%S"),
                }
            )


class TestHandleQueryDaily:

    def test_valid_chest_finger_ews_data(self):
        """test EWS (NEWS) - daily trend
        * when rr, hr, spo2, temp are available
        * when hr, spo2, temp are available
        * when rr, spo2, temp are available
        * when rr, hr, temp are available
        * when rr, hr, spo2 are available
        * when no data available
        """

        # read sample csv data
        test_data = pd.read_csv(StringIO(test_case_14_input))
        test_data = test_data.sort_values("dateTimeUpdated")

        # read expected output csv
        expected_data = pd.read_csv(StringIO(test_case_14_output))

        expected_data = expected_data.sort_values("dateTimeUpdated")

        # convert userId to str
        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]


        # Inject dummy data to DB
        for data in  test_data.to_dict(orient="records"):
            # upload_record_to_dynamodb(test_data, i + 1, table_sensor_data)

            cleaned_data = {k: v for k, v in data.items() if pd.notna(v)}
            converted_data = convert_floats_to_decimals(cleaned_data)
            db_table_metric_daily_cache.put_item(Item=converted_data)


        response = get_response_query_trends(
            user_id="-2",
            start_datetime="2000-01-01T00:00:00",
            end_datetime="2000-01-07T00:00:00",
            resolution="daily",
            utc_offset="+00:00",
        )

        # verify output
        assert (
            response[user_id]["metrics"]["listdate"] == expected_data["dateTimeUpdated"]
        ).all(), "date and time mismatch."

        assert (
            response[user_id]["metrics"]["HR"] == expected_data["HR"]
        ).all(), "HR mismatches"

        assert (
            response[user_id]["metrics"]["RR"] == expected_data["RR"]
        ).all(), "RR mismatches"

        assert (
            response[user_id]["metrics"]["SpO2"] == expected_data["SpO2"]
        ).all(), "SpO2 mismatches"

        assert (
            response[user_id]["metrics"]["EWS"] == expected_data["EWS"]
        ).all(), "EWS mismatches"

        # delete records from DB
        for data in  test_data.to_dict(orient="records"):

            db_table_metric_daily_cache.delete_item(
                Key={
                    "userId": data["userId"],
                    "dateTimeUpdated": data['dateTimeUpdated'],
                }
            )


class TestGetDeviceData :

    def test_compare_muliple_and_single_device_request(self):
        """check response of multiple devices get api is equal to individual devices get api"""
        list_id = "0,1,2"

        list_id = list_id.split(",")
        dict_res_multiple_ids = get_devices_data_multiple(list_id)

        dict_res_single_id = {}
        for x_id in list_id:
            response_single_id = {x_id: {}}
            get_devices_data(response_single_id, x_id)
            dict_res_single_id.update(response_single_id)

        assert dict_res_multiple_ids == dict_res_single_id


class TestEarlyWarningScore:
    """test NEWS early warning score"""

    # Test Scope
    # * test - only required vitals
    # * test - only required vitals, except rr
    # * test - only required vitals, except hr
    # * test - only required vitals, except spo2
    # * test - only required vitals, except temp
    # * test - only required vitals and bp_sys
    # * test - only required vitals and supplemental_oxygen
    # * test - only required vitals and avpu
    #
    # Out-of-scope
    # * wrong input type

    @pytest.fixture
    def error_message_incorrect_score(self):
        """incorrect score error message"""
        return "incorrect score"

    @pytest.fixture
    def error_message_missing_input(self):
        """error message when required input is missing"""
        return "Not all required elements are available"

    @pytest.fixture
    def error_message_no_vitals(self):
        """error message when not vitals are present"""
        return "At least one required element must be present"

    def __get_ews_score(self, x: dict, ews_type: str) -> int:
        """get ews score

        Args:
            x (dict): dict of vitals input

        Returns:
            int: EWS score
        """
        ews = EarlyWarningScore(x)
        score = ews.get_score(ews_type)
        return score

    def test_news_valid_required_input(self, error_message_incorrect_score):
        """test - only required vitals"""
        score = self.__get_ews_score(
            {"rr": 5, "spo2": 90, "temp": 33.7, "hr": 30}, "NEWS"
        )
        assert score == 12, error_message_incorrect_score

    def test_news_valid_required_input_w_bpsys(self, error_message_incorrect_score):
        """test - only required vitals and bp_sys"""
        score = self.__get_ews_score(
            {"rr": 5, "spo2": 90, "temp": 33.7, "hr": 30, "bp_sys": 95}, "NEWS"
        )
        assert score == 14, error_message_incorrect_score

    def test_news_valid_required_input_w_supplemental_oxygen(
        self, error_message_incorrect_score
    ):
        """test - only required vitals and supplemental_oxygen"""
        score = self.__get_ews_score(
            {"rr": 5, "spo2": 90, "temp": 33.7, "hr": 30, "supplemental_oxygen": "Yes"},
            "NEWS",
        )
        assert score == 14, error_message_incorrect_score

    def test_news_valid_required_input_w_avpu(self, error_message_incorrect_score):
        """test - only required vitals and avpu"""
        score = self.__get_ews_score(
            {"rr": 5, "spo2": 90, "temp": 33.7, "hr": 30, "avpu": "P"}, "NEWS"
        )
        assert score == 15, error_message_incorrect_score

    def test_news_valid_required_input_w_bpsys_supplemental_oxygen_avpu(
        self, error_message_incorrect_score
    ):
        """test - only required vitals and bp_sys, supplemental_oxygen, avpu"""
        score = self.__get_ews_score(
            {
                "rr": 5,
                "spo2": 90,
                "temp": 33.7,
                "hr": 30,
                "bp_sys": 95,
                "supplemental_oxygen": "Yes",
                "avpu": "P",
            },
            "NEWS",
        )
        assert score == 19, error_message_incorrect_score

    def test_news_valid_required_input_wo_rr(self, error_message_missing_input):
        """test - only required vitals, except rr"""
        score = self.__get_ews_score({"spo2": 100, "temp": 36.1, "hr": 51}, "NEWS")
        assert score == 0

    def test_news_valid_required_input_wo_hr(self, error_message_missing_input):
        """test - only required vitals, except hr"""
        score = self.__get_ews_score({"rr": 5, "spo2": 100, "temp": 36.1}, "NEWS")
        assert score == 3

    def test_news_valid_required_input_wo_spo2(self, error_message_missing_input):
        """test - only required vitals, except spo2"""
        score = self.__get_ews_score({"rr": 5, "temp": 36.1, "hr": 51}, "NEWS")
        assert score == 3

    def test_news_valid_required_input_wo_temp(self, error_message_missing_input):
        """test - only required vitals, except temp"""
        score = self.__get_ews_score({"rr": 5, "spo2": 100, "hr": 51}, "NEWS")
        assert score == 3

    def test_news_valid_w_rr(self, error_message_missing_input):
        """test - only required vitals, except temp"""
        score = self.__get_ews_score({"rr": 5}, "NEWS")
        assert score == 3

    def test_news_valid_w_hr(self, error_message_missing_input):
        """test - only required vitals, except temp"""
        score = self.__get_ews_score({"hr": 95}, "NEWS")
        assert score == 1

    def test_news_no_vitals(self, error_message_no_vitals):
        """test - no vitals"""
        with pytest.raises(ValueError, match=error_message_no_vitals):
            score = self.__get_ews_score({}, "NEWS")

class TestFunctionLoadFromCache:
    """test function load_from_cache"""

    @pytest.fixture
    def error_message_incorrect_response(self):
        """incorrect response error message"""
        return "incorrect response"

    @pytest.fixture(autouse=True)
    def __setup(self):
        """
        fixed issue: PytestCollectionWarning: cannot collect test class because it has a __init__ constructor
        reference: https://stackoverflow.com/questions/21430900/py-test-skips-test-class-if-constructor-is-defined
        """
        # create aws resources
        self.table_metric_daily_cache = boto3.resource("dynamodb").Table(table_metric_daily_cache)
        self.table_metric_hourly_cache = boto3.resource("dynamodb").Table(table_metric_hourly_cache)
        self.table_metric_minutes_cache = boto3.resource("dynamodb").Table(
            table_metric_minutes_cache
        )

    def __upload_dummy_data(self, table, items):
        table.put_item(Item=items)

    def __query_data(self, table, user_id):
        query_response = table.query(
            KeyConditionExpression=Key("userId").eq(str(user_id)),
            ScanIndexForward=True,
        )
        return query_response["Items"]

    def test_patient_list_cache_daily(self, error_message_incorrect_response):

        items = {
            "userId": "-1",
            "dateTimeUpdated": "2024-03-13 00:00:00",
            "body_temperature": 35,
            "HR": 60,
            "RR": 18,
            "RR_DC": 48,
            "RR_TD": 46,
            "skin_temperature": 33,
            "SpO2": 98,
            "BP_Dia": 90,
            "BP_Sys": 126,
            "has_manual_reading": 1,
            "NEWS": 4,
            "recordDateHourGateway": 1,
            "recordDateHourServer": 1,
            "recordDateHourServerHR": 1,
            "recordDateHourServerRR": 1,
            "recordReceivedByGateway_to_duration_hrs": 1,
            "recordReceivedByGateway_to_duration_hrs_chest": 1,
            "recordReceivedByGateway_to_duration_hrs_finger": 1,
            "weight": 85,
            "activity": 45,
        }

        self.__upload_dummy_data(self.table_metric_daily_cache, items)

        user_id = "-1"

        response = {user_id: None}
        load_from_cache(
            response,
            user_id,
            "daily",
            datetime.datetime.strptime("2024-03-13T16:00:00", "%Y-%m-%dT%H:%M:%S"),
        )
        response = response[user_id]

        assert response["RR"] == -1, error_message_incorrect_response
        assert response["HR"] == -1, error_message_incorrect_response
        assert response["SpO2"] == -1, error_message_incorrect_response
        assert response["skin_temperature"] == 33.0, error_message_incorrect_response
        assert response["body_temperature"] == 35.0, error_message_incorrect_response
        assert response["BP_Dia"] == 90, error_message_incorrect_response
        assert response["BP_Sys"] == 126, error_message_incorrect_response
        assert response["activity"] == 45, error_message_incorrect_response

        items = self.__query_data(self.table_metric_daily_cache, user_id)

        # delete record
        for i in range(len(items)):
            self.table_metric_daily_cache.delete_item(
                Key={
                    "userId": items[i]["userId"],
                    "dateTimeUpdated": items[i]["dateTimeUpdated"],
                }
            )
    

    def test_patient_list_cache_hourly(self, error_message_incorrect_response):

        items = {
          "userId": "-1",
          "dateTimeUpdated": "2025-02-04 16:00:00",
          "body_temperature": 35.3,
          "body_temperature_SD": 1,
          "BP_Dia": 90,
          "BP_Sys": 126,
          "has_manual_reading": 1,
          "HR": 69,
          "HR_SD": 1,
          "listtime": "2025-02-04 16:00:00",
          "NEWS": 4,
          "recordDateHourGateway": 1,
          "recordReceivedByGateway_to_duration_hrs": 1,
          "recordReceivedByGateway_to_duration_hrs_chest": 1,
          "recordReceivedByGateway_to_duration_hrs_finger": 1,
          "RR": 27,
          "RR_DC": 50,
          "RR_SD": 2,
          "RR_TD": 28,
          "skin_temperature": 34.1,
          "SpO2": 98,
          "SpO2_SD": 1,
          "weight": 85,
          "activity": 45,
        }


        self.__upload_dummy_data(self.table_metric_hourly_cache, convert_floats_to_decimals(items))

        user_id = "-1"

        response = {user_id: None}
        load_from_cache(
            response,
            user_id,
            "hourly",
            datetime.datetime.strptime("2025-02-04T16:00:00", "%Y-%m-%dT%H:%M:%S"),
        )
        response = response[user_id]


        assert response["RR"] == -1, error_message_incorrect_response
        assert response["HR"] == -1, error_message_incorrect_response
        assert response["SpO2"] == -1, error_message_incorrect_response
        assert response["skin_temperature"] == 34.1, error_message_incorrect_response
        assert response["body_temperature"] == 35.3, error_message_incorrect_response
        assert response["BP_Dia"] == 90, error_message_incorrect_response
        assert response["BP_Sys"] == 126.0, error_message_incorrect_response
        assert response["activity"] == 45, error_message_incorrect_response

        items = self.__query_data(self.table_metric_hourly_cache, user_id)

        # delete record
        for i in range(len(items)):
            self.table_metric_hourly_cache.delete_item(
                Key={
                    "userId": items[i]["userId"],
                    "dateTimeUpdated": items[i]["dateTimeUpdated"],
                }
            )
    

    def test_patient_list_cache_minutes(self, error_message_incorrect_response):

        items =  {
            "userId": "-1",
            "battery": 100,
            "battery_chest": 100,
            "battery_finger": 100,
            "bodyTemp": 36.5,
            "dashboardMode": "RR",
            "dateTime": "2025-03-08 16:00:00",
            "dateTimeServerReceived": "2025-03-08 15:59:00",
            "dateTime_chest": "2025-03-08 15:56:00",
            "dateTime_finger": "2025-03-08 15:54:00",
            "dateTime_latest_valid_chest": "2025-03-08 15:55:00",
            "dateTime_latest_valid_finger": "2025-03-08 15:53:00",
            "datetime_manual_data_blood_sugar": "2025-03-08 15:52:00",
            "datetime_manual_data_body_temp": "2025-03-08 15:52:00",
            "datetime_manual_data_bp_dia": "2025-03-08 15:52:00",
            "datetime_manual_data_bp_sys": "2025-03-08 15:52:00",
            "datetime_manual_data_hr": "2025-03-08 15:52:00",
            "datetime_manual_data_rr": "2025-03-08 15:52:00",
            "datetime_manual_data_spo2": "2025-03-08 15:52:00",
            "datetime_manual_data_weight": "2025-03-08 15:52:00",
            "HR": 68,
            "last_sync": "2025-03-08 15:59:00",
            "last_sync_chest": "2025-03-08 15:59:00",
            "last_sync_finger": "2025-03-08 15:58:00",
            "manual_data_blood_sugar": 5.5,
            "manual_data_body_temp": 34.6,
            "manual_data_bp_dia": 90,
            "manual_data_bp_sys": 126,
            "manual_data_hr": 70,
            "manual_data_rr": 28,
            "manual_data_spo2": 99,
            "manual_data_weight": 85,
            "RR": 26,
            "skinTemp": 34.1,
            "skin_contact": 1,
            "skin_contact_chest": 1,
            "skin_contact_finger": 1,
            "SpO2": 97,
            "activity": 45
        }
            

        self.__upload_dummy_data(
            self.table_metric_minutes_cache, convert_floats_to_decimals(items)
        )

        user_id = "-1"

        response = {user_id: None}
        load_from_cache(
            response,
            user_id,
            "minutes",
            datetime.datetime.strptime("2024-03-13T06:42:30", "%Y-%m-%dT%H:%M:%S"),
        )
        response = response[user_id]

        assert response["RR"] == 26, error_message_incorrect_response
        assert response["HR"] == 68, error_message_incorrect_response
        assert response["SpO2"] == 97, error_message_incorrect_response
        assert response["skinTemp"] == 34.1, error_message_incorrect_response
        assert response["bodyTemp"] == 36.5, error_message_incorrect_response
        assert response["activity"] == 45, error_message_incorrect_response
        assert (
            response["dateTime_latest_valid_chest"] == "2025-03-08 15:55:00"
        ), error_message_incorrect_response
        assert (
            response["dateTime_latest_valid_finger"] == "2025-03-08 15:53:00"
        ), error_message_incorrect_response
        
        items = self.__query_data(self.table_metric_minutes_cache, user_id)

        # delete record from minute cache
        for i in range(len(items)):
            self.table_metric_minutes_cache.delete_item(
                Key={"userId": items[i]["userId"]}
            )

        items = self.__query_data(self.table_metric_daily_cache, user_id)

        # delete record from daily cache
        for i in range(len(items)):
            self.table_metric_daily_cache.delete_item(
                Key={"userId": items[i]["userId"],"dateTimeUpdated": items[i]["dateTimeUpdated"]}
            )


        items = self.__query_data(self.table_metric_hourly_cache, user_id)

        # delete record from hourly cache
        for i in range(len(items)):
            self.table_metric_hourly_cache.delete_item(
                Key={"userId": items[i]["userId"],"dateTimeUpdated": items[i]["dateTimeUpdated"]}
            )


class TestOtherSpotData:
    '''test functionality of get_other_spot_data'''

    @pytest.fixture(autouse=True)
    def setup(self):

        user_id = "-1010"

        sensor_data = [
            {'userId':user_id,'accepted_frame_spo2_ratio': Decimal('0'), 'accepted_frame_spo2': Decimal('0'), 'dateTime': '2025-04-09 09:50:54', 'display_label': Decimal('0'), 'SpO2': 'nan', 'dateTimeSensor': '2025-04-09 09:50:54', 'val_sd_signal_w_sqa': Decimal('0'), 'sensor_onskin_status': Decimal('0'), 'debug_data_length_too_short': {'threshold': {'RR': Decimal('1000'), 'HR': Decimal('654'), 'finger_on_skin_algo': Decimal('754'), 'SpO2': Decimal('505')}, 'is_shorter_than_threshold': Decimal('0')}, 'HR': 'nan', 'dashboardMode': 'HR', 'battery': Decimal('54')},
            {'userId':user_id,'skin_temperature': Decimal('25.2'), 'RR': 'nan', 'dateTime': '2025-04-09 09:22:37', 'dateTimeSensor': '2025-04-09 09:22:37', 'val_sd_signal_w_sqa': Decimal('0'), 'signal_quality_status': 'nan', 'sensor_onskin_status': Decimal('-1'), 'debug_data_length_too_short': {'threshold': {'RR': Decimal('1000'), 'HR': Decimal('654'), 'finger_on_skin_algo': Decimal('754'), 'SpO2': Decimal('505')}, 'is_shorter_than_threshold': Decimal('1'), 'data_length': Decimal('281')}, 'dashboardMode': 'RR', 'battery': Decimal('94')},
            {'userId':user_id,'accepted_frame_spo2_ratio': Decimal('0'), 'accepted_frame_spo2': Decimal('0'), 'dateTime': '2025-04-09 09:59:48', 'display_label': Decimal('0'), 'SpO2': 'nan', 'dateTimeSensor': '2025-04-09 09:59:48', 'val_sd_signal_w_sqa': Decimal('0'), 'sensor_onskin_status': Decimal('0'), 'debug_data_length_too_short': {'threshold': {'RR': Decimal('1000'), 'HR': Decimal('654'), 'finger_on_skin_algo': Decimal('754'), 'SpO2': Decimal('505')}, 'is_shorter_than_threshold': Decimal('0')}, 'HR': 'nan', 'dashboardMode': 'HR', 'battery': Decimal('52')}
        ]

        # Inject dummy data to DB
        for item in sensor_data:
            db_table_sensor.put_item(Item=item)
        # setup code


        yield

        # teardown code
        response = db_table_sensor.query(
            KeyConditionExpression=Key('userId').eq(user_id)
        )

        for item in response['Items']:
            key = {
                "userId": user_id,
                "dateTime": item['dateTime']
            }

            db_table_sensor.delete_item(Key=key)


    def test_hourly(self):

        user_id = "-1010"
        list_resolution = "hourly"
        stop_date = "2025-04-09T11:37:53"
        response = {user_id:{}}
        dateTime = datetime.datetime.strptime(stop_date, '%Y-%m-%dT%H:%M:%S')

        get_other_spot_data(response, user_id, list_resolution, dateTime)
        
        assert response[user_id]['battery'] == 52
        assert response[user_id]['battery_chest'] == 94
        assert response[user_id]['battery_finger'] == 54
        assert response[user_id]['skin_contact'] == 'Bad'
        assert response[user_id]['skin_contact_chest'] == -1
        assert response[user_id]['skin_contact_finger'] == 'Bad'


    def test_daily(self):

        user_id = "-1010"
        list_resolution = "daily"
        stop_date = "2025-04-09T11:37:53"
        response = {user_id:{}}
        dateTime = datetime.datetime.strptime(stop_date, '%Y-%m-%dT%H:%M:%S')

        get_other_spot_data(response, user_id, list_resolution, dateTime)

        assert response[user_id]['battery'] == 52
        assert response[user_id]['battery_chest'] == 94
        assert response[user_id]['battery_finger'] == 54
        assert response[user_id]['skin_contact'] == 'Bad'
        assert response[user_id]['skin_contact_chest'] == -1
        assert response[user_id]['skin_contact_finger'] == 'Bad'



class TestBatteryData:

    '''test displaying of battery in patient list and spot api'''


    def test_case_1(self):
        '''
        test displaying of battery in patient list  when all sensors are online
        '''

        user_id = '0'

        device_data = {
            user_id: {
                "gateway_status": 1,
                "last_gateway_connect": "2025-07-15 07:10:01",
                "sensor_status_chest": 1,
                "sensor_chest_last_connect_time": "2025-07-15 07:10:01",
                "sensor_status_finger": 1,
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "last_connect_time": "2025-07-15 06:21:20",
                "sensor_status": 1,
            }
        }

        patient_list_response = {
            user_id: {
                "activity": 34.0,
                "RR": 25.0,
                "dateTime": "2025-07-15 07:43:01",
                "dateTime_latest_valid_chest": "2025-07-15 07:43:01",
                "dateTime_latest_valid_finger": "2025-07-15 03:58:29",
                "last_sync": "2025-07-15 07:43:11",
                "HR": 48.0,
                "battery": 95.0,
                "SpO2": 100.0,
                "userId": "2155",
                "bodyTemp": 35.5,
                "battery_chest": 95.0,
                "skinTemp": 33.5,
                "battery_finger": 57.0,
                "gateway_status": 1,
                "last_gateway_connect": "2025-07-15 07:43:16",
                "sensor_status_finger": 0,
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "sensor_status_chest": 1,
                "sensor_chest_last_connect_time": "2025-07-15 07:43:16",
                "last_connect_time": -1,
                "sensor_status": None,
                "skin_contact": "Bad",
                "skin_contact_chest": "Good",
                "skin_contact_finger": "Bad",
            }
        }

        display_battery(patient_list_response[user_id],'list' , device_data[user_id])

        assert patient_list_response[user_id]['battery'] == 95
        assert patient_list_response[user_id]['battery_finger'] == 57
        assert patient_list_response[user_id]['battery_chest'] == 95


    def test_case_2(self):

        '''
        test displaying of battery in patient list when all sensors are offline
        '''
        user_id = '0'

        device_data = {
            user_id: {
                "gateway_status": 1,
                "last_gateway_connect": "2025-07-15 07:10:01",
                "sensor_status_chest": 0,
                "sensor_chest_last_connect_time": "2025-07-15 07:10:01",
                "sensor_status_finger": 0,
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "last_connect_time": "2025-07-15 06:21:20",
                "sensor_status": 0,
            }
        }

        patient_list_response = {
            user_id: {
                "activity": 34.0,
                "RR": 25.0,
                "dateTime": "2025-07-15 07:43:01",
                "dateTime_latest_valid_chest": "2025-07-15 07:43:01",
                "dateTime_latest_valid_finger": "2025-07-15 03:58:29",
                "last_sync": "2025-07-15 07:43:11",
                "HR": 48.0,
                "battery": 95.0,
                "SpO2": 100.0,
                "userId": "2155",
                "bodyTemp": 35.5,
                "battery_chest": 95.0,
                "skinTemp": 33.5,
                "battery_finger": 57.0,
                "gateway_status": 1,
                "last_gateway_connect": "2025-07-15 07:43:16",
                "sensor_status_finger": 0,
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "sensor_status_chest": 0,
                "sensor_chest_last_connect_time": "2025-07-15 07:43:16",
                "last_connect_time": -1,
                "sensor_status": None,
                "skin_contact": "Bad",
                "skin_contact_chest": "Good",
                "skin_contact_finger": "Bad",
            }
        }

        display_battery(patient_list_response[user_id],'list' , device_data[user_id])

        assert patient_list_response[user_id]['battery'] == -1
        assert patient_list_response[user_id]['battery_finger'] == -1
        assert patient_list_response[user_id]['battery_chest'] == -1


    def test_case_3(self):

        '''
        test displaying of battery in patient list when all generic sensors is  offline and finger and chest sensors are online
        '''
        user_id = '0'

        device_data = {
            user_id: {
                "gateway_status": 1,
                "last_gateway_connect": "2025-07-15 07:10:01",
                "sensor_status_chest": 1,
                "sensor_chest_last_connect_time": "2025-07-15 07:10:01",
                "sensor_status_finger": 1,
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "last_connect_time": "2025-07-15 06:21:20",
                "sensor_status": 0,
            }
        }

        patient_list_response = {
            user_id: {
                "activity": 34.0,
                "RR": 25.0,
                "dateTime": "2025-07-15 07:43:01",
                "dateTime_latest_valid_chest": "2025-07-15 07:43:01",
                "dateTime_latest_valid_finger": "2025-07-15 03:58:29",
                "last_sync": "2025-07-15 07:43:11",
                "HR": 48.0,
                "battery": 95.0,
                "SpO2": 100.0,
                "userId": "2155",
                "bodyTemp": 35.5,
                "battery_chest": 95.0,
                "skinTemp": 33.5,
                "battery_finger": 57.0,
                "gateway_status": 1,
                "last_gateway_connect": "2025-07-15 07:43:16",
                "sensor_status_finger": 0,
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "sensor_status_chest": 0,
                "sensor_chest_last_connect_time": "2025-07-15 07:43:16",
                "last_connect_time": -1,
                "sensor_status": None,
                "skin_contact": "Bad",
                "skin_contact_chest": "Good",
                "skin_contact_finger": "Bad",
            }
        }

        display_battery(patient_list_response[user_id],'list' , device_data[user_id])

        assert patient_list_response[user_id]['battery'] == -1
        assert patient_list_response[user_id]['battery_finger'] == 57
        assert patient_list_response[user_id]['battery_chest'] == 95


    def test_case_4(self):

        '''
        test displaying of battery in patient list when all chest sensors is  offline and finger and generic sensors are online
        '''
        user_id = '0'

        device_data = {
            user_id: {
                "gateway_status": 1,
                "last_gateway_connect": "2025-07-15 07:10:01",
                "sensor_status_chest": 0,
                "sensor_chest_last_connect_time": "2025-07-15 07:10:01",
                "sensor_status_finger": 1,
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "last_connect_time": "2025-07-15 06:21:20",
                "sensor_status": 1,
            }
        }

        patient_list_response = {
            user_id: {
                "activity": 34.0,
                "RR": 25.0,
                "dateTime": "2025-07-15 07:43:01",
                "dateTime_latest_valid_chest": "2025-07-15 07:43:01",
                "dateTime_latest_valid_finger": "2025-07-15 03:58:29",
                "last_sync": "2025-07-15 07:43:11",
                "HR": 48.0,
                "battery": 95.0,
                "SpO2": 100.0,
                "userId": "2155",
                "bodyTemp": 35.5,
                "battery_chest": 95.0,
                "skinTemp": 33.5,
                "battery_finger": 57.0,
                "gateway_status": 1,
                "last_gateway_connect": "2025-07-15 07:43:16",
                "sensor_status_finger": 0,
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "sensor_status_chest": 0,
                "sensor_chest_last_connect_time": "2025-07-15 07:43:16",
                "last_connect_time": -1,
                "sensor_status": None,
                "skin_contact": "Bad",
                "skin_contact_chest": "Good",
                "skin_contact_finger": "Bad",
            }
        }

        display_battery(patient_list_response[user_id],'list' , device_data[user_id])

        assert patient_list_response[user_id]['battery'] == 95
        assert patient_list_response[user_id]['battery_finger'] == 57
        assert patient_list_response[user_id]['battery_chest'] == -1


    def test_case_5(self):

        '''
        test displaying of battery in patient list when all finger sensors is  offline and chest and generic sensors are online
        '''
        user_id = '0'

        device_data = {
            user_id: {
                "gateway_status": 1,
                "last_gateway_connect": "2025-07-15 07:10:01",
                "sensor_status_chest": 1,
                "sensor_chest_last_connect_time": "2025-07-15 07:10:01",
                "sensor_status_finger": 0,
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "last_connect_time": "2025-07-15 06:21:20",
                "sensor_status": 1,
            }
        }

        patient_list_response = {
            user_id: {
                "activity": 34.0,
                "RR": 25.0,
                "dateTime": "2025-07-15 07:43:01",
                "dateTime_latest_valid_chest": "2025-07-15 07:43:01",
                "dateTime_latest_valid_finger": "2025-07-15 03:58:29",
                "last_sync": "2025-07-15 07:43:11",
                "HR": 48.0,
                "battery": 95.0,
                "SpO2": 100.0,
                "userId": "2155",
                "bodyTemp": 35.5,
                "battery_chest": 95.0,
                "skinTemp": 33.5,
                "battery_finger": 57.0,
                "gateway_status": 1,
                "last_gateway_connect": "2025-07-15 07:43:16",
                "sensor_status_finger": 0,
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "sensor_status_chest": 0,
                "sensor_chest_last_connect_time": "2025-07-15 07:43:16",
                "last_connect_time": -1,
                "sensor_status": None,
                "skin_contact": "Bad",
                "skin_contact_chest": "Good",
                "skin_contact_finger": "Bad",
            }
        }

        display_battery(patient_list_response[user_id],'list' , device_data[user_id])

        assert patient_list_response[user_id]['battery'] == 95
        assert patient_list_response[user_id]['battery_finger'] == -1
        assert patient_list_response[user_id]['battery_chest'] == 95


    def test_casse_6(self):
        '''
        test displaying of battery in spot when all sensors are online
        '''
        spot_response = {
            "history": {
                "HR": [
                    -1,
                ],
                "RR": [
                    25.0,
                ],
                "SpO2": [
                    -1,
                ],
                "body_temperature": [
                    35.1,
                ],
                "skin_temperature": [
                    33.5,
                    .1,
                ],
                "mode": [
                    "RR",
                ],
                "battery": [
                    95,
                ],
                "signal_quality_status": [
                    "Moderate",
                ],
                "RR_sd": [
                    0.0,
                ],
                "HR_sd": [
                    -1,
                ],
                "SpO2_sd": [
                    -1,
                ],
                "skin_contact": [
                    "Chest",
                ],
                "timestamp": [
                    "2025-07-15 07:43:01",
                ],
            },
            "latest": {
                "HR": 48.0,
                "RR": 25.0,
                "RR_TD": -1,
                "SpO2": 100.0,
                "body_temperature": 35.5,
                "skin_temperature": 33.5,
                "mode": -1,
                "battery": 95,
                "signal_quality_status": -1,
                "RR_sd": -1,
                "HR_sd": -1,
                "SpO2_sd": -1,
                "skin_contact": "Chest",
                "timestamp": -1,
                "last_connection_chest": "2025-07-15 07:43:01",
                "last_connection_finger": "2025-07-15 03:58:29",
                "skin_contact_chest": "Chest",
                "skin_contact_finger": "Bad",
                "battery_chest": 95,
                "battery_finger": 57,
                "gateway_status": "Online",
                "last_gateway_connect": "2025-07-15 08:15:55",
                "sensor_status_finger": "Online",
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "sensor_status_chest": "Online",
                "sensor_chest_last_connect_time": "2025-07-15 07:43:16",
                "last_connect_time": -1,
                "sensor_status": "Online",
            },
        }

        display_battery(spot_response, 'spot',None)

        assert spot_response['latest']['battery'] == 95
        assert spot_response['latest']['battery_finger'] == 57
        assert spot_response['latest']['battery_chest'] == 95


    def test_case_7(self):
        '''
        test displaying of battery in spot when all sensors are offline
        '''
        spot_response = {
            "history": {
                "HR": [
                    -1,
                ],
                "RR": [
                    25.0,
                ],
                "SpO2": [
                    -1,
                ],
                "body_temperature": [
                    35.1,
                ],
                "skin_temperature": [
                    33.5,
                    .1,
                ],
                "mode": [
                    "RR",
                ],
                "battery": [
                    95,
                ],
                "signal_quality_status": [
                    "Moderate",
                ],
                "RR_sd": [
                    0.0,
                ],
                "HR_sd": [
                    -1,
                ],
                "SpO2_sd": [
                    -1,
                ],
                "skin_contact": [
                    "Chest",
                ],
                "timestamp": [
                    "2025-07-15 07:43:01",
                ],
            },
            "latest": {
                "HR": 48.0,
                "RR": 25.0,
                "RR_TD": -1,
                "SpO2": 100.0,
                "body_temperature": 35.5,
                "skin_temperature": 33.5,
                "mode": -1,
                "battery": 95,
                "signal_quality_status": -1,
                "RR_sd": -1,
                "HR_sd": -1,
                "SpO2_sd": -1,
                "skin_contact": "Chest",
                "timestamp": -1,
                "last_connection_chest": "2025-07-15 07:43:01",
                "last_connection_finger": "2025-07-15 03:58:29",
                "skin_contact_chest": "Chest",
                "skin_contact_finger": "Bad",
                "battery_chest": 95,
                "battery_finger": 57,
                "gateway_status": "Online",
                "last_gateway_connect": "2025-07-15 08:15:55",
                "sensor_status_finger": "Offline",
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "sensor_status_chest": "Offline",
                "sensor_chest_last_connect_time": "2025-07-15 07:43:16",
                "last_connect_time": -1,
                "sensor_status": -1,
            },
        }

        display_battery(spot_response, 'spot',None)

        assert spot_response['latest']['battery'] == -1
        assert spot_response['latest']['battery_finger'] == -1
        assert spot_response['latest']['battery_chest'] == -1


    def test_case_8(self):
        '''
        test displaying of battery in spot when generic sensor  is offline, finger and chest sensors are online
        '''
        spot_response = {
            "history": {
                "HR": [
                    -1,
                ],
                "RR": [
                    25.0,
                ],
                "SpO2": [
                    -1,
                ],
                "body_temperature": [
                    35.1,
                ],
                "skin_temperature": [
                    33.5,
                    .1,
                ],
                "mode": [
                    "RR",
                ],
                "battery": [
                    95,
                ],
                "signal_quality_status": [
                    "Moderate",
                ],
                "RR_sd": [
                    0.0,
                ],
                "HR_sd": [
                    -1,
                ],
                "SpO2_sd": [
                    -1,
                ],
                "skin_contact": [
                    "Chest",
                ],
                "timestamp": [
                    "2025-07-15 07:43:01",
                ],
            },
            "latest": {
                "HR": 48.0,
                "RR": 25.0,
                "RR_TD": -1,
                "SpO2": 100.0,
                "body_temperature": 35.5,
                "skin_temperature": 33.5,
                "mode": -1,
                "battery": 95,
                "signal_quality_status": -1,
                "RR_sd": -1,
                "HR_sd": -1,
                "SpO2_sd": -1,
                "skin_contact": "Chest",
                "timestamp": -1,
                "last_connection_chest": "2025-07-15 07:43:01",
                "last_connection_finger": "2025-07-15 03:58:29",
                "skin_contact_chest": "Chest",
                "skin_contact_finger": "Bad",
                "battery_chest": 95,
                "battery_finger": 57,
                "gateway_status": "Online",
                "last_gateway_connect": "2025-07-15 08:15:55",
                "sensor_status_finger": "Online",
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "sensor_status_chest": "Online",
                "sensor_chest_last_connect_time": "2025-07-15 07:43:16",
                "last_connect_time": -1,
                "sensor_status": -1,
            },
        }

        display_battery(spot_response, 'spot',None)

        assert spot_response['latest']['battery'] == -1
        assert spot_response['latest']['battery_finger'] == 57
        assert spot_response['latest']['battery_chest'] == 95


    def test_case_9(self):
        '''
        test displaying of battery in spot when chest sensor  is offline, finger and generic sensors are online
        '''
        spot_response = {
            "history": {
                "HR": [
                    -1,
                ],
                "RR": [
                    25.0,
                ],
                "SpO2": [
                    -1,
                ],
                "body_temperature": [
                    35.1,
                ],
                "skin_temperature": [
                    33.5,
                    .1,
                ],
                "mode": [
                    "RR",
                ],
                "battery": [
                    95,
                ],
                "signal_quality_status": [
                    "Moderate",
                ],
                "RR_sd": [
                    0.0,
                ],
                "HR_sd": [
                    -1,
                ],
                "SpO2_sd": [
                    -1,
                ],
                "skin_contact": [
                    "Chest",
                ],
                "timestamp": [
                    "2025-07-15 07:43:01",
                ],
            },
            "latest": {
                "HR": 48.0,
                "RR": 25.0,
                "RR_TD": -1,
                "SpO2": 100.0,
                "body_temperature": 35.5,
                "skin_temperature": 33.5,
                "mode": -1,
                "battery": 95,
                "signal_quality_status": -1,
                "RR_sd": -1,
                "HR_sd": -1,
                "SpO2_sd": -1,
                "skin_contact": "Chest",
                "timestamp": -1,
                "last_connection_chest": "2025-07-15 07:43:01",
                "last_connection_finger": "2025-07-15 03:58:29",
                "skin_contact_chest": "Chest",
                "skin_contact_finger": "Bad",
                "battery_chest": 95,
                "battery_finger": 57,
                "gateway_status": "Online",
                "last_gateway_connect": "2025-07-15 08:15:55",
                "sensor_status_finger": "Online",
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "sensor_status_chest": "Offline",
                "sensor_chest_last_connect_time": "2025-07-15 07:43:16",
                "last_connect_time": -1,
                "sensor_status": 'Online',
            },
        }

        display_battery(spot_response, 'spot',None)

        assert spot_response['latest']['battery'] == 95
        assert spot_response['latest']['battery_finger'] == 57
        assert spot_response['latest']['battery_chest'] == -1


    def test_case_10(self):
        '''
        test displaying of battery in spot when finger sensor  is offline, chest and generic sensors are online
        '''
        spot_response = {
            "history": {
                "HR": [
                    -1,
                ],
                "RR": [
                    25.0,
                ],
                "SpO2": [
                    -1,
                ],
                "body_temperature": [
                    35.1,
                ],
                "skin_temperature": [
                    33.5,
                    .1,
                ],
                "mode": [
                    "RR",
                ],
                "battery": [
                    95,
                ],
                "signal_quality_status": [
                    "Moderate",
                ],
                "RR_sd": [
                    0.0,
                ],
                "HR_sd": [
                    -1,
                ],
                "SpO2_sd": [
                    -1,
                ],
                "skin_contact": [
                    "Chest",
                ],
                "timestamp": [
                    "2025-07-15 07:43:01",
                ],
            },
            "latest": {
                "HR": 48.0,
                "RR": 25.0,
                "RR_TD": -1,
                "SpO2": 100.0,
                "body_temperature": 35.5,
                "skin_temperature": 33.5,
                "mode": -1,
                "battery": 95,
                "signal_quality_status": -1,
                "RR_sd": -1,
                "HR_sd": -1,
                "SpO2_sd": -1,
                "skin_contact": "Chest",
                "timestamp": -1,
                "last_connection_chest": "2025-07-15 07:43:01",
                "last_connection_finger": "2025-07-15 03:58:29",
                "skin_contact_chest": "Chest",
                "skin_contact_finger": "Bad",
                "battery_chest": 95,
                "battery_finger": 57,
                "gateway_status": "Online",
                "last_gateway_connect": "2025-07-15 08:15:55",
                "sensor_status_finger": "Offline",
                "sensor_finger_last_connect_time": "2025-07-15 06:21:20",
                "sensor_status_chest": "Online",
                "sensor_chest_last_connect_time": "2025-07-15 07:43:16",
                "last_connect_time": -1,
                "sensor_status": 'Online',
            },
        }

        display_battery(spot_response, 'spot',None)

        assert spot_response['latest']['battery'] == 95
        assert spot_response['latest']['battery_finger'] == -1
        assert spot_response['latest']['battery_chest'] == 95


if __name__ == "__main__":
    TestHandleSpotTrend().test_valid_finger_data()
    TestHandleSpotTrend().test_valid_finger_and_chest_data()
    TestHandleSpotTrend().test_valid_data()
    TestHandleSpotTrend().test_output_when_attr_is_disabled()
    TestHandleSpotTrend().test_skin_contact_is_not_nan_when_no_skin_contact()

    TestGetStartDateTimeInLoadFromCache().test_list_resolution_minutes()
    TestGetStartDateTimeInLoadFromCache().test_list_resolution_days()
    TestGetStartDateTimeInLoadFromCache().test_list_resolution_hours()

    TestHandleQueryMinutes().test_valid_chest_with_hr_data()
    TestHandleQueryMinutes().test_valid_chest_without_hr_data()
    TestHandleQueryMinutes().test_valid_chest_without_hr_and_finger_data()

    TestHandleQueryHourly().test_valid_chest_data()
    TestHandleQueryHourly().test_valid_chest_finger_ews_data()

    TestGetDeviceData().test_compare_muliple_and_single_device_request()

    TestEarlyWarningScore().test_news_valid_required_input("incorrect score")  # test class EWS (NEWS)
    TestEarlyWarningScore().test_news_valid_required_input_w_bpsys("incorrect score")
    TestEarlyWarningScore().test_news_valid_required_input_w_supplemental_oxygen("incorrect score")
    TestEarlyWarningScore().test_news_valid_required_input_w_avpu("incorrect score")
    TestEarlyWarningScore().test_news_valid_required_input_w_bpsys_supplemental_oxygen_avpu("incorrect score")
    TestEarlyWarningScore().test_news_valid_required_input_wo_rr("Not all required elements are available")
    TestEarlyWarningScore().test_news_valid_required_input_wo_hr("Not all required elements are available")
    TestEarlyWarningScore().test_news_valid_required_input_wo_spo2("Not all required elements are available")
    TestEarlyWarningScore().test_news_valid_required_input_wo_temp("Not all required elements are available")

    TestFunctionLoadFromCache().test_patient_list_cache_daily("incorrect response")  # test load from cahce table
    TestFunctionLoadFromCache().test_patient_list_cache_minutes("incorrect response")

    TestOtherSpotData().test_hourly()
    TestOtherSpotData().test_daily()

    TestBatteryData().test_case_1()
    TestBatteryData().test_case_2()
    TestBatteryData().test_case_3()
    TestBatteryData().test_case_4()
    TestBatteryData().test_case_5()
    TestBatteryData().test_case_6()
    TestBatteryData().test_case_7()
    TestBatteryData().test_case_8()
    TestBatteryData().test_case_9()
    TestBatteryData().test_case_10()
