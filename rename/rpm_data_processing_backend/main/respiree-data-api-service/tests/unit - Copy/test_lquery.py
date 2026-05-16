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

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions.lib_query import handle_spot_trend_query
from tests.unit.utils import (
    delete_record_from_table,
    read_csv_data,
    convert_floats_to_decimals,
)
from all_functions.lib_settings import *
from all_functions.main_query import handle_trend_query
from all_functions.lib_query import (
    get_spot_data,
    get_spot_data_from_cache_v2,
    get_trends,
    cal_data_length,
    get_devices_data_multiple,
    get_devices_data,
    EarlyWarningScore,
    load_from_cache,
)
from all_functions.lib_settings import (
    table_data,
    table_spot_cache,
    val_replace_NaN,
    min_hr_finger_required_within_hour,
    min_hr_finger_required_within_day,
    trends_vital_sign_minutes_resolution,
)
from tests.unit.utils import upload_record_to_dynamodb
from all_functions.lib_update_cache_incremental import (
    daily_start_stop_timeframe,
    handle_update_daily_cache,
    hourly_start_stop_timeframe,
    handle_update_hourly_cache,
)

"""Define constants"""
RESOURCE_PATH_QUERY_TREND = "/dev/query/trends"
DATETIME_FORMAT = "%Y-%m-%dT%H:%M:%S"

db_table_metric_cache = boto3.resource("dynamodb").Table(table_metric_cache)
db_table_metric_hourly_cache = boto3.resource("dynamodb").Table(table_metric_hourly_cache)
db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)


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
        path_to_sample = os.path.join("test_data_lib_query", "test_case_003.csv")
        test_data = read_csv_data(path_to_sample)
        test_data = test_data.sort_values("dateTime")

        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]
        val_nan = val_replace_NaN

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)
        table_sensor_spot_cache = boto3.resource("dynamodb").Table(table_spot_cache)

        test_data.replace({np.nan: None, Decimal('NaN'): None}, inplace=True)

        # # Inject dummy data to DB
        data = test_data[["userId","dateTime","dateTimeServerReceived","battery","RR","sensor_onskin_status","signal_quality_status","body_temperature","dashboardMode","HR","RR_DC","RR_TD","skin_temperature"]].to_dict(orient="records")
        for row in data:
            db_input_data = convert_floats_to_decimals(row)
            table_sensor_data.put_item(Item=db_input_data)
            table_sensor_spot_cache.put_item(Item=db_input_data)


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

        for temp_record in data:

            key = {
                "userId": temp_record["userId"],
                "dateTimeServerReceived": temp_record["dateTimeServerReceived"]
            }

            table_sensor_spot_cache.delete_item(Key=key)
            key = {
                "userId": temp_record["userId"],
                "dateTime": temp_record["dateTime"]
            }

            table_sensor_data.delete_item(Key=key)

    def test_case_9(self):
        user_id = "-1"
        filepath_input = os.path.join(
            r'C:\Users\PearlSoft LT-124\Desktop\rename\rpm_data_processing_backend\main\respiree-data-api-service', "tests", "unit", "test_data", "test_data_lib_query", "test_case_9.json"
        )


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
        with open(filepath_input, "r") as f1:
            input_data = json.load(f1)
            converted_data = convert_floats_to_decimals(input_data)
            if isinstance(converted_data, dict):
                table = boto3.resource("dynamodb").Table(table_data)
                print(converted_data)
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


def test_case_10():
    user_id = "-1"
    filepath_input = os.path.join(
        r'C:\Users\PearlSoft LT-124\Desktop\rename\rpm_data_processing_backend\main\respiree-data-api-service', "tests", "unit", "test_data", "test_data_lib_query", "test_case_10.json"
    )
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
    with open(filepath_input, "r") as f1:
        input_data = json.load(f1)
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
            print(response)

            assert response["metrics"]["sensor_onskin_status"] == [
                0
            ], "NaN skin contact is not set to zero"

            table.delete_item(
                Key={"userId": user_id, "dateTime": input_data["dateTime"]}
            )

class TestHandleQueryHourly :

    def test_case_4(self):
        """
        Test hourly trends for this Pull Request: https://github.com/Respiree/rpm_data_processing_backend/pull/236

        Expected
        - remove BAD skin contact
        - remove POOR signal quality
        """

        # read raw samples
        path_to_sample = os.path.join("test_data_lib_query", "test_case_004.csv")
        test_data = read_csv_data(path_to_sample)
        test_data = test_data.sort_values("dateTime")

        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        # drop NaN
        # test_data = test_data.dropna(axis=1, how="all")
        test_data.replace({np.nan: None, Decimal('NaN'): None}, inplace=True)


        data = test_data.to_dict(orient="records")
        for row in data:
            print(row)

            db_input_data = convert_floats_to_decimals(row)
            table_sensor_data.put_item(Item=db_input_data)



            #trigger hourly cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=row['userId'], time_utc_str=row["dateTime"])

            handle_update_hourly_cache(
                user_id=row['userId'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        # read expected output
        path_to_expected_output = os.path.join(
            "test_data_lib_query", "expected_output_case_004.csv"
        )
        expected_data = read_csv_data(path_to_expected_output)
        expected_data = expected_data.sort_values("dateTime")

        event = {
            "params": {
                "querystring": {
                    "id": "-2",
                    "start_datetime": "2023-02-17T09:00:00",
                    "stop_datetime": "2023-02-17T16:59:59",
                    "resolution": "hourly",
                    "utc_offset": 8,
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
        print(response)

        # verify output
        assert (
            response[user_id]["metrics"]["RR"] == expected_data["RR"]
        ).all(), "mismatched RR"
        assert (
            response[user_id]["metrics"]["listtime"] == expected_data["dateTime"]
        ).all(), "mismatched date and time"

        # delete records from DB
        # for i in range(len(test_data)):
        #     temp_record = test_data.loc[test_data["sample_number"] == i + 1]

        for row in data:
            print(row)

            delete_record_from_table(
                table=table_sensor_data,
                user_id=row["userId"],
                date_time=row["dateTime"],
            )  # delete test record


            # delete test record from metric_hourly_cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=row['userId'], time_utc_str=row["dateTime"])
            db_table_metric_hourly_cache.delete_item(
            Key={
                'userId': row["userId"], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )


class TestHandleQueryDaily:
    def test_case_5(self):
        """
        Test daily trends for this Pull Request: https://github.com/Respiree/rpm_data_processing_backend/pull/236

        Expected
        - remove BAD skin contact
        - remove POOR signal quality
        """

        # read raw samples
        path_to_sample = os.path.join("test_data_lib_query", "test_case_005.csv")
        test_data = read_csv_data(path_to_sample)
        test_data = test_data.sort_values("dateTime")

        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        # drop NaN
        # test_data = test_data.dropna(axis=1, how="all")
        test_data.replace({np.nan: None, Decimal('NaN'): None}, inplace=True)


        data = test_data.to_dict(orient="records")
        for row in data:
            print(row)

            db_input_data = convert_floats_to_decimals(row)
            table_sensor_data.put_item(Item=db_input_data)



            #trigger daily cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=row['userId'], time_utc_str=row["dateTime"])

            handle_update_daily_cache(
                user_id=row['userId'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        # read expected output
        path_to_expected_output = os.path.join(
            "test_data_lib_query", "expected_output_case_005.csv"
        )
        expected_data = read_csv_data(path_to_expected_output)
        expected_data = expected_data.sort_values("dateTime")

        event = {
            "params": {
                "querystring": {
                    "id": "-2",
                    "start_datetime": "2023-02-17T09:00:00",
                    "stop_datetime": "2023-02-24T16:59:59",
                    "resolution": "daily",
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
        print(response)

        # verify output
        assert (
            response[user_id]["metrics"]["RR"] == expected_data["RR"]
        ).all(), "mismatched RR"
        assert (
            response[user_id]["metrics"]["listdate"] == expected_data["dateTime"]
        ).all(), "mismatched date and time"

        # delete records from DB


        for row in data:
            print(row)

            delete_record_from_table(
                table=table_sensor_data,
                user_id=row["userId"],
                date_time=row["dateTime"],
            )  # delete test record


            # delete test record from metric_hourly_cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=row['userId'], time_utc_str=row["dateTime"])
            db_table_metric_cache.delete_item(
            Key={
                'userId': row["userId"], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )


class TestHandleQueryMinutes:

    def test_case_6(self):
        """
        Fix issue: https://github.com/Respiree/rpm_data_processing_backend/issues/255

        Expected
        - remove HR from Chest when displaying minutes trend
        """

        # read raw samples
        path_to_sample = os.path.join("test_data_lib_query", "test_case_006.csv")
        test_data = read_csv_data(path_to_sample)
        test_data = test_data.sort_values("dateTime")

        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        # drop NaN
        # test_data = test_data.dropna(axis=1, how="all")
        test_data.replace({np.nan: None, Decimal('NaN'): None}, inplace=True)


        data = test_data.to_dict(orient="records")
        for row in data:
            print(row)

            db_input_data = convert_floats_to_decimals(row)
            table_sensor_data.put_item(Item=db_input_data)

        # read expected output
        path_to_expected_output = os.path.join(
            "test_data_lib_query", "expected_output_case_006.csv"
        )
        expected_data = read_csv_data(path_to_expected_output)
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



        for row in data:
            print(row)

            delete_record_from_table(
                table=table_sensor_data,
                user_id=row["userId"],
                date_time=row["dateTime"],
            )  # delete test record



    def test_case_7(self):
        """
        Fix issue: https://github.com/Respiree/rpm_data_processing_backend/issues/255

        Expected
        - remove HR from Chest when displaying minutes trend
        """

        # read raw samples
        path_to_sample = os.path.join("test_data_lib_query", "test_case_007.csv")
        test_data = read_csv_data(path_to_sample)
        test_data = test_data.sort_values("dateTime")

        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        # drop NaN
        # test_data = test_data.dropna(axis=1, how="all")
        test_data.replace({np.nan: None, Decimal('NaN'): None}, inplace=True)


        data = test_data.to_dict(orient="records")
        for row in data:
            print(row)

            db_input_data = convert_floats_to_decimals(row)
            table_sensor_data.put_item(Item=db_input_data)

        # read expected output
        path_to_expected_output = os.path.join(
            "test_data_lib_query", "expected_output_case_007.csv"
        )
        expected_data = read_csv_data(path_to_expected_output)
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

        for row in data:
            print(row)

            delete_record_from_table(
                table=table_sensor_data,
                user_id=row["userId"],
                date_time=row["dateTime"],
            )  # delete test record



    def test_case_8(self):
        """
        Fix issue: https://github.com/Respiree/rpm_data_processing_backend/issues/255

        Expected
        - remove HR from Chest when displaying minutes trend
        """

        # read raw samples
        path_to_sample = os.path.join("test_data_lib_query", "test_case_008.csv")
        test_data = read_csv_data(path_to_sample)
        test_data = test_data.sort_values("dateTime")

        test_data["userId"] = test_data["userId"].astype(str)

        # assume all records use same user id
        user_id = test_data["userId"].iloc[0]
        # name_table_data = table_data
        # val_nan = val_replace_NaN

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        # drop NaN
        # test_data = test_data.dropna(axis=1, how="all")
        test_data.replace({np.nan: None, Decimal('NaN'): None}, inplace=True)


        data = test_data.to_dict(orient="records")
        for row in data:
            print(row)

            db_input_data = convert_floats_to_decimals(row)
            table_sensor_data.put_item(Item=db_input_data)

        # read expected output
        path_to_expected_output = os.path.join(
            "test_data_lib_query", "expected_output_case_008.csv"
        )
        expected_data = read_csv_data(path_to_expected_output)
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

        for row in data:
            print(row)

            delete_record_from_table(
                table=table_sensor_data,
                user_id=row["userId"],
                date_time=row["dateTime"],
            )  # delete test record

def test_case_12():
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


def test_case_13():
    """test EWS (NEWS) - hourly trend
    * when rr, hr, spo2, temp are available
    * when hr, spo2, temp are available
    * when rr, spo2, temp are available
    * when rr, hr, temp are available
    * when rr, hr, spo2 are available
    * when no data available
    """

    # read sample csv data
    test_data = read_csv_data(os.path.join("test_data_lib_query", "test_case_012.csv"))
    test_data = test_data.sort_values("dateTime")

    # read expected output csv
    expected_data = read_csv_data(
        os.path.join("test_data_lib_query", "expected_output_case_012.csv")
    )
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
        utc_offset=8,
    )
    print(response)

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


def test_case_13():
    """test EWS (NEWS) - hourly trend
    * when rr, hr, spo2, temp are available
    * when hr, spo2, temp are available
    * when rr, spo2, temp are available
    * when rr, hr, temp are available
    * when rr, hr, spo2 are available
    * when no data available
    """

    # read sample csv data
    test_data = read_csv_data(os.path.join("test_data_lib_query", "test_case_013.csv"))
    test_data = test_data.sort_values("dateTime")

    # read expected output csv
    expected_data = read_csv_data(
        os.path.join("test_data_lib_query", "expected_output_case_013.csv")
    )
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
        utc_offset=8,
    )
    print(response)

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


def test_case_14():
    """test EWS (NEWS) - hourly trend
    * when rr, hr, spo2, temp are available
    * when hr, spo2, temp are available
    * when rr, spo2, temp are available
    * when rr, hr, temp are available
    * when rr, hr, spo2 are available
    * when no data available
    """

    # read sample csv data
    test_data = read_csv_data(os.path.join("test_data_lib_query", "test_case_013.csv"))
    test_data = test_data.sort_values("dateTime")

    # read expected output csv
    expected_data = read_csv_data(
        os.path.join("test_data_lib_query", "expected_output_case_013.csv")
    )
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

        start_date, stop_date = daily_start_stop_timeframe(
            user_id=user_id, time_utc_str=test_data.iloc[i]["dateTime"]
        )

        handle_update_daily_cache(
            user_id=user_id,
            start_datetime=start_date,
            stop_datetime=stop_date,
        )

    response = get_response_query_trends(
        user_id="-2",
        start_datetime="2000-01-01T00:00:00",
        end_datetime="2000-01-07T06:59:59",
        resolution="daily",
        utc_offset="+8:00",
    )

    # verify output
    assert (
        response[user_id]["metrics"]["listdate"] == expected_data["dateTime"]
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

        # delete test record from metric_cache
        start_date, stop_date = daily_start_stop_timeframe(
            user_id=temp_record["userId"].values[0],
            time_utc_str=temp_record["dateTime"].values[0],
        )
        db_table_metric_cache.delete_item(
            Key={
                "userId": temp_record["userId"].values[0],
                "dateTimeUpdated": start_date.strftime("%Y-%m-%d %H:%M:%S"),
            }
        )


class TestGetStartDateTimeInLoadFromCache:

    def hourly(self):
        """test that start dates are correct based on resolution provided in load_from_cache function"""

        stop_date = datetime.datetime(2023, 4, 3, 7, 50, 59)
        expected_start_date_minutes = datetime.datetime(2023, 4, 2, 7, 50, 59)

        list_resolution = "minutes"

        if list_resolution == "minutes":
            list_timedelta_resolution = "MINUTES"
            start_date = stop_date - datetime.timedelta(
                minutes=list_timedelta[list_timedelta_resolution]
            )

        assert expected_start_date_minutes == start_date

    def daily(self):
        """test that start dates are correct based on resolution provided in load_from_cache function"""


        expected_start_date_days = datetime.datetime(2023, 3, 4, 7, 50, 59)
        list_resolution = "days"

        if list_resolution == "days":
            list_timedelta_resolution = "DAYS"
            start_date = stop_date - datetime.timedelta(
                days=list_timedelta[list_timedelta_resolution]
            )

        assert expected_start_date_days == start_date


# if __name__ == "__main__":
#     test_case_1()
#     test_case_2()
#     test_case_3()
#     test_case_4()
#     test_case_5()
#     test_case_6()  # test minutes trend; when there is HR column in chest data
#     test_case_7()  # test minutes trend; when no HR column in chest data
#     test_case_8()  # test minutes trend; when there are chest and finger data
#     test_case_9()
#     test_case_10()
#     test_case_11()
#     test_case_12()  # test response from multiple devices
#     test_case_13()  # test NEWS (EWS) in hourly trend
#     test_case_14()  # test NEWS (EWS) in daily trend
#     test_case_15()
#     TestEarlyWarningScore().test_news_valid_required_input()  # test class EWS (NEWS)
#     TestEarlyWarningScore().test_news_valid_required_input_w_bpsys()
#     TestEarlyWarningScore().test_news_valid_required_input_w_supplemental_oxygen()
#     TestEarlyWarningScore().test_news_valid_required_input_w_avpu()
#     TestEarlyWarningScore().test_news_valid_required_input_w_bpsys_supplemental_oxygen_avpu()
#     TestEarlyWarningScore().test_news_valid_required_input_wo_rr()
#     TestEarlyWarningScore().test_news_valid_required_input_wo_hr()
#     TestEarlyWarningScore().test_news_valid_required_input_wo_spo2()
#     TestEarlyWarningScore().test_news_valid_required_input_wo_temp()
#     TestFunctionLoadFromCache().test_patient_list_cache_daily()  # test load from cahce table
#     TestFunctionLoadFromCache().test_patient_list_cache_minutes()
