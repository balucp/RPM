import boto3
from boto3.dynamodb.conditions import Key, Attr
import os
import sys
from pathlib import Path
import datetime
import pytest
from decimal import Decimal
import pandas as pd

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from tests.unit.utils import (
    convert_floats_to_decimals
)
from all_functions.lib_settings import *

from tests.unit.utils import upload_record_to_dynamodb

from all_functions.lib_update_cache_incremental import (
    daily_start_stop_timeframe,
    handle_update_daily_cache,
    hourly_start_stop_timeframe,
    handle_update_hourly_cache
)

db_table_metric_daily_cache = boto3.resource('dynamodb').Table(table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource('dynamodb').Table(table_metric_hourly_cache)
db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
table_sensor_data = boto3.resource("dynamodb").Table(table_data)

class TestUpdateCacheHourly:

    @pytest.fixture(autouse=True)
    def setup(self):

        self.sensor_data = [
            {
                "userId": "-200",
                "dateTime": "2000-01-01 00:00:01",
                "RR": 9.0,
                "body_temperature": 35.3,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity": 40,
            },


            {
                "userId": "-200",
                "dateTime": "2000-01-01 00:00:00",
                "HR": 34.0,
                "SpO2": 22.0,
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
                # "activity": 52,
            },


            # {
            #     "userId": "-200",
            #     "dateTime": "2000-01-01 00:00:00",
            #     "HR": 76.0,
            #     "SpO2": 93.0,
            #     "sensor_onskin_status": 1,
            #     "dashboardMode": "HR",
            # },
            # {
            #     "userId": "-200",
            #     "dateTime": "2000-01-02 01:00:01",
            #     "body_temperature": 40.2,
            #     "signal_quality_status": "Good",
            #     "sensor_contact_status": "Good",
            #     "sensor_onskin_status": 1,
            #     "dashboardMode": "RR",
            #     "skin_temperature": 33.3,
            # },
            # {
            #     "userId": "-2",
            #     "dateTime": "2000-01-02 01:00:00",
            #     "HR": 23.0,
            #     "SpO2": 100.0,
            #     "sensor_onskin_status": 1,
            #     "dashboardMode": "HR",
            # },
            # {
            #     "userId": "-200",
            #     "dateTime": "2000-01-03 02:00:01",
            #     "RR": 10.0,
            #     "body_temperature": 33.2,
            #     "signal_quality_status": "Good",
            #     "sensor_contact_status": "Good",
            #     "sensor_onskin_status": 1,
            #     "dashboardMode": "RR",
            #     "skin_temperature": 33.3,
            # },
            # {
            #     "userId": "-200",
            #     "dateTime": "2000-01-03 02:00:00",
            #     "SpO2": 98.0,
            #     "sensor_onskin_status": 1,
            #     "dashboardMode": "HR",
            # },
            # {
            #     "userId": "-200",
            #     "dateTime": "2000-01-04 03:00:01",
            #     "RR": 8.0,
            #     "body_temperature": 38.1,
            #     "signal_quality_status": "Good",
            #     "sensor_contact_status": "Good",
            #     "sensor_onskin_status": 1,
            #     "dashboardMode": "RR",
            #     "skin_temperature": 33.3,
            # },
            # {
            #     "userId": "-200",
            #     "dateTime": "2000-01-04 03:00:00",
            #     "HR": 88.0,
            #     "sensor_onskin_status": 1,
            #     "dashboardMode": "HR",
            # },
            # {
            #     "userId": "-200",
            #     "dateTime": "2000-01-05 04:00:01",
            #     "RR": 23.0,
            #     "signal_quality_status": "Good",
            #     "sensor_contact_status": "Good",
            #     "sensor_onskin_status": 1,
            #     "dashboardMode": "RR",
            #     "skin_temperature": 33.3,
            # },
            # {
            #     "userId": "-200",
            #     "dateTime": "2000-01-05 04:00:00",
            #     "HR": 142.0,
            #     "SpO2": 85.0,
            #     "sensor_onskin_status": 1,
            #     "dashboardMode": "HR",
            # },
            # {
            #     "userId": "-200",
            #     "dateTime": "2000-01-06 05:00:01",
            #     "signal_quality_status": "Good",
            #     "sensor_contact_status": "Good",
            #     "sensor_onskin_status": 1,
            #     "dashboardMode": "RR",
            #     "skin_temperature": 33.3,
            # },
            # {
            #     "userId": "-200",
            #     "dateTime": "2000-01-06 05:00:00",
            #     "sensor_onskin_status": 1,
            #     "dashboardMode": "HR",
            # },
        ]


        yield

        # teardown code

        for data in self.sensor_data:

          # Define the key of the item to delete
            key = {
                "userId": data['userId'],
                "dateTime": data['dateTime'],
            }

            # Delete the item
            table_sensor_data.delete_item(Key=key)

            # delete test record from metric_hourly_cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=data["userId"], time_utc_str=data["dateTime"])
            db_table_metric_hourly_cache.delete_item(
            Key={
                'userId': data["userId"], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )




    def test_update_cache_using_sensor_data_only(self):

        for data in self.sensor_data:

            converted_data = convert_floats_to_decimals(data)

            # Inject dummy data to DB
            table_sensor_data.put_item(Item=converted_data)

            #trigger hourly cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=converted_data['userId'], time_utc_str=converted_data["dateTime"])

            handle_update_hourly_cache(
                user_id=converted_data['userId'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        expected_data = [
            {
                "userId": "-200",
                "dateTimeUpdated": "2000-01-01 00:00:00",
                "RR": "9",
                "HR": "76",
                "SpO2": "93",
                "body_temperature": "35.3",
                "NEWS": "4",
            },
            # {
            #     "userId": "-2",
            #     "dateTimeUpdated": "2000-01-02 01:00:00",
            #     "HR": "23",
            #     "SpO2": "100",
            #     "body_temperature": "40.2",
            # },
            # {
            #     "userId": "-2",
            #     "dateTimeUpdated": "2000-01-03 02:00:00",
            #     "RR": "10",
            #     "SpO2": "98",
            #     "body_temperature": "33.2",
            # },
            # {
            #     "userId": "-2",
            #     "dateTimeUpdated": "2000-01-04 03:00:00",
            #     "RR": "8",
            #     "HR": "88",
            #     "body_temperature": "38.1",
            # },
            # {
            #     "userId": "-2",
            #     "dateTimeUpdated": "2000-01-05 04:00:00",
            #     "RR": "23",
            #     "HR": "142",
            #     "SpO2": "85",
            # },
            # {
            #     "userId": "-2",
            #     "dateTimeUpdated": "2000-01-06 05:00:00",
            # }
        ]

        expected_data_df = pd.DataFrame(expected_data)
        expected_data_df["userId"] = expected_data_df["userId"].astype(str)
        user_id = str(expected_data_df["userId"].iloc[0])

        query = db_table_metric_hourly_cache.query(
            KeyConditionExpression=Key('userId').eq(user_id) &Key('dateTimeUpdated').between(str('2000-01-01 00:00:00'), str('2000-01-06 05:00:00')),
        )
        querya_df = pd.DataFrame(query['Items'])

        assert (expected_data_df['RR'].astype(str) == querya_df['RR'].astype(str)).all(), "Mismatch in RR"
        assert (expected_data_df['HR'].astype(str) == querya_df['HR'].astype(str)).all(), "Mismatch in HR"
        assert (expected_data_df['SpO2'].astype(str) == querya_df['SpO2'].astype(str)).all(), "Mismatch in SpO2"
        assert (expected_data_df['body_temperature'].astype(str) == querya_df['body_temperature'].astype(str)).all(), "Mismatch in body_temperature"
        assert (expected_data_df['NEWS'].astype(str) == querya_df['NEWS'].astype(str)).all(), "Mismatch in NEWS"
