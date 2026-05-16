import boto3
from boto3.dynamodb.conditions import Key, Attr
import os
import sys
from pathlib import Path
import datetime
import pytest
from decimal import Decimal
import pandas as pd
from io import StringIO

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from tests.unit.utils import (
    convert_floats_to_decimals
)
from all_functions.lib_settings import *

from tests.unit.utils import upload_record_to_dynamodb, delete_record_from_table

from all_functions.lib_update_cache_incremental import (
    daily_start_stop_timeframe,
    handle_update_daily_cache,
    hourly_start_stop_timeframe,
    handle_update_hourly_cache
)

from tests.unit.data.data_lib_update_cache_incremental import *
from all_functions.main_query import handle_trend_query

db_table_metric_daily_cache = boto3.resource('dynamodb').Table(table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource('dynamodb').Table(table_metric_hourly_cache)
db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
table_sensor_data = boto3.resource("dynamodb").Table(table_data)
db_table_device_readings = boto3.resource("dynamodb").Table(table_device_readings)

class TestUpdateCacheHourly:

    @pytest.fixture(autouse=True)
    def setup(self):

        self.sensor_data = [
            {
                "userId": "-2",
                "dateTime": "1999-01-01 00:00:01",
                "RR": 9.0,
                "body_temperature": 35.3,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity": 10,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-01 00:00:00",
                "HR": 76.0,
                "SpO2": 93.0,
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-02 01:00:01",
                "body_temperature": 40.2,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity": 20,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-02 01:00:00",
                "HR": 23.0,
                "SpO2": 100.0,
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-03 02:00:01",
                "RR": 10.0,
                "body_temperature": 33.2,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity": 30,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-03 02:00:00",
                "SpO2": 98.0,
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-04 03:00:01",
                "RR": 8.0,
                "body_temperature": 38.1,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity": 40,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-04 03:00:00",
                "HR": 88.0,
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-05 04:00:01",
                "RR": 23.0,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity": 50,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-05 04:00:00",
                "HR": 142.0,
                "SpO2": 85.0,
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-06 05:00:01",
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity": 60,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-06 05:00:00",
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-07 00:00:00",
                "RR": 9.0,
                "body_temperature": 35.3,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity": 10,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-07 00:00:01",
                "RR": 9.0,
                "body_temperature": 35.3,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity": 10,
            },
        ]


        self.manual_data = [
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:45",
                "datetime_server_received": "2001-07-08 13:01:46",
                "data_weight": "67",
                "data_blood_sugar": "5.6",
            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:44",
                "datetime_server_received": "2001-07-08 13:01:45",
                "data_bp_sys": "100",
            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:43",
                "datetime_server_received": "2001-07-08 13:01:44",
                "data_bp_dia": "60",
            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:42",
                "datetime_server_received": "2001-07-08 13:01:43",
                "data_bp_sys": "90",
                "data_hr": "78",
            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:41",
                "datetime_server_received": "2001-07-08 13:01:42",
                "data_spo2": "89",

            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:40",
                "datetime_server_received": "2001-07-08 13:01:41",
                "data_rr": "32",
                "data_spo2": "91",
            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:39",
                "datetime_server_received": "2001-07-08 13:01:40",
                "data_rr": "31",
                "data_body_temp": "36.3",
            },
        ]


        self.bp_device_user_id = "-4"
        pk = f'{self.bp_device_user_id}#bp-device'

        self.bp_data = [

            {
                "pk": pk,
                "datetime": "2001-07-08 13:01:44",
                "bp_sys": "100",
                "user_id": self.bp_device_user_id,
            },
            {
                "pk": pk,
                "datetime": "2001-07-08 13:01:43",
                "bp_dia": "60",
                "user_id": self.bp_device_user_id,
            },
            {
                "pk": pk,
                "datetime": "2001-07-08 13:01:42",
                "bp_sys": "90",
                "user_id": self.bp_device_user_id,
            },
        ]

        self.emr_user_id = "-5"
        pk = f'{self.emr_user_id}#emr'

        self.emr_data = [

            {
                "pk": pk,
                "datetime": "2002-07-08 13:01:44",
                'bp_sys': 131,
                'bp_dia': 60,
                'rr': 17,
                'hr': 63,
                'spo2': 97,
                'body_temperature': 36.6,
                'weight': 81,
                'blood_sugar': 105,
                "user_id": self.emr_user_id,
            },
            {
                "pk": pk,
                "datetime": "2002-07-08 13:01:43",
                'bp_sys': 113,
                'bp_dia': 64,
                'rr': 16,
                'hr': 99,
                'spo2': 96,
                'body_temperature': 36.6,
                'weight': 92,
                'blood_sugar': 103,
                "user_id": self.emr_user_id,
            },
            {
                "pk": pk,
                "datetime": "2002-07-08 13:01:42",
                'bp_sys': 134,
                'bp_dia': 87,
                'rr': 12,
                'hr': 67,
                'spo2': 96,
                'body_temperature': 36.8,
                'weight': 58,
                'blood_sugar': 126,
                "user_id": self.emr_user_id,
            },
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


        for data in self.manual_data:

            #delete manual health  data
            db_table_health_input.delete_item(
                Key={
                    "user_id": data["user_id"],
                    "datetime": data["datetime"]
                }
            )

            # delete test record from metric_hourly_cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=data['user_id'], time_utc_str=data['datetime'])
            db_table_metric_hourly_cache.delete_item(
            Key={
                'userId': data["user_id"], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )

        for data in self.bp_data:

            #delete manual health  data
            db_table_device_readings.delete_item(
                Key={
                    "pk": data["pk"],
                    "datetime": data["datetime"]
                }
            )

            # delete test record from metric_hourly_cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=self.bp_device_user_id, time_utc_str=data['datetime'])
            db_table_metric_hourly_cache.delete_item(
            Key={
                'userId': self.bp_device_user_id, 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )

        for data in self.emr_data:

            #delete manual health  data
            db_table_device_readings.delete_item(
                Key={
                    "pk": data["pk"],
                    "datetime": data["datetime"]
                }
            )

            # delete test record from metric_hourly_cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=self.emr_user_id, time_utc_str=data['datetime'])
            db_table_metric_hourly_cache.delete_item(
            Key={
                'userId': self.emr_user_id, 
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
                "userId": "-2",
                "dateTimeUpdated": "1999-01-01 00:00:00",
                "RR": "9",
                "HR": "76",
                "SpO2": "93",
                "activity": "10",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-02 01:00:00",
                "HR": "23",
                "SpO2": "100",
                "activity": "20",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-03 02:00:00",
                "RR": "10",
                "SpO2": "98",
                "activity": "30",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-04 03:00:00",
                "RR": "8",
                "HR": "88",
                "activity": "40",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-05 04:00:00",
                "RR": "23",
                "HR": "142",
                "SpO2": "85",
                "activity": "50",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-06 05:00:00",
                "activity": "60",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-07 00:00:00",
                "skin_temperature": "33.3",
                "activity": "10",
                "RR": "9",
                "activity_SD": "0",
            }
        ]

        expected_data_df = pd.DataFrame(expected_data)
        expected_data_df["userId"] = expected_data_df["userId"].astype(str)
        user_id = str(expected_data_df["userId"].iloc[0])

        query = db_table_metric_hourly_cache.query(
            KeyConditionExpression=Key('userId').eq(user_id) &Key('dateTimeUpdated').between(str('1999-01-01 00:00:00'), str('1999-01-07 05:00:00')),
        )
        querya_df = pd.DataFrame(query['Items'])
        # print(query['Items'])
        # for x in query['Items']:
        #     if 'RR' in x:
                # print(x['userId'],x['dateTimeUpdated'],x['RR'])

        assert (expected_data_df['RR'].astype(str) == querya_df['RR'].astype(str)).all(), "Mismatch in RR"
        assert (expected_data_df['HR'].astype(str) == querya_df['HR'].astype(str)).all(), "Mismatch in HR"
        assert (expected_data_df['SpO2'].astype(str) == querya_df['SpO2'].astype(str)).all(), "Mismatch in SpO2"
        assert (expected_data_df['activity'].astype(str) == querya_df['activity'].astype(str)).all(), "Mismatch in activity"
        assert (expected_data_df['activity_SD'].astype(str) == querya_df['activity_SD'].astype(str)).all(), "Mismatch in activity_SD"
        
    def test_update_cache_using_health_input_data_only(self):

        for data in self.manual_data:

            converted_data = convert_floats_to_decimals(data)

            # Inject dummy data to DB
            db_table_health_input.put_item(Item=converted_data)

            #trigger hourly cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=converted_data['user_id'], time_utc_str=converted_data['datetime'])
            handle_update_hourly_cache(
                user_id=converted_data['user_id'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


        expected_data = [
            {
                'userId': '-3',
                'dateTimeUpdated': '2001-07-08 13:00:00',
                'RR': '32',
                'HR': '78',
                'SpO2': '90',
                'body_temperature': '36.3',
                'BP_Dia': '60',
                'BP_Sys': '95',
                'weight': '67',
                'blood_sugar': '5.6'
            }
        ]

        expected_data_df = pd.DataFrame(expected_data)
        expected_data_df["userId"] = expected_data_df["userId"].astype(str)
        user_id = str(expected_data_df["userId"].iloc[0])

        query = db_table_metric_hourly_cache.query(
            KeyConditionExpression=Key('userId').eq(user_id) &Key('dateTimeUpdated').between(str('2001-07-08 13:00:00'), str('2001-07-08 13:00:00')),
        )
        querya_df = pd.DataFrame(query['Items'])

        assert (expected_data_df['RR'].astype(str) == querya_df['RR'].astype(str)).all(), "Mismatch in RR"
        assert (expected_data_df['HR'].astype(str) == querya_df['HR'].astype(str)).all(), "Mismatch in HR"
        assert (expected_data_df['SpO2'].astype(str) == querya_df['SpO2'].astype(str)).all(), "Mismatch in SpO2"
        assert (expected_data_df['body_temperature'].astype(str) == querya_df['body_temperature'].astype(str)).all(), "Mismatch in body_temperature"
        assert (expected_data_df['BP_Dia'].astype(str) == querya_df['BP_Dia'].astype(str)).all(), "Mismatch in BP_Dia"
        assert (expected_data_df['BP_Sys'].astype(str) == querya_df['BP_Sys'].astype(str)).all(), "Mismatch in BP_Sys"
        assert (expected_data_df['weight'].astype(str) == querya_df['weight'].astype(str)).all(), "Mismatch in weight"
        assert (expected_data_df['blood_sugar'].astype(str) == querya_df['blood_sugar'].astype(str)).all(), "Mismatch in blood_sugar"

    def test_update_cache_using_db_device_input(self):

        userid =self.bp_device_user_id

        for data in self.bp_data:

            converted_data = convert_floats_to_decimals(data)

            # Inject dummy data to DB
            db_table_device_readings.put_item(Item=converted_data)

            #trigger hourly cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=userid, time_utc_str=converted_data['datetime'])
            handle_update_hourly_cache(
                user_id=userid,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


        expected_data = [
            {
                'userId': '-4',
                'dateTimeUpdated': '2001-07-08 13:00:00',
                'BP_Dia': '60',
                'BP_Sys': '95',
            }
        ]

        expected_data_df = pd.DataFrame(expected_data)
        expected_data_df["userId"] = expected_data_df["userId"].astype(str)
        user_id = str(expected_data_df["userId"].iloc[0])

        query = db_table_metric_hourly_cache.query(
            KeyConditionExpression=Key('userId').eq(user_id) &Key('dateTimeUpdated').between(str('2001-07-08 13:00:00'), str('2001-07-08 13:00:00')),
        )
        querya_df = pd.DataFrame(query['Items'])


        assert (expected_data_df['BP_Dia'].astype(str) == querya_df['BP_Dia'].astype(str)).all(), "Mismatch in BP_Dia"
        assert (expected_data_df['BP_Sys'].astype(str) == querya_df['BP_Sys'].astype(str)).all(), "Mismatch in BP_Sys"


    def test_update_cache_using_emr_input(self):

        userid =self.emr_user_id

        for data in self.emr_data:

            converted_data = convert_floats_to_decimals(data)

            # Inject dummy data to DB
            db_table_device_readings.put_item(Item=converted_data)

            #trigger hourly cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=userid, time_utc_str=converted_data['datetime'])
            handle_update_hourly_cache(
                user_id=userid,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


        expected_data = [
            {
                'userId': '-5',
                'dateTimeUpdated': '2002-07-08 13:00:00',
                'BP_Dia': '64',
                'BP_Sys': '131',
                'RR': '16',
                'HR': '67',
                'SpO2': '96',
                'body_temperature': '36.6',
                'weight': '81',
                'blood_sugar': '105'
            }
        ]

        expected_data_df = pd.DataFrame(expected_data)
        expected_data_df["userId"] = expected_data_df["userId"].astype(str)
        user_id = str(expected_data_df["userId"].iloc[0])

        query = db_table_metric_hourly_cache.query(
            KeyConditionExpression=Key('userId').eq(user_id) &Key('dateTimeUpdated').eq("2002-07-08 13:00:00"),
        )
        querya_df = pd.DataFrame(query['Items'])

        assert (expected_data_df['BP_Dia'].astype(str) == querya_df['BP_Dia'].astype(str)).all(), "Mismatch in BP_Dia"
        assert (expected_data_df['BP_Sys'].astype(str) == querya_df['BP_Sys'].astype(str)).all(), "Mismatch in BP_Sys"
        assert (expected_data_df['HR'].astype(str) == querya_df['HR'].astype(str)).all(), "Mismatch in HR"
        assert (expected_data_df['RR'].astype(str) == querya_df['RR'].astype(str)).all(), "Mismatch in RR"
        assert (expected_data_df['SpO2'].astype(str) == querya_df['SpO2'].astype(str)).all(), "Mismatch in SpO2"
        assert (expected_data_df['body_temperature'].astype(str) == querya_df['body_temperature'].astype(str)).all(), "Mismatch in body_temperature"
        assert (expected_data_df['weight'].astype(str) == querya_df['weight'].astype(str)).all(), "Mismatch in weight"
        assert (expected_data_df['blood_sugar'].astype(str) == querya_df['blood_sugar'].astype(str)).all(), "Mismatch in blood_sugar"

class TestUpdateCacheDaily:

    @pytest.fixture(autouse=True)
    def setup(self):

        self.sensor_data = [
            {
                "userId": "-2",
                "dateTime": "1999-01-01 00:00:01",
                "RR": 9.0,
                "body_temperature": 35.3,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity":10,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-01 00:00:00",
                "HR": 76.0,
                "SpO2": 93.0,
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-02 01:00:01",
                "body_temperature": 40.2,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity":20,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-02 01:00:00",
                "HR": 23.0,
                "SpO2": 100.0,
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-03 02:00:01",
                "RR": 10.0,
                "body_temperature": 33.2,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity":30,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-03 02:00:00",
                "SpO2": 98.0,
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-04 03:00:01",
                "RR": 8.0,
                "body_temperature": 38.1,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity":40,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-04 03:00:00",
                "HR": 88.0,
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-05 04:00:01",
                "RR": 23.0,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity":50,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-05 04:00:00",
                "HR": 142.0,
                "SpO2": 85.0,
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-06 05:00:01",
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity":60,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-06 05:00:00",
                "sensor_onskin_status": 1,
                "dashboardMode": "HR",
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-07 00:00:00",
                "RR": 9.0,
                "body_temperature": 35.3,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity": 10,
            },
            {
                "userId": "-2",
                "dateTime": "1999-01-07 00:00:01",
                "RR": 9.0,
                "body_temperature": 35.3,
                "signal_quality_status": "Good",
                "sensor_contact_status": "Good",
                "sensor_onskin_status": 1,
                "dashboardMode": "RR",
                "skin_temperature": 33.3,
                "activity": 10,
            },
        ]


        self.manual_data = [
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:45",
                "datetime_server_received": "2001-07-08 13:01:46",
                "data_weight": "67",
                "data_blood_sugar": "5.6",
            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:44",
                "datetime_server_received": "2001-07-08 13:01:45",
                "data_bp_sys": "100",
            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:43",
                "datetime_server_received": "2001-07-08 13:01:44",
                "data_bp_dia": "60",
            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:42",
                "datetime_server_received": "2001-07-08 13:01:43",
                "data_bp_sys": "90",
                "data_hr": "78",
            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:41",
                "datetime_server_received": "2001-07-08 13:01:42",
                "data_spo2": "89",

            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:40",
                "datetime_server_received": "2001-07-08 13:01:41",
                "data_rr": "32",
                "data_spo2": "91",
            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:39",
                "datetime_server_received": "2001-07-08 13:01:40",
                "data_rr": "31",
                "data_body_temp": "36.3",
            },
        ]


        self.bp_device_user_id = "-3"
        pk = f'{self.bp_device_user_id}#bp-device'
        
        self.bp_data = [

            {
                "pk": pk,
                "datetime": "2001-07-08 13:01:44",
                "bp_sys": "100",
                "user_id": self.bp_device_user_id,
            },
            {
                "pk": pk,
                "datetime": "2001-07-08 13:01:43",
                "bp_dia": "60",
                "user_id": self.bp_device_user_id,
            },
            {
                "pk": pk,
                "datetime": "2001-07-08 13:01:42",
                "bp_sys": "90",
                "user_id": self.bp_device_user_id,
            },
        ]

        self.emr_user_id = "-4"
        pk = f'{self.emr_user_id}#emr'
        
        self.emr_data = [

            {
                "pk": pk,
                "datetime": "2002-07-08 13:01:44",
                'bp_sys': 131,
                'bp_dia': 60,
                'rr': 17,
                'hr': 63,
                'spo2': 97,
                'body_temperature': 36.6,
                'weight': 81,
                'blood_sugar': 105,
                "user_id": self.emr_user_id,
            },
            {
                "pk": pk,
                "datetime": "2002-07-08 13:01:43",
                'bp_sys': 113,
                'bp_dia': 64,
                'rr': 16,
                'hr': 99,
                'spo2': 96,
                'body_temperature': 36.6,
                'weight': 92,
                'blood_sugar': 103,
                "user_id": self.emr_user_id,
            },
            {
                "pk": pk,
                "datetime": "2002-07-08 13:01:42",
                'bp_sys': 134,
                'bp_dia': 87,
                'rr': 12,
                'hr': 67,
                'spo2': 96,
                'body_temperature': 36.8,
                'weight': 58,
                'blood_sugar': 126,
                "user_id": self.emr_user_id,
            },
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
            start_date, stop_date = daily_start_stop_timeframe(user_id=data["userId"], time_utc_str=data["dateTime"])
            db_table_metric_daily_cache.delete_item(
            Key={
                'userId': data["userId"], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )


        for data in self.manual_data:

            #delete manual health  data
            db_table_health_input.delete_item(
                Key={
                    "user_id": data["user_id"],
                    "datetime": data["datetime"]
                }
            )

            # delete test record from metric_hourly_cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=data['user_id'], time_utc_str=data['datetime'])
            db_table_metric_daily_cache.delete_item(
            Key={
                'userId': data["user_id"], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )

        for data in self.bp_data:

            db_table_device_readings.delete_item(
                Key={
                    "pk": data["pk"],
                    "datetime": data["datetime"]
                }
            )

            # delete test record from metric_hourly_cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=self.bp_device_user_id, time_utc_str=data['datetime'])
            db_table_metric_daily_cache.delete_item(
            Key={
                'userId': self.bp_device_user_id, 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )

        for data in self.emr_data:

            db_table_device_readings.delete_item(
                Key={
                    "pk": data["pk"],
                    "datetime": data["datetime"]
                }
            )

            # delete test record from metric_hourly_cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=self.emr_user_id, time_utc_str=data['datetime'])
            db_table_metric_daily_cache.delete_item(
            Key={
                'userId': self.emr_user_id, 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )

    def test_update_cache_using_sensor_data_only(self):

        for data in self.sensor_data:

            converted_data = convert_floats_to_decimals(data)

            # Inject dummy data to DB
            table_sensor_data.put_item(Item=converted_data)

            #trigger hourly cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=converted_data['userId'], time_utc_str=converted_data["dateTime"])

            handle_update_daily_cache(
                user_id=converted_data['userId'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        expected_data = [
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-01 00:00:00",
                "RR": "9",
                "HR": "76",
                "SpO2": "93",
                "activity":"10",
                "NEWS":"3",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-02 00:00:00",
                "HR": "23",
                "SpO2": "100",
                "activity":"20",
                "NEWS":"3",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-03 00:00:00",
                "RR": "10",
                "SpO2": "98",
                "activity":"30",
                "NEWS":"1",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-04 00:00:00",
                "RR": "8",
                "HR": "88",
                "activity":"40",
                "NEWS":"3",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-05 00:00:00",
                "RR": "23",
                "HR": "142",
                "SpO2": "85",
                "activity":"50",
                "NEWS":"8",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-06 00:00:00",
                "activity":"60",
                "NEWS":"0",
            },
            {
                "userId": "-2",
                "dateTimeUpdated": "1999-01-07 00:00:00",
                "skin_temperature": "33.3",
                "activity": "10",
                "RR": "9",
                "activity_SD": "0",
                "NEWS": "1",
            }
        ]

        expected_data_df = pd.DataFrame(expected_data)
        expected_data_df["userId"] = expected_data_df["userId"].astype(str)
        user_id = str(expected_data_df["userId"].iloc[0])

        query = db_table_metric_daily_cache.query(
            KeyConditionExpression=Key('userId').eq(user_id) &Key('dateTimeUpdated').between(str('1999-01-01 00:00:00'), str('1999-01-07 00:00:00')),
        )
        querya_df = pd.DataFrame(query['Items'])

        assert (expected_data_df['RR'].astype(str) == querya_df['RR'].astype(str)).all(), "Mismatch in RR"
        assert (expected_data_df['HR'].astype(str) == querya_df['HR'].astype(str)).all(), "Mismatch in HR"
        assert (expected_data_df['SpO2'].astype(str) == querya_df['SpO2'].astype(str)).all(), "Mismatch in SpO2"
        assert (expected_data_df['activity'].astype(str) == querya_df['activity'].astype(str)).all(), "Mismatch in activity"
        assert (expected_data_df['activity_SD'].astype(str) == querya_df['activity_SD'].astype(str)).all(), "Mismatch in activity_SD"

    def test_update_cache_using_health_input_data_only(self):

        for data in self.manual_data:

            converted_data = convert_floats_to_decimals(data)

            # Inject dummy data to DB
            db_table_health_input.put_item(Item=converted_data)

            #trigger hourly cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=converted_data['user_id'], time_utc_str=converted_data['datetime'])
            handle_update_daily_cache(
                user_id=converted_data['user_id'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        expected_data = [
            {
                'userId': '-3',
                'dateTimeUpdated': '2001-07-08 00:00:00',
                'RR': '32',
                'HR': '78',
                'SpO2': '90',
                'body_temperature': '36.3',
                'NEWS': '8',
                'BP_Dia': '60',
                'BP_Sys': '95',
                'weight': '67',
                'blood_sugar': '5.6'
            }
        ]

        expected_data_df = pd.DataFrame(expected_data)
        expected_data_df["userId"] = expected_data_df["userId"].astype(str)
        user_id = str(expected_data_df["userId"].iloc[0])

        query = db_table_metric_daily_cache.query(
            KeyConditionExpression=Key('userId').eq(user_id) &Key('dateTimeUpdated').between(str('2001-07-08 00:00:00'), str('2001-07-08 00:00:00')),
        )
        querya_df = pd.DataFrame(query['Items'])

        assert (expected_data_df['RR'].astype(str) == querya_df['RR'].astype(str)).all(), "Mismatch in RR"
        assert (expected_data_df['HR'].astype(str) == querya_df['HR'].astype(str)).all(), "Mismatch in HR"
        assert (expected_data_df['SpO2'].astype(str) == querya_df['SpO2'].astype(str)).all(), "Mismatch in SpO2"
        assert (expected_data_df['body_temperature'].astype(str) == querya_df['body_temperature'].astype(str)).all(), "Mismatch in body_temperature"
        assert (expected_data_df['NEWS'].astype(str) == querya_df['NEWS'].astype(str)).all(), "Mismatch in NEWS"
        assert (expected_data_df['BP_Dia'].astype(str) == querya_df['BP_Dia'].astype(str)).all(), "Mismatch in BP_Dia"
        assert (expected_data_df['BP_Sys'].astype(str) == querya_df['BP_Sys'].astype(str)).all(), "Mismatch in BP_Sys"
        assert (expected_data_df['weight'].astype(str) == querya_df['weight'].astype(str)).all(), "Mismatch in weight"
        assert (expected_data_df['blood_sugar'].astype(str) == querya_df['blood_sugar'].astype(str)).all(), "Mismatch in blood_sugar"

    def test_update_cache_using_db_device_input(self):

        userid = self.bp_device_user_id

        for data in self.bp_data:

            converted_data = convert_floats_to_decimals(data)

            # Inject dummy data to DB
            db_table_device_readings.put_item(Item=converted_data)

            #trigger hourly cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=userid, time_utc_str=converted_data['datetime'])
            handle_update_daily_cache(
                user_id=userid,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


        expected_data = [
            {
                'userId': '-3',
                'dateTimeUpdated': '2001-07-08 00:00:00',
                'BP_Dia': '60',
                'BP_Sys': '95',
            }
        ]

        expected_data_df = pd.DataFrame(expected_data)
        expected_data_df["userId"] = expected_data_df["userId"].astype(str)
        user_id = str(expected_data_df["userId"].iloc[0])

        query = db_table_metric_daily_cache.query(
            KeyConditionExpression=Key('userId').eq(user_id) &Key('dateTimeUpdated').between(str('2001-07-08 00:00:00'), str('2001-07-08 23:00:00')),
        )
        querya_df = pd.DataFrame(query['Items'])


        assert (expected_data_df['BP_Dia'].astype(str) == querya_df['BP_Dia'].astype(str)).all(), "Mismatch in BP_Dia"
        assert (expected_data_df['BP_Sys'].astype(str) == querya_df['BP_Sys'].astype(str)).all(), "Mismatch in BP_Sys"

    def test_update_cache_using_emr_input(self):

        userid = self.emr_user_id

        for data in self.emr_data:

            converted_data = convert_floats_to_decimals(data)

            # Inject dummy data to DB
            db_table_device_readings.put_item(Item=converted_data)

            #trigger hourly cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=userid, time_utc_str=converted_data['datetime'])
            handle_update_daily_cache(
                user_id=userid,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


        expected_data = [
            {
                'userId': '-4',
                'dateTimeUpdated': '2002-07-08 00:00:00',
                'BP_Dia': '64',
                'BP_Sys': '131',
                'RR': '16',
                'HR': '67',
                'SpO2': '96',
                'body_temperature': '36.6',
                'weight': '81',
                'blood_sugar': '105'
            }
        ]

        expected_data_df = pd.DataFrame(expected_data)
        expected_data_df["userId"] = expected_data_df["userId"].astype(str)
        user_id = str(expected_data_df["userId"].iloc[0])

        query = db_table_metric_daily_cache.query(
            KeyConditionExpression=Key('userId').eq(user_id) &Key('dateTimeUpdated').between(str('2002-07-08 00:00:00'), str('2002-07-08 23:00:00')),
        )
        querya_df = pd.DataFrame(query['Items'])

        assert (expected_data_df['BP_Dia'].astype(str) == querya_df['BP_Dia'].astype(str)).all(), "Mismatch in BP_Dia"
        assert (expected_data_df['BP_Sys'].astype(str) == querya_df['BP_Sys'].astype(str)).all(), "Mismatch in BP_Sys"
        assert (expected_data_df['HR'].astype(str) == querya_df['HR'].astype(str)).all(), "Mismatch in HR"
        assert (expected_data_df['RR'].astype(str) == querya_df['RR'].astype(str)).all(), "Mismatch in RR"
        assert (expected_data_df['SpO2'].astype(str) == querya_df['SpO2'].astype(str)).all(), "Mismatch in SpO2"
        assert (expected_data_df['body_temperature'].astype(str) == querya_df['body_temperature'].astype(str)).all(), "Mismatch in body_temperature"
        assert (expected_data_df['weight'].astype(str) == querya_df['weight'].astype(str)).all(), "Mismatch in weight"
        assert (expected_data_df['blood_sugar'].astype(str) == querya_df['blood_sugar'].astype(str)).all(), "Mismatch in blood_sugar"



class TestHandleQueryDaily:

    def test_valid_chest_data(self):
        """
        Test daily trends for this Pull Request: https://github.com/Respiree/rpm_data_processing_backend/pull/236

        Expected
        - remove BAD skin contact
        - remove POOR signal quality
        """

        # read raw samples
        test_data = pd.read_csv(StringIO(test_case_5_input))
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
            start_date, stop_date = daily_start_stop_timeframe(user_id=row['userId'], time_utc_str=row["dateTime"])

            handle_update_daily_cache(
                user_id=row['userId'],
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        # read expected output
        expected_data = pd.read_csv(StringIO(test_case_5_output))
        expected_data = expected_data.sort_values("dateTime")


        event = {
            "params": {
                "querystring": {
                    "id": "-2",
                    "start_datetime": "2023-02-17T00:00:00",
                    "stop_datetime": "2023-02-24T00:00:00",
                    "resolution": "daily",
                    "utc_offset": "+00:00",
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
            response[user_id]["metrics"]["listdate"] == expected_data["dateTime"]
        ).all(), "mismatched date and time"

        # delete records from DB
        for index, row in test_data.iterrows():
            key = {
                "userId": row["userId"],
                "dateTime": row["dateTime"]
            }
            table_sensor_data.delete_item(Key=key)


            # delete test record from metric_hourly_cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=row['userId'], time_utc_str=row["dateTime"])
            db_table_metric_daily_cache.delete_item(
            Key={
                'userId': row["userId"], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )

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
        test_data = pd.read_csv(StringIO(test_case_6_input))
        test_data = test_data.sort_values("dateTime")

        # read expected output csv
        expected_data = pd.read_csv(StringIO(test_case_6_output))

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

        event = {
            "params": {
                "querystring": {
                    "id": "-2",
                    "start_datetime": "2000-01-01T00:00:00",
                    "stop_datetime": "2000-01-07T06:59:59",
                    "resolution": "daily",
                    "utc_offset": "+00:00",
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
            db_table_metric_daily_cache.delete_item(
                Key={
                    "userId": temp_record["userId"].values[0],
                    "dateTimeUpdated": start_date.strftime("%Y-%m-%d %H:%M:%S"),
                }
            )



if __name__=="__main__":
    TestUpdateCacheHourly().test_update_cache_using_sensor_data_only()
    TestUpdateCacheHourly().test_update_cache_using_health_input_data_only()
    TestUpdateCacheHourly().test_update_cache_using_db_device_input()
    TestUpdateCacheHourly().test_update_cache_using_emr_input()
    TestUpdateCacheDaily().test_update_cache_using_sensor_data_only()
    TestUpdateCacheDaily().test_update_cache_using_health_input_data_only()
    TestUpdateCacheDaily().test_update_cache_using_db_device_input()
    TestUpdateCacheDaily().test_update_cache_using_emr_input()