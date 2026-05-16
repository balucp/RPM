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
    delete_record_from_table,
    read_csv_data,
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

db_table_metric_cache = boto3.resource('dynamodb').Table(table_metric_cache)
db_table_metric_hourly_cache = boto3.resource('dynamodb').Table(table_metric_hourly_cache)
db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
table_sensor_data = boto3.resource("dynamodb").Table(table_data)

class TestUpdateCacheHourly:

    @pytest.fixture(autouse=True)
    def setup(self):

        yield

        # teardown code

        # read sample csv data
        test_data = read_csv_data(os.path.join("test_data_lib_update_cache_incremental", "test_case_01.csv"))
        test_data["userId"] = test_data["userId"].astype(str)

        # delete records from DB
        for i in range(len(test_data)):
            temp_record = test_data.loc[test_data["sample_number"] == i + 1]

            # delete test record from sensor data
            delete_record_from_table(
                table=table_sensor_data,
                user_id=temp_record["userId"].values[0],
                date_time=temp_record["dateTime"].values[0],
            )

            # delete test record from metric_hourly_cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=temp_record["userId"].values[0], time_utc_str=temp_record["dateTime"].values[0])
            db_table_metric_hourly_cache.delete_item(
            Key={
                'userId': temp_record["userId"].values[0], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )

        # read sample csv data
        test_data = read_csv_data(os.path.join("test_data_lib_update_cache_incremental", "test_case_02.csv"))
        test_data["user_id"] = test_data["user_id"].astype(str)
        user_id = test_data["user_id"].iloc[0]
        test_data = test_data.dropna(axis=1, how="all")
        rows_as_dict = test_data.to_dict(orient="records")

        for temp_record in rows_as_dict:

            #delete manual health  data
            db_table_health_input.delete_item(
                Key={
                    "user_id": temp_record["user_id"],
                    "datetime": temp_record["datetime"]
                }
            )

            # delete test record from metric_hourly_cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=temp_record['user_id'], time_utc_str=temp_record['datetime'])
            db_table_metric_hourly_cache.delete_item(
            Key={
                'userId': temp_record["user_id"], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )


    def __assert_output(self, file_name):

        expected_data = read_csv_data(os.path.join("test_data_lib_update_cache_incremental", file_name))
        db_table_cache = db_table_metric_hourly_cache

        expected_data["userId"] = expected_data["userId"].astype(str)

        expected_data = expected_data.dropna(axis=1, how="all")

        rows_as_dict = expected_data.to_dict(orient="records")

        for row in rows_as_dict:
            cleaned_data = {k: v for k, v in row.items() if pd.notna(v)}

            query = db_table_cache.query(
                KeyConditionExpression=Key('userId').eq(cleaned_data['userId']) & Key('dateTimeUpdated').eq(cleaned_data['dateTimeUpdated']),
            )

            actual_data = query['Items'][0]

            for key,val in cleaned_data.items():
                if key not in ['userId','dateTimeUpdated']:
                    assert Decimal(str(cleaned_data[key])) == actual_data[key], f"Assertion failed {key}: {cleaned_data[key]} != {actual_data[key]}"

    def test_update_cache_using_sensor_data_only(self):

        # read sample csv data
        test_data = read_csv_data(os.path.join("test_data_lib_update_cache_incremental", "test_case_01.csv"))
        test_data["userId"] = test_data["userId"].astype(str)
        user_id = test_data["userId"].iloc[0]

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        for i in range(len(test_data)):

            # Inject dummy data to DB
            upload_record_to_dynamodb(test_data, i + 1, table_sensor_data)

            #trigger hourly cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=user_id, time_utc_str=test_data.iloc[i]["dateTime"])

            handle_update_hourly_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        self.__assert_output('expected_output_case_01_hourly.csv')


    def test_update_cache_using_health_input_data_only(self):

        # read sample csv data
        test_data = read_csv_data(os.path.join("test_data_lib_update_cache_incremental", "test_case_02.csv"))
        test_data["user_id"] = test_data["user_id"].astype(str)
        user_id = test_data["user_id"].iloc[0]
        test_data = test_data.dropna(axis=1, how="all")

        # convert df to dict
        rows_as_dict = test_data.to_dict(orient="records")
        for item in rows_as_dict:
            # Inject dummy data to DB
            cleaned_data = {k: v for k, v in item.items() if pd.notna(v)}
            dict_data = convert_floats_to_decimals(cleaned_data)
            db_table_health_input.put_item(Item=dict_data)

            #trigger hourly cache
            start_date, stop_date = hourly_start_stop_timeframe(user_id=dict_data['user_id'], time_utc_str=dict_data['datetime'])
            handle_update_hourly_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


        self.__assert_output('expected_output_case_02_hourly.csv')

class TestUpdateCacheDaily:

    @pytest.fixture(autouse=True)
    def setup(self):

        yield

        # teardown code

        # read sample csv data
        test_data = read_csv_data(os.path.join("test_data_lib_update_cache_incremental", "test_case_01.csv"))
        test_data["userId"] = test_data["userId"].astype(str)

        # delete records from DB
        for i in range(len(test_data)):
            temp_record = test_data.loc[test_data["sample_number"] == i + 1]

            # delete test record from sensor data
            delete_record_from_table(
                table=table_sensor_data,
                user_id=temp_record["userId"].values[0],
                date_time=temp_record["dateTime"].values[0],
            )

            # delete test record from metric_hourly_cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=temp_record["userId"].values[0], time_utc_str=temp_record["dateTime"].values[0])
            db_table_metric_hourly_cache.delete_item(
            Key={
                'userId': temp_record["userId"].values[0], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )

        # read sample csv data
        test_data = read_csv_data(os.path.join("test_data_lib_update_cache_incremental", "test_case_02.csv"))
        test_data["user_id"] = test_data["user_id"].astype(str)
        user_id = test_data["user_id"].iloc[0]
        test_data = test_data.dropna(axis=1, how="all")
        rows_as_dict = test_data.to_dict(orient="records")

        for temp_record in rows_as_dict:

            #delete manual health  data
            db_table_health_input.delete_item(
                Key={
                    "user_id": temp_record["user_id"],
                    "datetime": temp_record["datetime"]
                }
            )

            # delete test record from metric_hourly_cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=temp_record['user_id'], time_utc_str=temp_record['datetime'])
            db_table_metric_hourly_cache.delete_item(
            Key={
                'userId': temp_record["user_id"], 
                'dateTimeUpdated':start_date.strftime('%Y-%m-%d %H:%M:%S')
            }
            )


    def __assert_output(self, file_name):

        expected_data = read_csv_data(os.path.join("test_data_lib_update_cache_incremental", file_name))
        db_table_cache = db_table_metric_cache

        expected_data["userId"] = expected_data["userId"].astype(str)

        expected_data = expected_data.dropna(axis=1, how="all")

        rows_as_dict = expected_data.to_dict(orient="records")

        for row in rows_as_dict:
            cleaned_data = {k: v for k, v in row.items() if pd.notna(v)}

            query = db_table_cache.query(
                KeyConditionExpression=Key('userId').eq(cleaned_data['userId']) & Key('dateTimeUpdated').eq(cleaned_data['dateTimeUpdated']),
            )

            actual_data = query['Items'][0]

            for key,val in cleaned_data.items():
                if key not in ['userId','dateTimeUpdated']:
                    assert Decimal(str(cleaned_data[key])) == actual_data[key], f"Assertion failed {key}: {cleaned_data[key]} != {actual_data[key]}"

    def test_update_cache_using_sensor_data_only(self):

        # read sample csv data
        test_data = read_csv_data(os.path.join("test_data_lib_update_cache_incremental", "test_case_01.csv"))
        test_data["userId"] = test_data["userId"].astype(str)
        user_id = test_data["userId"].iloc[0]

        table_sensor_data = boto3.resource("dynamodb").Table(table_data)

        for i in range(len(test_data)):

            # Inject dummy data to DB
            upload_record_to_dynamodb(test_data, i + 1, table_sensor_data)

            #trigger hourly cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=user_id, time_utc_str=test_data.iloc[i]["dateTime"])

            handle_update_daily_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )

        self.__assert_output('expected_output_case_01_daily.csv')


    def test_update_cache_using_health_input_data_only(self):

        # read sample csv data
        test_data = read_csv_data(os.path.join("test_data_lib_update_cache_incremental", "test_case_02.csv"))
        test_data["user_id"] = test_data["user_id"].astype(str)
        user_id = test_data["user_id"].iloc[0]
        test_data = test_data.dropna(axis=1, how="all")

        # convert df to dict
        rows_as_dict = test_data.to_dict(orient="records")
        for item in rows_as_dict:
            # Inject dummy data to DB
            cleaned_data = {k: v for k, v in item.items() if pd.notna(v)}
            dict_data = convert_floats_to_decimals(cleaned_data)
            db_table_health_input.put_item(Item=dict_data)

            #trigger hourly cache
            start_date, stop_date = daily_start_stop_timeframe(user_id=dict_data['user_id'], time_utc_str=dict_data['datetime'])
            handle_update_daily_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
            )


        self.__assert_output('expected_output_case_02_daily.csv')

