import boto3
from boto3.dynamodb.conditions import Key, Attr
from botocore.exceptions import ClientError
import pytest
import os
import pandas as pd
import sys
from pathlib import Path
from decimal import Decimal
import numpy as np
import logging

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions import lib_settings as settings
from all_functions import lib_update_metric_cache
from all_functions import main_metrics_calculation
from all_functions.lib_common import writeToS3
from tests.unit.utils import (
    InitContext,
    delete_s3object,
    write_data_to_s3,
    delete_record_from_table,
)


# %%
db_table_data = boto3.resource("dynamodb").Table(settings.table_data)
db_table_spot_cache = boto3.resource("dynamodb").Table(settings.table_spot_cache)
db_table_metric_minutes_cache = boto3.resource("dynamodb").Table(
    settings.table_metric_minutes_cache
)
db_table_metric_daily_cache = boto3.resource("dynamodb").Table(settings.table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource('dynamodb').Table(settings.table_metric_hourly_cache)
bucket_name = settings.bucket_name

# %% functions


def read_csv_data(filename):
    try:
        dir_file = os.path.join(
            ".", "tests", "unit", "test_data", "test_data_main_metrics_calculation"
        )
        path_to_file = os.path.join(dir_file, filename)
        df = pd.read_csv(path_to_file)
    except:
        dir_file = os.path.join(".", "test_data", "test_data_main_metrics_calculation")
        path_to_file = os.path.join(dir_file, filename)
        df = pd.read_csv(path_to_file)
    return df, dir_file


def query_dynamodb(
    table_name,
    user_id,
    date_time=None,
    dbPrimaryKey=settings.db_primary_key,
    dbSortKey=settings.db_sort_key,
):
    dynamodb = boto3.resource("dynamodb")
    table = dynamodb.Table(table_name)

    if date_time == None:
        queryResponse = table.query(
            KeyConditionExpression=Key(dbPrimaryKey).eq(str(user_id)),
            ScanIndexForward=True,
        )
    else:
        queryResponse = table.query(
            KeyConditionExpression=Key(dbPrimaryKey).eq(user_id)
            & Key(dbSortKey).eq(date_time)
        )

    item = queryResponse["Items"][0]
    return item


def convert_data_format(dict_data, decimal_place=2):
    new_dict = dict_data.copy()

    new_dict["userId"] = str(dict_data["userId"])
    new_dict["packetNumber"] = str(dict_data["packetNumber"])
    new_dict["totalPacket"] = int(dict_data["totalPacket"])

    # if new_dict['dashboardMode']=='RR':
    new_dict["skin_temperature"] = Decimal(
        "{:.{}f}".format(dict_data["skin_temperature"], decimal_place)
    )
    new_dict["body_temperature"] = Decimal(
        "{:.{}f}".format(dict_data["body_temperature"], decimal_place)
    )
    new_dict["expected_recordServerReceived"] = Decimal(
        "{:.{}f}".format(dict_data["expected_recordServerReceived"], decimal_place)
    )

    try:
        new_dict["expected_skin_contact_chest"] = Decimal(
            "{:.{}f}".format(dict_data["expected_skin_contact_chest"], decimal_place)
        )
        new_dict["expected_skin_contact"] = Decimal(
            "{:.{}f}".format(dict_data["expected_skin_contact"], decimal_place)
        )
    except Exception as e:
        logging.error(
            f"column `expected_recordServerReceived` is not available. Exception: {e}"
        )
        pass

    return new_dict


def read_txt(filename):
    data = []
    with open(filename, "r") as f:
        for line in f:
            try:
                line = line.replace("\n", "")
                line = line.split(",")
                line = [float(line[i]) for i in range(len(line))]

                temp_ine = line

                data.append(temp_ine)
            except:
                print("ERROR", line)
                pass
    data = np.array(data)
    return data


def read_data_and_save_to_S3(file_path, path_raw_data, bucket_name):

    file_rawdata = file_path.split("/")[-1]

    data = read_txt(os.path.join(path_raw_data, file_rawdata))

    # save to s3. upon uploading data to S3, it will trigger the AWS lambda function if save to ./raw_data/{id}/{filename}
    writeToS3(data, bucket_name, file_path, file_rawdata)

    return


# def delete_record_from_table(
#     table_name, userID, dateTime=None, sort_key=settings.db_sort_key
# ):
#     table = boto3.resource("dynamodb").Table(table_name)

#     if dateTime == None:
#         table.delete_item(
#             Key={
#                 settings.db_primary_key: userID,
#             }
#         )
#     else:
#         table.delete_item(
#             Key={
#                 settings.db_primary_key: userID,
#                 sort_key: dateTime,
#             }
#         )
#     return


def run_calculation_process(
    record_input, path_raw_data, table_name=settings.table_data
):

    # convert df to dict
    dict_data = record_input.to_dict("records")[0]

    # convert data format
    dict_data = convert_data_format(dict_data)

    # add record to cache table
    table = boto3.resource("dynamodb").Table(table_name)
    table.put_item(Item=dict_data)

    # read record from table
    temp_item = query_dynamodb(table_name, dict_data["userId"])

    filepath = temp_item["filepath"]
    bucket_name = temp_item["bucket"]

    # read raw data and save to S3
    read_data_and_save_to_S3(filepath, path_raw_data, bucket_name)

    # run function
    event = {
        "Records": [
            {"s3": {"bucket": {"name": bucket_name}, "object": {"key": filepath}}}
        ]
    }

    main_metrics_calculation.lambda_handler(event, InitContext())
    item = query_dynamodb(settings.table_data, str(temp_item["userId"]))
    return item


def run_test_metrics_calculation_1(record_input, path_to_raw_data):

    item = run_calculation_process(record_input, path_to_raw_data)

    current_file = record_input["filename"].values[0]

    expected_dateTime = record_input["expected_dateTime"].values[0]
    expected_recordServerReceived = record_input[
        "expected_recordServerReceived"
    ].values[0]
    expected_dateTimeServerReceived = record_input[
        "expected_dateTimeServerReceived"
    ].values[0]
    expected_is_data_length_too_short = record_input[
        "expected_is_data_length_too_short"
    ].values[0]

    item["recordServerReceived"] = int(item["recordServerReceived"])
    item["debug_data_length_too_short"]["is_shorter_than_threshold"] = int(
        item["debug_data_length_too_short"]["is_shorter_than_threshold"]
    )

    # assert
    assert (
        item["dateTime"] == expected_dateTime
    ), f"incorrect dateTime in file {current_file}"
    assert (
        item["recordServerReceived"] == expected_recordServerReceived
    ), f"incorrect number of records in file {current_file}"
    assert (
        item["dateTimeServerReceived"] == expected_dateTimeServerReceived
    ), f"incorrect dateTimeServerReceived in file {current_file}"
    assert (
        item["debug_data_length_too_short"]["is_shorter_than_threshold"]
        == expected_is_data_length_too_short
    ), f"incorrect is_shorter_than_threshold in file {current_file}"

    # check if SD is availablea
    if item["dashboardMode"] == "RR":
        assert item.get("RR_sd") != None, f"RR_sd is missing in {current_file}"
        assert (
            item.get("HR_sd") == None
        ), f"HR_sd is not supposed to be computed in {current_file}"
        assert (
            item.get("SpO2_sd") == None
        ), f"SpO2_sd is not supposed to be computed in {current_file}"
    elif item["dashboardMode"] == "HR":
        assert (
            item.get("RR_sd") == None
        ), f"RR_sd is not supposed to be computed in {current_file}"
        assert item.get("HR_sd") != None, f"HR_sd is missing in {current_file}"
        assert "SpO2_sd" in item.keys(), f"SpO2_sd is missing in {current_file}"
    else:
        raise ValueError(f"dashboardMode is incorrect in {current_file}")

    # check if hr_chest is in the item
    assert "hr_chest" in item.keys(), "variable 'hr_chest' is missing"

    # delete item
    delete_record_from_table(
        db_table_data, item["userId"], item["dateTime"]
    )  # delete test record
    delete_record_from_table(
        db_table_spot_cache,
        item["userId"],
        item["dateTimeServerReceived"],
        sort_key="dateTimeServerReceived",
    )  # delete test record
    delete_record_from_table(
        db_table_metric_minutes_cache, item["userId"]
    )

    # delete data in  hourly  cache table
    hourly_cache_queryset = db_table_metric_hourly_cache.query(
        KeyConditionExpression=Key('userId').eq(item["userId"])
    )
    for data in hourly_cache_queryset['Items']:
        key = {
            "userId": data['userId'],
            "dateTimeUpdated": data['dateTimeUpdated']
        }
        db_table_metric_hourly_cache.delete_item(Key=key)

    # delete data in  daily  cache table
    daily_cache_queryset = db_table_metric_daily_cache.query(
        KeyConditionExpression=Key('userId').eq(item["userId"])
    )
    for data in daily_cache_queryset['Items']:
        key = {
            "userId": data['userId'],
            "dateTimeUpdated": data['dateTimeUpdated']
        }
        db_table_metric_daily_cache.delete_item(Key=key)

    # delete test record
    delete_s3object(item["bucket"], item["filepath"])


def run_test_metrics_calculation_2(record_input, path_to_raw_data):
    current_file = record_input["filename"].values[0]

    item = run_calculation_process(record_input, path_to_raw_data)
    item_spot_cache = query_dynamodb(
        settings.table_spot_cache,
        item["userId"],
        date_time=item["dateTimeServerReceived"],
        dbSortKey="dateTimeServerReceived",
    )
    item_list_minute_cache = query_dynamodb(
        settings.table_metric_minutes_cache, item["userId"]
    )

    expected_userId = record_input["userId"].values[0]
    expected_skin_temperature = record_input["skin_temperature"].values[0]
    expected_battery = record_input["battery"].values[0]
    expected_dateTime = record_input["expected_dateTime"].values[0]
    expected_dateTimeServerReceived = record_input[
        "expected_dateTimeServerReceived"
    ].values[0]
    expected_skin_contact_chest = record_input["expected_skin_contact_chest"].values[0]
    expected_skin_contact = record_input["expected_skin_contact"].values[0]
    expected_last_sync_chest = record_input["expected_last_sync_chest"].values[0]
    expected_dateTime_chest = record_input["expected_dateTime_chest"].values[0]

    item["battery"] = int(item["battery"])
    item_spot_cache["battery"] = int(item_spot_cache["battery"])
    item_list_minute_cache["battery_chest"] = int(
        item_list_minute_cache["battery_chest"]
    )

    if "skin_contact_chest" in item_list_minute_cache:
        item_list_minute_cache["skin_contact_chest"] = int(
            item_list_minute_cache["skin_contact_chest"]
        )

    if "skin_contact" in item_list_minute_cache:
        item_list_minute_cache["skin_contact"] = int(item_list_minute_cache["skin_contact"])

    item["skin_temperature"] = float(item["skin_temperature"])
    item_spot_cache["skin_temperature"] = float(item_spot_cache["skin_temperature"])

    expected_userId = str(expected_userId)

    # assert sensor data master table
    assert (
        item["userId"] == expected_userId
    ), f"incorrect userId. This must be userId. error in file {current_file}"
    assert (
        item["dateTime"] == expected_dateTime
    ), f"incorrect dateTime in file {current_file}"
    assert (
        item["dateTimeServerReceived"] == expected_dateTimeServerReceived
    ), f"incorrect dateTimeServerReceived in file {current_file}"
    assert (
        item["skin_temperature"] == expected_skin_temperature
    ), f"incorrect skin_temperature in file {current_file}"
    assert (
        item["battery"] == expected_battery
    ), f"incorrect battery in file {current_file}"

    # assert sensor data spot cache table
    assert (
        item_spot_cache["userId"] == expected_userId
    ), f"incorrect userId. This must be userId. error in file {current_file}"
    assert (
        item_spot_cache["dateTime"] == expected_dateTime
    ), f"incorrect dateTime in file {current_file}"
    assert (
        item_spot_cache["dateTimeServerReceived"] == expected_dateTimeServerReceived
    ), f"incorrect dateTimeServerReceived in file {current_file}"
    assert (
        item_spot_cache["skin_temperature"] == expected_skin_temperature
    ), f"incorrect skin_temperature in file {current_file}"
    assert (
        item_spot_cache["battery"] == expected_battery
    ), f"incorrect battery in file {current_file}"

    # assert sensor list-minutes cache table
    assert (
        item_list_minute_cache["battery_chest"] == expected_battery
    ), f"incorrect battery in file {current_file}"
    assert (
        item_list_minute_cache["last_sync_chest"] == expected_last_sync_chest
    ), f"incorrect last_sync_chest in file {current_file}"
    assert (
        item_list_minute_cache["dateTime_chest"] == expected_dateTime_chest
    ), f"incorrect dateTime_chest in file {current_file}"
    assert (
        item_list_minute_cache.get("dateTime_latest_valid_chest") == None
    ), f"incorrect dateTime_latest_valid_chest in file {current_file}"  # should this be updated if RR is invalid

    if "skin_contact_chest" in item_list_minute_cache:
        assert (
            item_list_minute_cache["skin_contact_chest"] == expected_skin_contact_chest
        ), f"incorrect skin_contact_chest in file {current_file}"

    if "skin_contact" in item_list_minute_cache:
        assert (
            item_list_minute_cache["skin_contact"] == expected_skin_contact
        ), f"incorrect skin_contact in file {current_file}"
    # delete item in sensor data masters
    # delete item in sensor data spot cache table
    # delete item sensor list-minutes cache table
    # delete s3 object
    delete_record_from_table(
        db_table_data, item["userId"], item["dateTime"]
    )  # delete test record
    delete_record_from_table(
        db_table_spot_cache,
        item["userId"],
        item["dateTimeServerReceived"],
        sort_key="dateTimeServerReceived",
    )  # delete test record
    delete_record_from_table(
        db_table_metric_minutes_cache, item["userId"]
    )

    # delete data in  hourly  cache table
    hourly_cache_queryset = db_table_metric_hourly_cache.query(
        KeyConditionExpression=Key('userId').eq(item["userId"])
    )
    for data in hourly_cache_queryset['Items']:
        key = {
            "userId": data['userId'],
            "dateTimeUpdated": data['dateTimeUpdated']
        }
        db_table_metric_hourly_cache.delete_item(Key=key)

    # delete data in  daily  cache table
    daily_cache_queryset = db_table_metric_daily_cache.query(
        KeyConditionExpression=Key('userId').eq(item["userId"])
    )
    for data in daily_cache_queryset['Items']:
        key = {
            "userId": data['userId'],
            "dateTimeUpdated": data['dateTimeUpdated']
        }
        db_table_metric_daily_cache.delete_item(Key=key)

    # delete test record
    delete_s3object(item["bucket"], item["filepath"])


def run_test_metrics_calculation_3(record_input, path_to_raw_data):
    """same as run_test_metrics_calculation_1(), but checking if key signal_quality_status exists"""

    item = run_calculation_process(record_input, path_to_raw_data)

    current_file = record_input["filename"].values[0]

    expected_dateTime = record_input["expected_dateTime"].values[0]
    expected_recordServerReceived = record_input[
        "expected_recordServerReceived"
    ].values[0]
    expected_dateTimeServerReceived = record_input[
        "expected_dateTimeServerReceived"
    ].values[0]

    item["recordServerReceived"] = int(item["recordServerReceived"])

    # assert
    assert (
        item["dateTime"] == expected_dateTime
    ), f"incorrect dateTime in file {current_file}"
    assert (
        item["recordServerReceived"] == expected_recordServerReceived
    ), f"incorrect number of records in file {current_file}"
    assert (
        item["dateTimeServerReceived"] == expected_dateTimeServerReceived
    ), f"incorrect dateTimeServerReceived in file {current_file}"
    assert (
        item.get("signal_quality_status") is not None
    ), f"signal_quality_status is not available after processing file {current_file}"

    # delete item
    delete_record_from_table(
        db_table_data, item["userId"], item["dateTime"]
    )  # delete test record
    delete_record_from_table(
        db_table_spot_cache,
        item["userId"],
        item["dateTimeServerReceived"],
        sort_key="dateTimeServerReceived",
    )  # delete test record
    delete_record_from_table(
        db_table_metric_minutes_cache, item["userId"]
    )

    # delete data in  hourly  cache table
    hourly_cache_queryset = db_table_metric_hourly_cache.query(
        KeyConditionExpression=Key('userId').eq(item["userId"])
    )
    for data in hourly_cache_queryset['Items']:
        key = {
            "userId": data['userId'],
            "dateTimeUpdated": data['dateTimeUpdated']
        }
        db_table_metric_hourly_cache.delete_item(Key=key)

    # delete data in  daily  cache table
    daily_cache_queryset = db_table_metric_daily_cache.query(
        KeyConditionExpression=Key('userId').eq(item["userId"])
    )
    for data in daily_cache_queryset['Items']:
        key = {
            "userId": data['userId'],
            "dateTimeUpdated": data['dateTimeUpdated']
        }
        db_table_metric_daily_cache.delete_item(Key=key)

    # delete test record
    delete_s3object(item["bucket"], item["filepath"])


def run_test_metrics_calculation_4(record_input, path_to_raw_data):

    item = run_calculation_process(record_input, path_to_raw_data)

    current_file = record_input["filename"].values[0]

    expected_dateTime = record_input["expected_dateTime"].values[0]
    expected_recordServerReceived = record_input[
        "expected_recordServerReceived"
    ].values[0]
    expected_dateTimeServerReceived = record_input[
        "expected_dateTimeServerReceived"
    ].values[0]
    expected_is_data_length_too_short = record_input[
        "expected_is_data_length_too_short"
    ].values[0]

    item["recordServerReceived"] = int(item["recordServerReceived"])
    item["debug_data_length_too_short"]["is_shorter_than_threshold"] = int(
        item["debug_data_length_too_short"]["is_shorter_than_threshold"]
    )

    # assert
    assert (
        item["dateTime"] == expected_dateTime
    ), f"incorrect dateTime in file {current_file}"
    assert (
        item["recordServerReceived"] == expected_recordServerReceived
    ), f"incorrect number of records in file {current_file}"
    assert (
        item["dateTimeServerReceived"] == expected_dateTimeServerReceived
    ), f"incorrect dateTimeServerReceived in file {current_file}"
    assert (
        item["debug_data_length_too_short"]["is_shorter_than_threshold"]
        == expected_is_data_length_too_short
    ), f"incorrect is_shorter_than_threshold in file {current_file}"
    assert (
        int(item["sensor_onskin_status"])
        == record_input["expected_sensor_onskin_status"].values[0]
    ), f"incorrect sensor_onskin_status in file {current_file}"

    # check if SD is availablea
    if item["dashboardMode"] == "RR":
        assert item.get("RR_sd") != None, f"RR_sd is missing in {current_file}"
        assert (
            item.get("HR_sd") == None
        ), f"HR_sd is not supposed to be computed in {current_file}"
        assert (
            item.get("SpO2_sd") == None
        ), f"SpO2_sd is not supposed to be computed in {current_file}"
    elif item["dashboardMode"] == "HR":
        assert (
            item.get("RR_sd") == None
        ), f"RR_sd is not supposed to be computed in {current_file}"
        assert item.get("HR_sd") != None, f"HR_sd is missing in {current_file}"
        assert item.get("SpO2_sd") != None, f"SpO2_sd is missing in {current_file}"
    else:
        raise ValueError(f"dashboardMode is incorrect in {current_file}")

    # check if hr_chest is in the item
    assert "hr_chest" in item.keys(), "variable 'hr_chest' is missing"

    # delete item
    delete_record_from_table(
        db_table_data, item["userId"], item["dateTime"]
    )  # delete test record
    delete_record_from_table(
        db_table_spot_cache,
        item["userId"],
        item["dateTimeServerReceived"],
        sort_key="dateTimeServerReceived",
    )  # delete test record
    delete_record_from_table(
        db_table_metric_minutes_cache, item["userId"]
    )

    # delete data in  hourly  cache table
    hourly_cache_queryset = db_table_metric_hourly_cache.query(
        KeyConditionExpression=Key('userId').eq(item["userId"])
    )
    for data in hourly_cache_queryset['Items']:
        key = {
            "userId": data['userId'],
            "dateTimeUpdated": data['dateTimeUpdated']
        }
        db_table_metric_hourly_cache.delete_item(Key=key)

    # delete data in  daily  cache table
    daily_cache_queryset = db_table_metric_daily_cache.query(
        KeyConditionExpression=Key('userId').eq(item["userId"])
    )
    for data in daily_cache_queryset['Items']:
        key = {
            "userId": data['userId'],
            "dateTimeUpdated": data['dateTimeUpdated']
        }
        db_table_metric_daily_cache.delete_item(Key=key)

    # delete test record
    delete_s3object(item["bucket"], item["filepath"])


# %% Test function metric calculation


def test_metric_calculation_case_1():
    """test metrics calculation"""

    # init
    folder_raw_data = "raw_data_test_metric_calculation_case_1"
    csv_fname = "test_metric_calculation_case_1.csv"

    df_test_case, dir_file = read_csv_data(csv_fname)
    path_to_raw_data = os.path.join(dir_file, folder_raw_data)

    for i in range(1, len(df_test_case) + 1):

        current_row = df_test_case.loc[df_test_case["sample_number"] == i]

        skip_this_data = True if current_row["skip"].values[0] == 1 else False

        if skip_this_data:
            print(f"[test_metric_calculation_case_1] skip processing sample_number {i}")
        else:
            run_test_metrics_calculation_1(current_row, path_to_raw_data)


def test_metric_calculation_case_2():
    """
    test different data length (https://github.com/Respiree/rpm_data_processing_backend/issues/263)
    """
    # init
    folder_raw_data = "raw_data_test_metric_calculation_case_2"
    csv_fname = "test_metric_calculation_case_2.csv"

    df_test_case, dir_file = read_csv_data(csv_fname)
    path_to_raw_data = os.path.join(dir_file, folder_raw_data)

    for i in range(1, len(df_test_case) + 1):

        current_row = df_test_case.loc[df_test_case["sample_number"] == i]

        skip_this_data = True if current_row["skip"].values[0] == 1 else False

        if skip_this_data:
            print(f"[test_metric_calculation_case_1] skip processing sample_number {i}")
        else:
            run_test_metrics_calculation_1(current_row, path_to_raw_data)


def test_metric_calculation_case_3():
    """
    https://github.com/Respiree/Respiree_data-processing-AWS-backend/issues/115
    - chest data length is not enough to compute RR, assign NaN
    """

    # init
    folder_raw_data = "raw_data_test_metric_calculation_case_3"
    csv_fname = "test_metric_calculation_case_3.csv"

    df_test_case, dir_file = read_csv_data(csv_fname)
    path_to_raw_data = os.path.join(dir_file, folder_raw_data)

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]
        run_test_metrics_calculation_2(current_row, path_to_raw_data)


def test_metric_calculation_case_4():
    """
    https://github.com/Respiree/Respiree_data-processing-AWS-backend/issues/117
    """

    # init
    folder_raw_data = "raw_data_test_metric_calculation_case_4"
    csv_fname = "test_metric_calculation_case_4.csv"

    df_test_case, dir_file = read_csv_data(csv_fname)
    path_to_raw_data = os.path.join(dir_file, folder_raw_data)

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]
        run_test_metrics_calculation_2(current_row, path_to_raw_data)


def test_metric_calculation_case_5():
    """
    https://github.com/Respiree/rpm_data_processing_backend/issues/146
    - recordServerReceived is missing

    https://github.com/Respiree/rpm_data_processing_backend/issues/273
    - verify that SD is stored when computing RR, HR, SpO2
    """

    # init
    folder_raw_data = "raw_data_test_metric_calculation_case_5"
    csv_fname = "test_metric_calculation_case_5.csv"

    df_test_case, dir_file = read_csv_data(csv_fname)
    path_to_raw_data = os.path.join(dir_file, folder_raw_data)

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]

        skip_this_data = True if current_row["skip"].values[0] == 1 else False

        if skip_this_data:
            print(f"[test_metric_calculation_case_1] skip processing sample_number {i}")
        else:
            run_test_metrics_calculation_1(current_row, path_to_raw_data)


def test_metric_calculation_case_6():
    """
    https://github.com/Respiree/rpm_data_processing_backend/issues/179
    """
    # # init
    folder_raw_data = "raw_data_test_metric_calculation_case_6"
    csv_fname = "test_metric_calculation_case_6.csv"

    df_test_case, dir_file = read_csv_data(csv_fname)
    path_to_raw_data = os.path.join(dir_file, folder_raw_data)

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]
        run_test_metrics_calculation_3(current_row, path_to_raw_data)


def test_metric_calculation_case_7():
    """
    https://github.com/Respiree/rpm_data_processing_backend/issues/273
    - verify that SD is stored when computing RR
    """

    # init
    folder_raw_data = "raw_data_test_metric_calculation_case_7"
    csv_fname = "test_metric_calculation_case_7.csv"

    df_test_case, dir_file = read_csv_data(csv_fname)
    path_to_raw_data = os.path.join(dir_file, folder_raw_data)

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]

        skip_this_data = True if current_row["skip"].values[0] == 1 else False

        if skip_this_data:
            print(f"[test_metric_calculation_case_1] skip processing sample_number {i}")
        else:
            run_test_metrics_calculation_1(current_row, path_to_raw_data)


def test_metric_calculation_case_8():
    """
    https://github.com/Respiree/rpm_data_processing_backend/issues/273
    - verify that SD is stored when computing HR, SpO2
    """

    # init
    folder_raw_data = "raw_data_test_metric_calculation_case_8"
    csv_fname = "test_metric_calculation_case_8.csv"

    df_test_case, dir_file = read_csv_data(csv_fname)
    path_to_raw_data = os.path.join(dir_file, folder_raw_data)

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]

        skip_this_data = True if current_row["skip"].values[0] == 1 else False

        if skip_this_data:
            print(f"[test_metric_calculation_case_1] skip processing sample_number {i}")
        else:
            run_test_metrics_calculation_1(current_row, path_to_raw_data)


def test_metric_calculation_case_9():
    """
    test when data length is too short, sensor_onskin_status == -1
    """

    # init
    folder_raw_data = "raw_data_test_metric_calculation_case_9"
    csv_fname = "test_metric_calculation_case_9.csv"

    df_test_case, dir_file = read_csv_data(csv_fname)
    path_to_raw_data = os.path.join(dir_file, folder_raw_data)

    for i in range(1, len(df_test_case) + 1):
        current_row = df_test_case.loc[df_test_case["sample_number"] == i]

        skip_this_data = True if current_row["skip"].values[0] == 1 else False

        if skip_this_data:
            print(f"[test_metric_calculation_case_1] skip processing sample_number {i}")
        else:
            run_test_metrics_calculation_4(current_row, path_to_raw_data)


class TestCalculation:

    @pytest.fixture(autouse=True)
    def __setup(self):
        self.dir_file = os.path.join(
            ".",
            "tests",
            "unit",
            "test_data",
            "test_data_main_metrics_calculation",
            "raw_TestCalculation_chest",
        )

    def test_calculation_chest_valid(self):

        record_input = {
            "userId": "0",
            "dateTime": "2022-07-15 10:17:47",
            "skin_temperature": 33.4,
            "body_temperature": 36.8,
            "dashboardMode": "RR",
            "dataColName": "{DDDDDDDDRRRRSSSSXXXYYYZZZTTTM}",
            "dateTimeGatewaySent": "2022-07-15 10:17:47",
            "dateTimeSensor": "2022-07-15 10:17:47",
            "dateTimeServerReceived": "2023-02-28 00:05:00",
            "filename": "0_RR_2022-07-15_10-17-47.txt",
            "filepath": "temp_raw/0/0_RR_2022-07-15_10-17-47.txt",
            "hardwareMode": "respiratory-rate",
            "packetNumber": 1,
            "sensorID": "na",
            "totalPacket": 1,
            "expected_dateTime": "2022-07-15 10:17:47",
            "expected_dateTimeServerReceived": "2023-02-28 00:05:00",
            "expected_recordServerReceived": 1001,
        }

        record_input = convert_data_format(record_input)

        user_id, filepath, filename = (
            record_input["userId"],
            record_input["filepath"],
            record_input["filename"],
        )

        db_table_data.put_item(Item=record_input)

        data = read_txt(os.path.join(self.dir_file, filename))

        write_data_to_s3(data, bucket_name, filepath, filename)

        # run calculation function
        event = {
            "Records": [
                {"s3": {"bucket": {"name": bucket_name}, "object": {"key": filepath}}}
            ]
        }

        main_metrics_calculation.lambda_handler(event, InitContext())

        item = db_table_data.query(
            KeyConditionExpression=Key("userId").eq(user_id)
            & Key("dateTime").eq(record_input["dateTime"])
        )
        item = item["Items"][0]

        # assert
        assert (
            item["dateTime"] == record_input["expected_dateTime"]
        ), "incorrect dateTime."
        assert (
            item["recordServerReceived"]
            == record_input["expected_recordServerReceived"]
        ), "incorrect number of records."
        assert (
            item["dateTimeServerReceived"]
            == record_input["expected_dateTimeServerReceived"]
        ), "incorrect dateTimeServerReceived."

        # delete item
        delete_record_from_table(
            db_table_data, item["userId"], item["dateTime"]
        )  # delete test record
        delete_record_from_table(
            db_table_spot_cache,
            item["userId"],
            item["dateTimeServerReceived"],
            sort_key="dateTimeServerReceived",
        )  # delete test record
        delete_record_from_table(
            db_table_metric_minutes_cache, item["userId"]
        )

        # delete data in  hourly  cache table
        hourly_cache_queryset = db_table_metric_hourly_cache.query(
            KeyConditionExpression=Key('userId').eq(item["userId"])
        )
        for data in hourly_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            db_table_metric_hourly_cache.delete_item(Key=key)

        # delete data in  daily  cache table
        daily_cache_queryset = db_table_metric_daily_cache.query(
            KeyConditionExpression=Key('userId').eq(item["userId"])
        )
        for data in daily_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            db_table_metric_daily_cache.delete_item(Key=key)

        # delete test record
        delete_s3object(bucket_name, filepath)
    
    def test_calculation_chest_invalid_missing_file(self):

        record_input = {
            "userId": "0",
            "dateTime": "2022-07-15 10:17:47",
            "skin_temperature": 33.4,
            "body_temperature": 36.8,
            "dashboardMode": "RR",
            "dataColName": "{DDDDDDDDRRRRSSSSXXXYYYZZZTTTM}",
            "dateTimeGatewaySent": "2022-07-15 10:17:47",
            "dateTimeSensor": "2022-07-15 10:17:47",
            "dateTimeServerReceived": "2023-02-28 00:05:00",
            "filename": "0_RR_2022-07-15_10-17-47.txt",
            "filepath": "temp_raw/0/0_RR_2022-07-15_10-17-47.txt",
            "hardwareMode": "respiratory-rate",
            "packetNumber": 1,
            "sensorID": "na",
            "totalPacket": 1,
            "expected_dateTime": "2022-07-15 10:17:47",
            "expected_dateTimeServerReceived": "2023-02-28 00:05:00",
            "expected_recordServerReceived": 1001,
        }

        record_input = convert_data_format(record_input)

        user_id, filepath, filename = (
            record_input["userId"],
            record_input["filepath"],
            record_input["filename"],
        )

        db_table_data.put_item(Item=record_input)

        """skip steps to write file to s3"""
        # data = read_txt(os.path.join(self.dir_file, filename))
        # write_data_to_s3(data, bucket_name, filepath, filename)

        # run calculation function
        event = {
            "Records": [
                {"s3": {"bucket": {"name": bucket_name}, "object": {"key": filepath}}}
            ]
        }

        with pytest.raises(ClientError):
            main_metrics_calculation.lambda_handler(event, InitContext())


        item = db_table_data.query(
            KeyConditionExpression=Key("userId").eq(user_id)
            & Key("dateTime").eq(record_input["dateTime"])
        )
        item = item["Items"][0]


        # delete item
        delete_record_from_table(
            db_table_data, item["userId"], item["dateTime"]
        )  # delete test record

        # delete data in  hourly  cache table
        hourly_cache_queryset = db_table_metric_hourly_cache.query(
            KeyConditionExpression=Key('userId').eq(item["userId"])
        )
        for data in hourly_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            db_table_metric_hourly_cache.delete_item(Key=key)

        # delete data in  daily  cache table
        daily_cache_queryset = db_table_metric_daily_cache.query(
            KeyConditionExpression=Key('userId').eq(item["userId"])
        )
        for data in daily_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            db_table_metric_daily_cache.delete_item(Key=key)
        

if __name__ == "__main__":
    test_metric_calculation_case_1()
    test_metric_calculation_case_2()  # if chest and finger data length is shorter or greater then the threshold
    test_metric_calculation_case_3()
    test_metric_calculation_case_4()
    test_metric_calculation_case_5()
    test_metric_calculation_case_6()
    test_metric_calculation_case_7()  # test RR data (size of 1k)
    test_metric_calculation_case_8()  # test HR data (size of 1.5k)
    test_metric_calculation_case_9()  # test RR and HR data (size of 10)
    TestCalculation().test_calculation_chest_valid()
    TestCalculation().test_calculation_chest_invalid_missing_file()
