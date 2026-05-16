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
    table_metric_cache,
    BOOL_DISPLAY_HR_FROM_CHEST_IN_TREND_MINUTES,
    UI_URL_REST_API_BASE,
    table_health_input_name,
    table_metric_hourly_cache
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

from configs import secrets

from lib_common import (
    get_last_index_with_key_value,
    check_skin_status_sequence,
    query_dynamodb_table,
    remove_bad_data,
    query_dynamo_db,
    download_data_from_bucket,
    remove_hr_from_chest,
    filter_data_based_on_quality_status,
    convert_datetime_to_str,
    convert_str_to_datetime,
    impute_missing_times
)


def test_case_1():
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
    start_datetime = "1900-07-31 23:10:07"
    end_datetime = "1900-08-01 14:10:07"
    resolution = "hourly"
    datetime_col = "listtime"
    expected_data =  ['1900-07-31 23:10:07', '1900-08-01 00:10:07', '1900-08-01 01:10:07', '1900-08-01 02:10:07', '1900-08-01 03:10:07', '1900-08-01 04:10:07', '1900-08-01 05:10:07', '1900-08-01 06:10:07', '1900-08-01 07:10:07', '1900-08-01 08:10:07', '1900-08-01 09:10:07', '1900-08-01 10:10:07', '1900-08-01 11:10:07', '1900-08-01 12:10:07', '1900-08-01 13:10:07', '1900-08-01 14:10:07']

    df = pd.DataFrame(cache_data)
    res = impute_missing_times(start_datetime, end_datetime, resolution, df, datetime_col, fmt='%Y-%m-%d %H:%M:%S')
    assert res[datetime_col].tolist() ==expected_data

def test_case_2():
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
    start_datetime = "1900-07-30 09:10:07"
    end_datetime = "1900-08-05 15:10:07"
    resolution = "daily"
    datetime_col = "listdate"
    expected_data = ['1900-07-30 09:10:07', '1900-07-31 09:10:07', '1900-08-01 09:10:07', '1900-08-02 09:10:07', '1900-08-03 09:10:07', '1900-08-04 09:10:07', '1900-08-05 09:10:07']
    df = pd.DataFrame(cache_data)
    res = impute_missing_times(start_datetime, end_datetime, resolution, df, datetime_col, fmt='%Y-%m-%d %H:%M:%S')
    assert res[datetime_col].tolist() == expected_data


def test_case_3():

    start_datetime = "1900-07-25 09:10:07"
    end_datetime = "1900-08-05 15:10:07"
    resolution = "daily"
    datetime_col = "listdate"

    df = pd.DataFrame()
    res = impute_missing_times(start_datetime, end_datetime, resolution, df, datetime_col, fmt='%Y-%m-%d %H:%M:%S')
    print(res)
    # print(res[datetime_col].tolist())
    assert 1 ==2