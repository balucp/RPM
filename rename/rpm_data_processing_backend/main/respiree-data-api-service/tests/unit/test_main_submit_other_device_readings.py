import boto3
from boto3.dynamodb.conditions import Key, Attr
from decimal import Decimal
import pytest
import json
import os
import sys
from pathlib import Path
import requests

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions.lib_settings import (
    UI_URL_REST_API_BASE,
    table_health_input_name,
    table_metric_minutes_cache,
    db_primary_key,
    table_processing_in_progress,
    table_device_readings,
    table_spot_cache,
    VALID_REFERER
    )
from all_functions import main_submit_other_device_readings
from tests.unit.utils import InitContext

from configs import secrets

db_table_device_readings = boto3.resource("dynamodb").Table(table_device_readings)
db_table_processing_in_progress = boto3.resource("dynamodb").Table(
    table_processing_in_progress
)
db_minute_cache = boto3.resource("dynamodb").Table(table_metric_minutes_cache)
db_table_spot_cache = boto3.resource('dynamodb').Table(table_spot_cache)

# %% Test cases

def retreive_token():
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

    return res.json()["access_token"]


class TestOtherDeviceReadingSubmission:




    def test_bp_device_submission(self):
        '''
        test submmission of reading from BP device
        '''

        user_id = '0'
        dummy_data = {
                "userId": user_id,
                "bloodPressureSystolic": 120,
                "bloodPressureDiastolic": 85,
                "deviceId": 'test-device',
        }


        event = {"body": json.dumps(dummy_data)}
        event["path"] = "/api/data/other/bp-device"
        event["headers"] = {"Referer": VALID_REFERER[0]}

        response = main_submit_other_device_readings.lambda_handler(event, InitContext())
        response["body"] = json.loads(response["body"])

        assert response["statusCode"] == 200, "status code is not 200."


        # clear  test data
        queryset = db_table_device_readings.query(
            KeyConditionExpression=Key('pk').eq(f'{user_id}#bp-device')
        )

        for item in queryset['Items']:

            db_table_device_readings.delete_item(
                Key={
                    "pk": item["pk"],
                    "datetime": item["datetime"],
                }
            )


        process_items = db_table_processing_in_progress.query(
            KeyConditionExpression=Key("userid_datasource").eq(f'{user_id}#external_device'),
        )

        for item in process_items['Items']:

            db_table_processing_in_progress.delete_item(
                Key={
                    "userid_datasource": item["userid_datasource"],
                    "datetime": item["datetime"],
                }
            )

        min_cache_items = db_minute_cache.query(
            KeyConditionExpression=Key("userId").eq(user_id),
        )

        for item in min_cache_items['Items']:

            db_minute_cache.delete_item(
                Key={
                    "userId": item["userId"],
                }
            )

        spot_items = db_table_spot_cache.query(
            KeyConditionExpression=Key("userId").eq(f'{user_id}#bp-device'),
        )

        for item in spot_items['Items']:

            db_table_spot_cache.delete_item(
                Key={
                    "userId": item["userId"],
                    "dateTimeServerReceived": item["dateTimeServerReceived"],
                }
            )



    def test_emr_data_submission(self):
        '''
        test submmission of ORU data from EMR
        '''

        user_id = '0'
        dummy_data = {
                "user_id": user_id,
                "data" :{
                    "bp_dia": 120,
                    "hr": 72,
                },
                "datetime_data_collected" : '2025-05-05 10:00:00'
        }


        event = {"body": json.dumps(dummy_data)}
        event["path"] = "/api/data/emr"
        event["headers"] = {"Authorization": "Bearer {}".format(retreive_token())}

        response = main_submit_other_device_readings.lambda_handler(event, InitContext())
        response["body"] = json.loads(response["body"])

        assert response["statusCode"] == 200, "status code is not 200."

        # clear  test data
        queryset = db_table_device_readings.query(
            KeyConditionExpression=Key('pk').eq(f'{user_id}#emr')
        )

        for item in queryset['Items']:

            db_table_device_readings.delete_item(
                Key={
                    "pk": item["pk"],
                    "datetime": item["datetime"],
                }
            )

        process_items = db_table_processing_in_progress.query(
            KeyConditionExpression=Key("userid_datasource").eq(f'{user_id}#emr'),
        )

        for item in process_items['Items']:

            db_table_processing_in_progress.delete_item(
                Key={
                    "userid_datasource": item["userid_datasource"],
                    "datetime": item["datetime"],
                }
            )

        min_cache_items = db_minute_cache.query(
            KeyConditionExpression=Key("userId").eq(user_id),
        )

        for item in min_cache_items['Items']:

            db_minute_cache.delete_item(
                Key={
                    "userId": item["userId"],
                }
            )


    def test_bp_device_invalid_payload(self):
        '''
        test submmission of reading from BP device
        '''

        user_id = '0'
        dummy_data = {
                "user_id": user_id,
                "bloodPressureSystolic": 120,
        }


        event = {"body": json.dumps(dummy_data)}
        event["path"] = "/api/data/other/bp-device"
        event["headers"] = {"Referer": VALID_REFERER[0]}

        response = main_submit_other_device_readings.lambda_handler(event, InitContext())
        response["body"] = json.loads(response["body"])

        assert response["statusCode"] == 400, "status code is not 400."

if __name__ == "__main__":
    TestOtherDeviceReadingSubmission().test_bp_device_submission()
    TestOtherDeviceReadingSubmission().test_bp_device_invalid_payload()
    TestOtherDeviceReadingSubmission().test_emr_data_submission()
