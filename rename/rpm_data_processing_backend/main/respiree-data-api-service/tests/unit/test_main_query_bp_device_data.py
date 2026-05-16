import boto3
import pytest
import json
import os
import sys
import requests

from decimal import Decimal
from boto3.dynamodb.conditions import Key, Attr
from pathlib import Path
from tests.unit.utils import (
    convert_floats_to_decimals
)

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions.lib_settings import (
    table_device_readings,
    UI_URL_REST_API_BASE,
    )
from all_functions import main_query
from tests.unit.utils import InitContext
import lib_settings as settings

from configs import secrets


db_table_spot = boto3.resource("dynamodb").Table(settings.table_spot_cache)

# %% Test cases


class TestGetBPDeviceData:

    @pytest.fixture(autouse=True)
    def retreive_token(self):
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

        self.token = res.json()["access_token"]


    @pytest.fixture(autouse=True)
    def setup(self):

        self.bp_device_user_id = '0'
        self.bp_device_source = 'bp-device'
        self.bp_device_data = [

                   {
                       "userId": f'{self.bp_device_user_id}#{self.bp_device_source}',
                       "bp_dia": 70,
                       "bp_sys": 120,
                       "dateTimeServerReceived": "2025-07-30 09:05:38",
                       "dateTime": "2025-07-30 09:05:38",
                   },
                   {
                       "userId": f'{self.bp_device_user_id}#{self.bp_device_source}',
                       "bp_dia": 90,
                       "bp_sys": 100,
                       "dateTimeServerReceived": "2025-07-30 09:10:51",
                       "dateTime": "2025-07-30 09:10:51",
                   }
                ]

        yield

        # teardown code

        for data in self.bp_device_data:

          # Define the key of the item to delete
            key = {
                "userId": data['userId'],
                "dateTimeServerReceived": data['dateTimeServerReceived'],
            }

            # Delete the item
            db_table_spot.delete_item(Key=key)


    def test_get_bp_device_data_if_data_available(self):
        """
        test to get data from bp device if bp device readings are available
        """

        for data in self.bp_device_data:
            converted_data = convert_floats_to_decimals(data)
            # Inject dummy data to DB
            db_table_spot.put_item(Item=converted_data)

        event = {
            "path": "/query/spot/bp-device",
            "queryStringParameters": {
                "user_id": "0",
                "start_datetime": "2025-07-30T09:00:00",
                "stop_datetime": "2025-07-30T09:59:59",
            },
        }
        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}
        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]

        expected_result =  {'bp_dia': [90, 70], 'bp_sys': [100, 120], 'dateTime': ['2025-07-30T09:10:51', '2025-07-30T09:05:38']}
        assert response == expected_result , 'Incorrec response'


    def test_get_bp_device_data_if_data_not_available(self):
        """
        test to get data from bp device if bp device readings are not available
        """

        event = {
            "path": "/query/spot/bp-device",
            "queryStringParameters": {
                "user_id": "0",
                "start_datetime": "2022-07-30T09:00:00",
                "stop_datetime": "2022-07-30T09:59:59",
            },
        }
        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}
        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]

        expected_result = {}
        assert response == expected_result , 'Incorrec response'


    def test_get_bp_device_data_if_missing_payload_given(self):
        """
        test to get data from bp device if invalid parameters given
        """

        event = {
            "path": "/query/spot/bp-device",
            "queryStringParameters": {
                "start_datetime": "2022-07-30T09:00:00",
                "stop_datetime": "2022-07-30T09:59:59",
            },
        }
        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}
        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]

        assert "error" in response, "Incorrect Response"


if __name__ == "__main__":
    TestGetBPDeviceData().test_get_bp_device_data_if_data_available()
    TestGetBPDeviceData().test_get_bp_device_data_if_data_not_available()
    TestGetBPDeviceData().test_get_bp_device_data_if_missing_payload_given()

