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
)from tests.unit.utils import (
    convert_floats_to_decimals
)
get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions.lib_settings import (
    table_device_readings
    )
from all_functions import main_query
from tests.unit.utils import InitContext

from configs import secrets

db_table_device_readings = boto3.resource("dynamodb").Table(table_device_readings)

# %% Test cases


class TestGetExternalDeviceData:

    @pytest.fixture(autouse=True)
    def setup(self):

        self.bp_device_user_id = '0'
        self.bp_device_source = 'bp-device'
        self.bp_device_data = [

                   {
                       "pk": f'{bp_device_user_id}#{bp_device_user_id}'
                       "bp_dia": 70
                       "bp_sys": 120
                       "datetime": "2025-07-30 09:05:38",
                   },
                   {
                       "pk": f'{bp_device_user_id}#{bp_device_user_id}'
                       "bp_dia": 90
                       "bp_sys": 100
                       "datetime": "2025-07-30 09:10:51",
                   }
                ]

        yield

        # teardown code

        for data in self.bp_device_data:

          # Define the key of the item to delete
            key = {
                "pk": data['pk'],
                "datetime": data['datetime'],
            }

            # Delete the item
            db_table_device_readings.delete_item(Key=key)




    def test_get_bp_device_data_if_data_available(self):
        """
        test to get data from bp device if bp device readings are available
        """

        for data in self.bp_device_data:

            converted_data = convert_floats_to_decimals(data)

            # Inject dummy data to DB
            db_table_device_readings.put_item(Item=converted_data)


        event = {
            "path": "/dev/query/external-device-data",
            "queryStringParameters": {
                "user_id": "0",
                "start_datetime": "2025-07-30T09:00:00",
                "stop_datetime": "2025-07-30T09:59:59",
                "source": "bp-device",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]

        expected_result = {
           "bp_dia": [70, 90]
           "bp_sys": [120, 100]
           "datetime": ["2025-07-30 09:05:38","2025-07-30 09:10:51"]
        }

        assert response == expected_result , 'Incorrec response'



    def test_get_bp_device_data_if_data_not_available(self):
        """
        test to get data from bp device if bp device readings are not available
        """


        event = {
            "path": "/dev/query/external-device-data",
            "queryStringParameters": {
                "user_id": "0",
                "start_datetime": "2022-07-30T09:00:00",
                "stop_datetime": "2022-07-30T09:59:59",
                "source": "bp-device",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]

        expected_result = []
        assert response == expected_result , 'Incorrec response'


    def test_get_bp_device_data_if_invalid_payload_given(self):
        """
        test to get data from bp device if invalid parameters given
        """

        event = {
            "path": "/dev/query/external-device-data",
            "queryStringParameters": {
                "user_id": "0",
                "start_datetime": "2022-07-30T09:00:00",
                "stop_datetime": "2022-07-30T09:59:59",
                "source": "bp-device",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]

        expected_result = []
        assert response == expected_result , 'Incorrec response'


if __name__ == "__main__":
    TestGetExternalDeviceData().test_get_bp_device_data_if_data_available()
    TestGetExternalDeviceData().test_get_bp_device_data_if_data_not_available()
    TestGetExternalDeviceData().test_get_bp_device_data_if_invalid_payload_given()

