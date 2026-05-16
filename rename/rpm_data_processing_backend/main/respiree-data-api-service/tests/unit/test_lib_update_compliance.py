import boto3
from boto3.dynamodb.conditions import Key
import pytest
import os
import sys
from pathlib import Path
import logging
from datetime import datetime
import json

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions import lib_settings as settings
from all_functions import main_gateway_ping, main_upload
from tests.unit.utils import InitContext

os.environ["TABLE_NAME"] = settings.table_gateway_ping
logging.basicConfig(level=logging.DEBUG)

base_path = os.path.dirname(__file__)

class TestQuerySyncComplianceGateway:

    @pytest.fixture(autouse=True)
    def setup(self):
        self.dynamodb = boto3.resource("dynamodb")
        self.table = self.dynamodb.Table(os.environ.get("TABLE_NAME"))
        self.hourly_cache_table = boto3.resource("dynamodb").Table(settings.table_metric_hourly_cache)
        self.daily_cache_table = boto3.resource("dynamodb").Table(settings.table_metric_daily_cache)

        self.dummy_data = {
            "gateway_mac": "dummy_mac",
            "ping_timestamp": "2025-02-04T07:23:01.967Z",
            "source": "dummy_source",
            "user_id": 0,
        }

        yield

        self.table.delete_item(
            Key={
                "gateway_mac": self.dummy_data["gateway_mac"],
                "ping_timestamp": self.dummy_data["ping_timestamp"],
            }
        )

        # delete hourly cache
        hourly_cache_queryset = self.hourly_cache_table.query(
            KeyConditionExpression=Key('userId').eq(str(self.dummy_data['user_id']))
        )
        for data in hourly_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            self.hourly_cache_table.delete_item(Key=key)

        # delete daily cache
        daily_cache_queryset = self.daily_cache_table.query(
            KeyConditionExpression=Key('userId').eq(str(self.dummy_data['user_id']))
        )
        for data in daily_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            self.daily_cache_table.delete_item(Key=key)


    def test_update_hourly_compliance_gateway_ping(self):
        """Test that a valid ping is successfully stored in DynamoDB"""

        response = main_gateway_ping.store_gateway_ping(**self.dummy_data)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

        startDateTime = datetime.strptime((self.dummy_data["ping_timestamp"]).split('.')[0], "%Y-%m-%dT%H:%M:%S")
        startDateTime = startDateTime.replace(minute=0, second=0)
        stored_item = self.hourly_cache_table.get_item(
            Key={
                "userId": str(self.dummy_data["user_id"]),
                "dateTimeUpdated": str(startDateTime),
            }
        ).get("Item")
    
        assert stored_item is not None, "Item not found in DynamoDB"
        assert stored_item["userId"] == str(self.dummy_data["user_id"]), 'Mismatch in userId' 
        assert stored_item["dateTimeUpdated"] == str(startDateTime), 'Mismatch in dateTimeUpdated'
        assert stored_item["listtime"] == str(startDateTime), 'Mismatch in listtime'


    def test_update_daily_compliance_gateway_ping(self):
        """Test that a valid ping is successfully stored in DynamoDB"""

        response = main_gateway_ping.store_gateway_ping(**self.dummy_data)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

        startDateTime = datetime.strptime((self.dummy_data["ping_timestamp"]).split('.')[0], "%Y-%m-%dT%H:%M:%S")
        startDateTime = startDateTime.replace(hour=0, minute=0, second=0)
        stored_item = self.daily_cache_table.get_item(
            Key={
                "userId": str(self.dummy_data["user_id"]),
                "dateTimeUpdated": str(startDateTime),
            }
        ).get("Item")
    
        assert stored_item is not None, "Item not found in DynamoDB"
        assert stored_item["userId"] == str(self.dummy_data["user_id"]), 'Mismatch in userId' 
        assert stored_item["dateTimeUpdated"] == str(startDateTime), 'Mismatch in dateTimeUpdated'
        assert stored_item["listdate"] == str(startDateTime), 'Mismatch in listdate'


class TestQuerySyncComplianceSensor:

    @pytest.fixture(autouse=True)
    def setup(self):
        valid_token = settings.VALID_REFERER[0]
        self.user_id = '0'
        self.hourly_cache_table = boto3.resource("dynamodb").Table(settings.table_metric_hourly_cache)
        self.daily_cache_table = boto3.resource("dynamodb").Table(settings.table_metric_daily_cache)
        self.db_table_data = boto3.resource("dynamodb").Table(settings.table_data)

        self.define_params_valid_referer = {
                "path": {},
                "querystring": {},
                "header": {
                    "Content-Type": "application/json",
                    "Host": "sg-dev-dp.respiree.com",
                    "Referer": valid_token,
                    "User-Agent": "ESP32 HTTP Client/1.0",
                    "X-Amzn-Trace-Id": "Root=1-66e855af-4725f6e46c6c057b67d1201a",
                    "X-Forwarded-For": "103.94.214.88",
                    "X-Forwarded-Port": "443",
                    "X-Forwarded-Proto": "https"
                }
            }

        yield

        # delete hourly cache
        hourly_cache_queryset = self.hourly_cache_table.query(
            KeyConditionExpression=Key('userId').eq(self.user_id)
        )
        for data in hourly_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            self.hourly_cache_table.delete_item(Key=key)

        # delete daily cache
        daily_cache_queryset = self.daily_cache_table.query(
            KeyConditionExpression=Key('userId').eq(self.user_id)
        )
        for data in daily_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            self.daily_cache_table.delete_item(Key=key)

        key = {
            "userId": data['userId'],
            "dateTime": "2025-02-10 08:45:39"
        }
        self.db_table_data.delete_item(Key=key)


    def test_update_compliance_sensor_data(self):

        data = {
            "body-json": {
            "battery": "25",
            "data": [
                "6423fa670085059c6e08eb7de12e5",
                "6423faaa003c02206bd8c886212f5"
            ],
            "dataColName": "{DDDDDDDDRRRRSSSSXXXYYYZZZTTTM}",
            "datetime": "2025-02-10 08:45:39",
            "mode": "PULSE OXIMETRY",
            "packetNumber": 1,
            "recordCollectedBySensor": 1661,
            "recordReceivedByGateway": 1654,
            "sensorID": "dummy",
            "sensorMode": "HR",
            "totalPacket": 1,
            "userID": self.user_id
            }
        }

        data['params'] = self.define_params_valid_referer

        response = main_upload.lambda_handler(data, InitContext())
        response["body"] = json.loads(response["body"])
        assert response["statusCode"] == 200

if __name__ == "__main__":

    TestQuerySyncComplianceGateway().test_update_hourly_compliance_gateway_ping()
    TestQuerySyncComplianceGateway().test_update_daily_compliance_gateway_ping()
    TestQuerySyncComplianceSensor().test_update_compliance_sensor_data()
