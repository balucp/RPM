import boto3
from boto3.dynamodb.conditions import Key
import pytest
import os
import sys
from pathlib import Path
import logging

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions.lib_settings import (
    table_gateway_ping,
)
from all_functions import main_gateway_ping
from all_functions import lib_settings as settings

os.environ["TABLE_NAME"] = table_gateway_ping
logging.basicConfig(level=logging.DEBUG)


class TestMainGatewayPing:

    @pytest.fixture(autouse=True)
    def setup(self):
        self.dynamodb = boto3.resource("dynamodb")
        self.table = self.dynamodb.Table(os.environ.get("TABLE_NAME"))
        self.hourly_cache_table = boto3.resource("dynamodb").Table(settings.table_metric_hourly_cache)
        self.daily_cache_table = boto3.resource("dynamodb").Table(settings.table_metric_daily_cache)

        # test_store_valid_input_all_data
        self.data_1 = {
            "gateway_mac": "dummy_mac",
            "ping_timestamp": "2025-02-04T07:23:01.967Z",
            "source": "dummy_source",
            "user_id": 0,
        }

        # test_store_valid_input_with_none_userid
        self.data_2 = {
            "gateway_mac": "dummy_mac",
            "ping_timestamp": "2025-02-05T07:23:01.967Z",
            "source": "dummy_source",
            "user_id": None,
        }

        # test_store_invalid_input
        self.data_3 = {
            "gateway_mac": 0,
            "ping_timestamp": 0,
            "source": 0,
            "user_id": "0",
        }

        yield

        self.table.delete_item(
            Key={
                "gateway_mac": self.data_1["gateway_mac"],
                "ping_timestamp": self.data_1["ping_timestamp"],
            }
        )

        self.table.delete_item(
            Key={
                "gateway_mac": self.data_2["gateway_mac"],
                "ping_timestamp": self.data_2["ping_timestamp"],
            }
        )

        # delete data in  hourly  cache table
        hourly_cache_queryset = self.hourly_cache_table.query(
            KeyConditionExpression=Key('userId').eq(str(self.data_1['user_id']))
        )
        for data in hourly_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            self.hourly_cache_table.delete_item(Key=key)

        # delete data in  daily  cache table
        daily_cache_queryset = self.daily_cache_table.query(
            KeyConditionExpression=Key('userId').eq(str(self.data_1['user_id']))
        )
        for data in daily_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            self.daily_cache_table.delete_item(Key=key)



    def test_store_valid_input_all_data(self):
        """Test that a valid ping is successfully stored in DynamoDB"""

        response = main_gateway_ping.store_gateway_ping(**self.data_1)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

        stored_item = self.table.get_item(
            Key={
                "gateway_mac": self.data_1["gateway_mac"],
                "ping_timestamp": self.data_1["ping_timestamp"],
            }
        ).get("Item")

        assert stored_item is not None, "Item not found in DynamoDB"
        assert stored_item["gateway_mac"] == self.data_1["gateway_mac"]
        assert stored_item["ping_timestamp"] == self.data_1["ping_timestamp"]
        assert stored_item["source"] == self.data_1["source"]

    def test_store_valid_input_with_none_userid(self):
        """Test that a valid ping is successfully stored in DynamoDB"""

        response = main_gateway_ping.store_gateway_ping(**self.data_2)
        assert response["ResponseMetadata"]["HTTPStatusCode"] == 200

        stored_item = self.table.get_item(
            Key={
                "gateway_mac": self.data_2["gateway_mac"],
                "ping_timestamp": self.data_2["ping_timestamp"],
            }
        ).get("Item")

        assert stored_item is not None, "Item not found in DynamoDB"
        assert stored_item["gateway_mac"] == self.data_2["gateway_mac"]
        assert stored_item["ping_timestamp"] == self.data_2["ping_timestamp"]
        assert stored_item["source"] == self.data_2["source"]

    def test_store_gateway_invalid_input(self):
        """Test that storing a gateway ping with invalid input raises an exception"""
        with pytest.raises(Exception) as exc_info:
            main_gateway_ping.store_gateway_ping(**self.data_3)

        assert exc_info.value is not None, "Expected an exception, but none was raised."


if __name__ == "__main__":
    TestMainGatewayPing().test_store_valid_input_all_data()
    TestMainGatewayPing().test_store_valid_input_none_userid()
    TestMainGatewayPing().test_store_invalid_input()
