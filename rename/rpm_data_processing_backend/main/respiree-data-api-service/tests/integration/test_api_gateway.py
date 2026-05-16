import pytest
import json
import os
import sys
from pathlib import Path
import requests

import boto3
from boto3.dynamodb.conditions import Key, Attr

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))

from all_functions import lib_settings as settings
from configs import secrets

from tests.unit.utils import (
    delete_s3object,
    delete_record_from_table,
    query_dynamodb_with_filter,
)

db_table_metric_daily_cache = boto3.resource("dynamodb").Table(settings.table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource('dynamodb').Table(settings.table_metric_hourly_cache)
db_table_metric_minute_cache = boto3.resource('dynamodb').Table(settings.table_metric_minutes_cache)
db_table_processing_in_progress = boto3.resource("dynamodb").Table(settings.table_processing_in_progress)
db_table_device_readings = boto3.resource("dynamodb").Table(settings.table_device_readings)
# %% Function


def retreive_token():
    url = f"{settings.UI_URL_REST_API_BASE}/api/auth/login"

    payload = json.dumps(secrets.auth_login)

    headers = {
        "Content-Type": "application/json",
    }

    response = requests.request("POST", url, data=payload, headers=headers)
    token = response.json()["access_token"]

    headers = {"Authorization": f"Bearer {token}"}

    return token, headers


# %% get token and headers

token, headers = retreive_token()

# %% create db objects


table_data = boto3.resource("dynamodb").Table(settings.table_data)
table_spot_cache = boto3.resource("dynamodb").Table(settings.table_spot_cache)
table_metric_minutes_cache = boto3.resource("dynamodb").Table(
    settings.table_metric_minutes_cache
)
table_health_input = boto3.resource("dynamodb").Table(settings.table_health_input_name)

# %% Test Case


class TestUpload:

    def __cleanup_dummy_data(
        self, db_data, db_spot_cache, db_metric_minutes_cache, item_to_delete
    ):
        userId = item_to_delete["userID"]
        dateTimeServerReceived = item_to_delete["dateTimeServerReceived"]

        # query user ID = 0
        item = query_dynamodb_with_filter(
            db_data, userId, "dateTimeServerReceived", dateTimeServerReceived
        )

        delete_record_from_table(
            db_data, item["userId"], item["dateTime"]
        )  # delete item in sensor data masters
        delete_record_from_table(
            db_spot_cache,
            item["userId"],
            item["dateTimeServerReceived"],
            sort_key="dateTimeServerReceived",
        )  # delete item in sensor data spot cache table
        delete_record_from_table(
            db_metric_minutes_cache, item["userId"]
        )  # delete item sensor list-minutes cache table
        delete_s3object(item["bucket"], item["filepath"])  # delete s3 object

        # delete data in  hourly  cache table
        hourly_cache_queryset = db_table_metric_hourly_cache.query(
            KeyConditionExpression=Key('userId').eq(userId)
        )
        for data in hourly_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            db_table_metric_hourly_cache.delete_item(Key=key)


        # delete data in  daily  cache table
        daily_cache_queryset = db_table_metric_daily_cache.query(
            KeyConditionExpression=Key('userId').eq(userId)
        )
        for data in daily_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            db_table_metric_daily_cache.delete_item(Key=key)


    @pytest.fixture(autouse=True)
    def setup(self):

        self.url = f"{settings.url_query}/upload"

        self.payload = {
            "userID": "0",
            "datetime": "2021-07-30 14:58:41",
            "battery": 20,
            "sensorID": "rs173246372",
            "mode": "RESPIRATORY RATE",
            "sensorMode": "GEN",
            "packetNumber": 0,
            "totalPacket": 1,
            "recordCollectedBySensor": 5376,
            "recordReceivedByGateway": 1034,
            "dataColName": "{DDDDDDDDRRRRSSSSXXXYYYZZZTTTM}",
            "data": [
                "6104137a004400007d47f1685142a",
                "6104137a004400007d37ef685142a",
                "6104137a004400007d27f1683142a",
            ],
        }

    def test_upload_with_valid_token(self):

        valid_headers = {"Referer": settings.VALID_REFERER[0]}

        response = requests.post(self.url, json=self.payload, headers=valid_headers)
        assert response.status_code == requests.codes.ok

        # Delete record from DynamoDB and S3
        response = response.json()

        if response.get("body") == None:
            response_body = response.copy()
        else:
            response_body = json.loads(response["body"])

        item_to_delete = {
            "userID": response_body["userID"],
            "dateTimeServerReceived": response_body["dateTimeServerReceived"],
        }

        self.__cleanup_dummy_data(
            table_data, table_spot_cache, table_metric_minutes_cache, item_to_delete
        )

    def test_upload_referer_param(self):

        valid_headers = {"referer": settings.VALID_REFERER[0]}

        response = requests.post(self.url, json=self.payload, headers=valid_headers)
        assert response.status_code == requests.codes.ok

        # Delete record from DynamoDB and S3
        response = response.json()

        if response.get("body") == None:
            response_body = response.copy()
        else:
            response_body = json.loads(response["body"])

        item_to_delete = {
            "userID": response_body["userID"],
            "dateTimeServerReceived": response_body["dateTimeServerReceived"],
        }

        self.__cleanup_dummy_data(
            table_data, table_spot_cache, table_metric_minutes_cache, item_to_delete
        )

    def test_upload_with_invalid_token(self):

        invalid_headers = {"Referer": "InVaLiDtOkEn"}

        response = requests.post(self.url, json=self.payload, headers=invalid_headers)
        assert response.status_code == requests.codes.unauthorized


def test_query_spot():
    url = f"{settings.url_query}/query/spot"

    payload = {
        "id": "0",
        "date_time": "2023-03-09T03:05:59",
        "utc_offset": "+08:00",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == requests.codes.ok


def test_query_list_minutes():  # minutes
    url = f"{settings.url_query}/query/list"

    payload = {
        "list_of_id": "0,1,2,3",
        "date_time": "2023-03-09T03:05:59",
        "resolution": "minutes",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == requests.codes.ok


def test_query_list_daily():  # daily
    url = f"{settings.url_query}/query/list"

    payload = {
        "list_of_id": "0,1,2,3",
        "date_time": "2023-03-09T03:05:59",
        "resolution": "daily",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == requests.codes.ok


def test_query_trend_minutes():
    url = f"{settings.url_query}/query/trends"

    payload = {
        "id": "0",
        "start_datetime": "2023-02-08T12:00:00",
        "stop_datetime": "2023-02-08T22:13:00",
        "resolution": "minutes",
        "utc_offset": "+08:00",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == requests.codes.ok


def test_query_trend_hourly():
    url = f"{settings.url_query}/query/trends"

    payload = {
        "id": "0",
        "start_datetime": "2022-07-28T03:40:40",
        "stop_datetime": "2022-08-02T01:25:43",
        "resolution": "hourly",
        "utc_offset": "+08:00",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == requests.codes.ok


def test_query_trend_daily():
    url = f"{settings.url_query}/query/trends"

    payload = {
        "id": "0",
        "start_datetime": "2022-09-25T16:00:00",
        "stop_datetime": "2022-10-04T15:59:59",
        "resolution": "daily",
        "utc_offset": "+08:00",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == requests.codes.ok


def test_query_data_syncing():
    url = f"{settings.url_query}/query/trends"

    payload = {
        "id": "0",
        "start_datetime": "2022-07-19T03:59:59",
        "stop_datetime": "2022-08-17T03:59:59",
        "data_type": "dateTimeSensor",
        "resolution": "daily",
        "utc_offset": "+08:00",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == requests.codes.ok


# TODO:Than inject dummy data to DB and verify response
def test_query_trend_minutes_multiple_ids():
    url = f"{settings.url_query}/query/trends"

    payload = {
        "id": "0,1,2,3,4,5",
        "start_datetime": "2023-02-08T12:00:00",
        "stop_datetime": "2023-02-08T22:13:00",
        "resolution": "minutes",
        "utc_offset": "+08:00",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == requests.codes.ok


# TODO:Than inject dummy data to DB and verify response
def test_query_trend_hourly_multiple_ids():
    url = f"{settings.url_query}/query/trends"

    payload = {
        "id": "0,1,2,3,4,5",
        "start_datetime": "2022-07-28T03:40:40",
        "stop_datetime": "2022-08-02T01:25:43",
        "resolution": "hourly",
        "utc_offset": "+08:00",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == requests.codes.ok


# TODO:Than inject dummy data to DB and verify response
def test_query_trend_daily_multiple_ids():
    url = f"{settings.url_query}/query/trends"

    payload = {
        "id": "0,1,2,3,4,5",
        "start_datetime": "2022-09-25T16:00:00",
        "stop_datetime": "2022-10-04T15:59:59",
        "resolution": "daily",
        "utc_offset": "+08:00",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == requests.codes.ok


def test_main_export_1():
    """expect status code 200; query "minutes" trend"""

    url = f"{settings.url_query}/export/processed"

    payload = {
        "users": '[{"username":"dummy","id":-1,"utc_offset":"+08:00"}]',
        "data": "RR,HR",
        "startTime": "2023-07-25T06:00:00",
        "endTime": "2023-07-25T08:30:00",
        "resolution": "minutes",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == 200


def test_main_export_2():
    """expect status code 200; query "minute" trend"""

    url = f"{settings.url_query}/export/processed"

    payload = {
        "users": '[{"username":"dummy","id":-1,"utc_offset":"+08:00"}]',
        "data": "RR,HR",
        "startTime": "2023-07-25T06:00:00",
        "endTime": "2023-07-25T08:30:00",
        "resolution": "minute",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == 200


def test_main_export_3():
    """expect status code 400; query "random" trend"""

    url = f"{settings.url_query}/export/processed"

    payload = {
        "users": '[{"username":"dummy","id":-1,"utc_offset":"+08:00"}]',
        "data": "RR,HR",
        "startTime": "2023-07-25T06:00:00",
        "endTime": "2023-07-25T08:30:00",
        "resolution": "random",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == 400


class TestSubmitHealthInput:

    def test_submit_health_input_valid_data(self):
        """test with valid payload"""

        url = f"{settings.url_query}/submit-health-input"

        payload = {
            "user_id": "-1",
            "datetime_data_collected": "2000-03-12T03:12:24",
            "data": {
                "bp_sys": 200,
                "bp_dia": 90,
                "weight": 85,
                "blood_sugar": 5.5,
                "rr": 30,
                "hr": 115,
                "spo2": 98,
                "body_temperature": 35.6,
            },
        }

        response = requests.post(url, json=payload, headers=headers)
        assert response.status_code == requests.codes.ok

        # get response headers
        response_headers = response.headers
        assert (
            response_headers["Access-Control-Allow-Headers"] == "Content-Type"
        ), "incorrect Access-Control-Allow-Headers"
        assert (
            response_headers["Access-Control-Allow-Origin"] == "*"
        ), "incorrect Access-Control-Allow-Origin"
        assert (
            response_headers["Access-Control-Allow-Methods"] == "POST"
        ), "incorrect Access-Control-Allow-Methods"

        # Delete record from DynamoDB and S3
        delete_record_from_table(
            table_health_input,
            user_id=payload["user_id"],
            date_time=payload["datetime_data_collected"],
            primary_key="user_id",
            sort_key="datetime",
        )  # delete item in sensor data spot cache table

        # delete data in  minute  cache table
        minutes_cache_queryset = db_table_metric_minute_cache.query(
            KeyConditionExpression=Key('userId').eq(payload["user_id"])
        )
        for data in minutes_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                # "dateTimeUpdated": data['dateTimeUpdated']
            }
            db_table_metric_minute_cache.delete_item(Key=key)


        # delete data in  hourly  cache table
        hourly_cache_queryset = db_table_metric_hourly_cache.query(
            KeyConditionExpression=Key('userId').eq(payload["user_id"])
        )
        for data in hourly_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            db_table_metric_hourly_cache.delete_item(Key=key)


        # delete data in  daily  cache table
        daily_cache_queryset = db_table_metric_daily_cache.query(
            KeyConditionExpression=Key('userId').eq(payload["user_id"])
        )
        for data in daily_cache_queryset['Items']:
            key = {
                "userId": data['userId'],
                "dateTimeUpdated": data['dateTimeUpdated']
            }
            db_table_metric_daily_cache.delete_item(Key=key)

    def test_submit_health_input_invalid_data(self):
        """test with invalid payload (incorrect datetime format)"""

        url = f"{settings.url_query}/submit-health-input"

        payload = {
            "user_id": "-1",
            "datetime_data_collected": "2000-03-12T03:12:24.123Z",
            "data": {"bp_sys": 200, "bp_dia": 90},
        }

        response = requests.post(url, json=payload, headers=headers)
        assert response.status_code == requests.codes.bad_request

        # get response headers
        response_headers = response.headers
        assert (
            response_headers["Access-Control-Allow-Headers"] == "Content-Type"
        ), "incorrect Access-Control-Allow-Headers"
        assert (
            response_headers["Access-Control-Allow-Origin"] == "*"
        ), "incorrect Access-Control-Allow-Origin"
        assert (
            response_headers["Access-Control-Allow-Methods"] == "POST"
        ), "incorrect Access-Control-Allow-Methods"


def test_main_query_data_sync_trends_hourly_single_id():

    url = f"{settings.url_query}/query/data_syncing/trends"

    payload = {
        "start_datetime": "2023-04-03T16:00:00",
        "stop_datetime": "2023-04-04T15:59:59",
        "resolution": "hourly",
        "data_type": "dateTimeSensor",
        "id": "0",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == 200
    return


def test_main_query_data_sync_trends_hourly_multiple_ids():

    url = f"{settings.url_query}/query/data_syncing/trends"

    payload = {
        "start_datetime": "2023-04-03T16:00:00",
        "stop_datetime": "2023-04-04T15:59:59",
        "resolution": "hourly",
        "data_type": "dateTimeSensor",
        "list_of_ids": "0,1,2,3",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == 200
    return


def test_main_query_data_sync_trends_daily_single_id():

    url = f"{settings.url_query}/query/data_syncing/trends"

    payload = {
        "start_datetime": "2023-04-03T16:00:00",
        "stop_datetime": "2023-04-04T15:59:59",
        "resolution": "daily",
        "data_type": "dateTimeSensor",
        "utc_offset": "+08:00",
        "id": "0",
    }

    response = requests.get(url, payload, headers=headers)

    assert response.status_code == 200
    return


def test_main_query_data_sync_trends_daily_multiple_ids():

    url = f"{settings.url_query}/query/data_syncing/trends"

    payload = {
        "start_datetime": "2023-04-03T16:00:00",
        "stop_datetime": "2023-04-04T15:59:59",
        "resolution": "daily",
        "data_type": "dateTimeSensor",
        "utc_offset": "+08:00",
        "list_of_ids": "0,1,2,3",
    }

    response = requests.get(url, payload, headers=headers)
    assert response.status_code == 200
    return


class TestGatewayPing:

    @pytest.fixture(autouse=True)
    def setup(self):
        self.url = f"{settings.url_query}/api/gateway/last-connection"

        self.table = boto3.resource("dynamodb").Table(settings.table_gateway_ping)

        self.data_physical_gateway = {
            "gateway_mac": "abc123",
            "source": "dummy_source",
        }

        self.data_application_gateway = {
            "gateway_mac": "cde123-app",
            "source": "dummy_source",
            "fwVersion": "null",
            "patientId": 0,
        }

    def test_main_physical_gateway_ping(self):

        response = requests.post(
            self.url, json=self.data_physical_gateway, headers=headers
        )
        assert response.status_code == requests.codes.ok

        response_json = response.json()
        self.table.delete_item(
            Key={
                "gateway_mac": self.data_physical_gateway["gateway_mac"],
                "ping_timestamp": response_json["timestamp"],
            }
        )

    def test_main_application_gateway_ping(self):

        response = requests.post(
            self.url, json=self.data_application_gateway, headers=headers
        )
        assert response.status_code == requests.codes.ok

        response_json = response.json()
        self.table.delete_item(
            Key={
                "gateway_mac": self.data_application_gateway["gateway_mac"],
                "ping_timestamp": response_json["timestamp"],
            }
        )


class TestGetProcessInProgressUsers:
    """test get api to return user ids of users whose data are in progress"""


    def clear_test_data(self, user_id, data_source):

        # delete data in  process-in-progress   table

        processing_in_progress_queryset = db_table_processing_in_progress.query(
            KeyConditionExpression=Key("userid_datasource").eq(f"{user_id}#{data_source}")
        )
        for data in processing_in_progress_queryset["Items"]:
            key = {"userid_datasource": data["userid_datasource"], "datetime": data["datetime"]}
            db_table_processing_in_progress.delete_item(Key=key)

    def test_get_process_in_progress_users_hourly(self):
        """test api returns user is when data process is in progress  using hourly resolution"""

        token,header = retreive_token()
        url = f"{settings.url_query}/api/processing"
        user_id = '0'

        data = {
            "user_id": user_id,
            "datetime": "2025-05-21 11:30:00",
            "timestamp_server_received": "2025-05-21 11:30:00",
            "aws_request_id ": "random_aws_lambda_id_em31j312jk3b2i1",
            "timestamp_daily": "2025-05-21 00:00:00",
            "utc_offset  ": "+00:00",
            "timestamp_hourly": "2025-05-21 11:00:00",
            "data_source": "sensor",
            "userid_datasource": "0#sensor",
        }
        db_table_processing_in_progress.put_item(Item=data)


        payload = {
            "user_ids": "0,-1,-2",
            "query_time_start": "2025-05-21T11:00:00",
            "query_time_end": "2025-05-21T11:59:59",
            "resolution": "hourly",
        }

        response = requests.get(url, payload, headers=headers)

        assert response.status_code == requests.codes.ok

        response = response.json()["response"]
        assert (
            "user_in_progress" in response
        ), f"Key '{'user_in_progress'}' not found in response"
        assert response["user_in_progress"] == [user_id], "Mismatch in users in progress"

        self.clear_test_data(user_id,'sensor')


    def test_get_no_process_in_progress_users_hourly(self):
        """test api return [] when no  data process is in progress  using hourly resolution"""

        token,header = retreive_token()
        url = f"{settings.url_query}/api/processing"

        payload = {
            "user_ids": "-1,-2",
            "query_time_start": "2025-05-21T12:00:00",
            "query_time_end": "2025-05-21T12:59:59",
            "resolution": "hourly",
        }

        response = requests.get(url, payload, headers=headers)

        assert response.status_code == requests.codes.ok

        response = response.json()["response"]
        assert (
            "user_in_progress" in response
        ), f"Key '{'user_in_progress'}' not found in response"
        assert response["user_in_progress"] == [], "Mismatch in users in progress"


    def test_get_process_in_progress_users_daily(self):
        """test api returns user is when data process is in progress  using daily resolution"""

        token,header = retreive_token()
        url = f"{settings.url_query}/api/processing"
        user_id = '0'

        data = {
            "user_id": user_id,
            "datetime": "2025-05-21 11:30:00",
            "timestamp_server_received": "2025-05-21 11:30:00",
            "aws_request_id ": "random_aws_lambda_id_em31j312jk3b2i1",
            "timestamp_daily": "2025-05-21 00:00:00",
            "utc_offset  ": "+00:00",
            "timestamp_hourly": "2025-05-21 11:00:00",
            "data_source": "sensor",
            "userid_datasource": "0#sensor",
        }
        db_table_processing_in_progress.put_item(Item=data)

        payload = {
            "user_ids": "0,-1,-2",
            "query_time_start": "2025-05-21T00:00:00",
            "query_time_end": "2025-05-21T23:59:59",
            "resolution": "daily",
        }

        response = requests.get(url, payload, headers=headers)

        assert response.status_code == requests.codes.ok

        response = response.json()["response"]
        assert (
            "user_in_progress" in response
        ), f"Key '{'user_in_progress'}' not found in response"
        assert response["user_in_progress"] == [user_id], "Mismatch in users in progress"

        self.clear_test_data(user_id,'sensor')


    def test_get_no_process_in_progress_users_daily(self):
        """test api return [] when no  data process is in progress using daily resolution"""

        token,header = retreive_token()
        url = f"{settings.url_query}/api/processing"

        payload = {
            "user_ids": "-1,-2",
            "query_time": "2025-05-22T00:00:00",
            "query_time_start": "2025-05-22T00:00:00",
            "query_time_end": "2025-05-22T23:59:59",
            "resolution": "daily",
        }

        response = requests.get(url, payload, headers=headers)

        assert response.status_code == requests.codes.ok

        response = response.json()["response"]
        assert (
            "user_in_progress" in response
        ), f"Key '{'user_in_progress'}' not found in response"
        assert response["user_in_progress"] == [], "Mismatch in users in progress"


class TestOtherDeviceReadingSubmission:

    def test_bp_device_submission(self):
        '''
        test submmission of reading from BP device
        '''

        url = f"{settings.url_query}/api/data/other/bp-device"

        user_id = "0"
        payload = {
          "userId": user_id,
          "bloodPressureSystolic": 120,
          "bloodPressureDiastolic": 85,
          "deviceId": "dummy_device_id"
        }

        valid_headers = {"Referer": settings.VALID_REFERER[0]}

        response = requests.post(url, json=payload, headers=valid_headers)

        assert response.status_code == requests.codes.ok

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

        min_cache_items = db_table_metric_minute_cache.query(
            KeyConditionExpression=Key("userId").eq(user_id),
        )

        for item in min_cache_items['Items']:

            db_table_metric_minute_cache.delete_item(
                Key={
                    "userId": item["userId"],
                }
            )

class TestGetBPDeviceData:
    """test get api to return bp device data"""
 
    def test_get_bp_device_data(self):
        """test get api to return bp device data"""
 
        token,header = retreive_token()
        url = f"{settings.url_query}/query/spot/bp-device"
        payload = {
            "user_id": "0",
            "stop_datetime": "2023-02-08T22:13:00",
        }
 
        response = requests.get(url, payload, headers=headers)

        assert response.status_code == requests.codes.ok

class TestThirdPartyIntegrationAPI:
    """test  api of third party integration"""
 
    def test_third_party_integration(self):
        """test  api of third party integration"""
 
        token,header = retreive_token()
        url = f"{settings.url_query}/api/vitals/readings"
        payload = {
            "userid": '2157',
            "start": "2025-03-05T05:45:28",
            "end": "2025-03-05T08:45:28",
            "page": 1,
            "limit": 1,
        }
 
        response = requests.get(url, payload, headers=headers)

        assert response.status_code == requests.codes.ok



if __name__ == "__main__":
    TestUpload().test_upload_with_valid_token()
    TestUpload().test_upload_referer_param()
    TestUpload().test_upload_with_invalid_token()
    test_query_spot()
    test_query_list_minutes()
    test_query_list_daily()
    test_query_trend_minutes()
    test_query_trend_hourly()
    test_query_trend_daily()
    test_query_data_syncing()
    test_query_trend_minutes_multiple_ids()
    test_query_trend_hourly_multiple_ids()
    test_query_trend_daily_multiple_ids()
    test_main_export_1()  # expect status code 200; query "minutes" trend
    test_main_export_2()  # expect status code 200; query "minute" trend
    test_main_export_3()  # expect status code 400; query invalid paramters
    TestSubmitHealthInput().test_submit_health_input_valid_data()  # test with valid payload
    TestSubmitHealthInput().test_submit_health_input_invalid_data()  # test with invalid payload (incorrect datetime format)
    test_main_query_data_sync_trends_hourly_single_id()
    test_main_query_data_sync_trends_hourly_multiple_ids()
    test_main_query_data_sync_trends_daily_single_id()
    test_main_query_data_sync_trends_daily_multiple_ids()
    TestGatewayPing().test_main_physical_gateway_ping()
    TestGatewayPing().test_main_application_gateway_ping()
    TestGetProcessInProgressUsers().test_get_process_in_progress_users_hourly()
    TestGetProcessInProgressUsers().test_get_no_process_in_progress_users_hourly()
    TestGetProcessInProgressUsers().test_get_process_in_progress_users_daily()
    TestGetProcessInProgressUsers().test_get_no_process_in_progress_users_daily()
    TestOtherDeviceReadingSubmission().test_bp_device_submission()
    TestGetBPDeviceData().test_get_bp_device_data()
    TestThirdPartyIntegrationAPI().test_third_party_integration()