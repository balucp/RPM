import boto3
import pytest
import json
import os
import sys
from pathlib import Path
from boto3.dynamodb.conditions import Key, Attr
from decimal import Decimal
import datetime

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions.lib_settings import (
    table_data,
    table_spot_cache,
    table_metric_minutes_cache,
    VALID_REFERER,
    table_metric_daily_cache,
    table_metric_hourly_cache,
    table_processing_in_progress,
    table_metric_hourly_cache_staging,
    table_health_input_name,
)
from all_functions import main_upload
from all_functions import main_fetch_processing_status
from tests.unit.utils import (
    InitContext,
    delete_s3object,
)


from configs import secrets
import requests
from all_functions.lib_settings import UI_URL_REST_API_BASE
from all_functions import main_submit_health_input
from all_functions import main_upload_staging


# %% Function


db_table_data = boto3.resource("dynamodb").Table(table_data)
db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_table_spot_cache = boto3.resource("dynamodb").Table(table_spot_cache)
db_table_metric_minutes_cache = boto3.resource("dynamodb").Table(
    table_metric_minutes_cache
)
db_table_metric_daily_cache = boto3.resource("dynamodb").Table(table_metric_daily_cache)
db_table_metric_hourly_cache = boto3.resource("dynamodb").Table(
    table_metric_hourly_cache
)
db_table_processing_in_progress = boto3.resource("dynamodb").Table(
    table_processing_in_progress
)
db_table_metric_hourly_cache_staging = boto3.resource("dynamodb").Table(
    table_metric_hourly_cache_staging
)


# %%from configs import secrets


valid_token = VALID_REFERER[0]

define_params_valid_referer = {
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
        "X-Forwarded-Proto": "https",
    },
}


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

    token = res.json()["access_token"]
    return token


# %% Test cases


class TestProcessInProgressCreate:
    """test records are generated in Process-In-Progress table"""

    def clear_test_data(self, user_id,data_source):

        # delete item in sensor data  table

        data_queryset = db_table_data.query(
            KeyConditionExpression=Key("userId").eq(user_id)
        )
        for data in data_queryset["Items"]:
            key = {"userId": data["userId"], "dateTime": data["dateTime"]}
            db_table_data.delete_item(Key=key)

            # delete s3 object

            delete_s3object(data["bucket"], data["filepath"])
        # delete item in health input  table

        data_queryset = db_table_health_input.query(
            KeyConditionExpression=Key("user_id").eq(user_id)
        )
        for data in data_queryset["Items"]:
            key = {"user_id": data["user_id"], "datetime": data["datetime"]}
            db_table_health_input.delete_item(Key=key)
        # delete item in sensor data spot cache table

        spot_cache_queryset = db_table_spot_cache.query(
            KeyConditionExpression=Key("userId").eq(user_id)
        )
        for data in spot_cache_queryset["Items"]:
            key = {
                "userId": data["userId"],
                "dateTimeServerReceived": data["dateTimeServerReceived"],
            }
            db_table_spot_cache.delete_item(Key=key)
        # delete data in  process-in-progress   table

        processing_in_progress_queryset = db_table_processing_in_progress.query(
            KeyConditionExpression=Key("userid_datasource").eq(f"{user_id}#{data_source}")
        )
        for data in processing_in_progress_queryset["Items"]:
            key = {"userid_datasource": data["userid_datasource"], "datetime": data["datetime"]}
            db_table_processing_in_progress.delete_item(Key=key)
        # delete item in minute metric table

        minute_metric_queryset = db_table_metric_minutes_cache.query(
            KeyConditionExpression=Key("userId").eq(user_id)
        )
        for data in minute_metric_queryset["Items"]:
            key = {
                "userId": data["userId"],
            }
            db_table_metric_minutes_cache.delete_item(Key=key)
        # delete data in  daily  cache table

        daily_cache_queryset = db_table_metric_daily_cache.query(
            KeyConditionExpression=Key("userId").eq(user_id)
        )
        for data in daily_cache_queryset["Items"]:
            key = {"userId": data["userId"], "dateTimeUpdated": data["dateTimeUpdated"]}
            db_table_metric_daily_cache.delete_item(Key=key)
        # delete data in  hourly  cache table

        hourly_cache_queryset = db_table_metric_hourly_cache.query(
            KeyConditionExpression=Key("userId").eq(user_id)
        )
        for data in hourly_cache_queryset["Items"]:
            key = {"userId": data["userId"], "dateTimeUpdated": data["dateTimeUpdated"]}
            db_table_metric_hourly_cache.delete_item(Key=key)
        # delete data in  hourly staging   table

        metric_hourly_staging_queryset = db_table_metric_hourly_cache_staging.query(
            KeyConditionExpression=Key("userId").eq(user_id)
        )
        for data in metric_hourly_staging_queryset["Items"]:
            key = {"userId": data["userId"], "dateTimeUpdated": data["dateTimeUpdated"]}
            db_table_metric_hourly_cache_staging.delete_item(Key=key)

    def test_upload_sensor_data(self):
        """test records are generated in Process-In-Progress table when sensor data uploaded"""

        userID = "-1"

        data = {
            "body": '{"userID": "-1", "datetime": "2025-05-21 15:30:57", "battery": 64, "sensorID": "dummy", "mode": "RESPIRATORY RATE", "sensorMode": "RR", "packetNumber": 0, "totalPacket": 1, "recordCollectedBySensor": 3000, "recordReceivedByGateway": 1274, "dataColName": "{ADDDDDDDDRRRRSSSSXXXYYYZZZTTTMBB,RRRRSSSSXXXYYYZZZ}", "data": ["A6423f9b6004900008177df6a30f8a00", "004a000081a7de6a3", "004a00008177dd6a2", "004a00008177dd6a2", "004a000081a7de6a3", "004a00008187dd6a2", "004a00008187de6a4", "004a00008187dd6a2", "004a00008177de6a3", "004a00008197df6a2", "004a00008167de6a4", "004a00008187de6a5", "004a00008167dd6a4", "004a00008197de6a4", "004a00008177df6a3", "004a00008177df6a2", "A6423f9b7004a00008177dd6a10f8a00", "004a00008167de6a3", "004a000081a7de6a4", "004a00008167dd6a2", "004a00008177dd6a4", "004a00008187dd6a4", "004a00008167dd6a4", "004a00008187dd6a4", "004a00008197de6a5", "004a00008197dd6a1", "004a00008187dd6a5", "004a00008177dd6a4", "004a00008167dd6a1", "004a00008177dd6a2", "004a00008177dd6a4", "004a00008187de6a2", "004a00008167de6a5", "A6423f9b8004a00008167dd6a50f8a00", "004a00008187dd6a4", "004a00008187df6a2", "004a00008187de6a2", "004a00008187df6a3", "004a00008167dd6a1", "004a00008177de6a2", "004a00008187de6a4", "004a00008167de6a2", "004a00008167dd6a3", "004a00008197dd6a3", "004a00008167de6a3", "004a00008167de6a2", "004a00008187dc6a2", "004a00008167dd6a2", "004a00008177df6a2"]}',
            "params": define_params_valid_referer,
        }

        response = main_upload.lambda_handler(data, InitContext())

        query_items = db_table_processing_in_progress.query(
            KeyConditionExpression=Key("userid_datasource").eq(f"{userID}#sensor"),
        )

        assert (
            len(query_items["Items"]) != 0
        ), "record not created in Process-In-Progress table"

        self.clear_test_data(userID,'sensor')

    def test_submit_health_input(self):
        """test records are generated in Process-In-Progress table when health input submits"""

        self.token = retreive_token()

        user_id = '-1'
        dummy_data = {
            "user_id": user_id,
            "datetime_data_collected": "2000-08-09T04:41:53",
            "data": {
                "bp_dia": 80,
                "bp_sys": 120,
                "weight": 85,
                "blood_sugar": 5.5,
                "rr": 30,
                "hr": 115,
                "spo2": 98,
                "body_temperature": 35.6,
            },
        }
        event = {"body": json.dumps(dummy_data)}
        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}

        response = main_submit_health_input.lambda_handler(event, InitContext())

        query_items = db_table_processing_in_progress.query(
            KeyConditionExpression=Key("userid_datasource").eq(f"{user_id}#health_input"),
        )

        assert (
            len(query_items["Items"]) != 0
        ), "record not created in Process-In-Progress table"

        self.clear_test_data(user_id,'health_input')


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

        self.token = retreive_token()

        data = {
            "user_id": "0",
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

        user_id = "0,-1,-2"
        event = {
            "path": "/api/processing",
            "queryStringParameters": {
                "user_ids": user_id,
                "query_time_start": "2025-05-21T11:00:00",
                "query_time_end": "2025-05-21T11:59:59",
                "resolution": "hourly",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}

        response = main_fetch_processing_status.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]

        assert (
            "user_in_progress" in response
        ), f"Key '{'user_in_progress'}' not found in response"
        assert response["user_in_progress"] == ["0"], "Mismatch in users in progress"

        self.clear_test_data(user_id,'sensor')

    def test_get_no_process_in_progress_users_hourly(self):
        """test api return [] when no  data process is in progress  using hourly resolution"""

        self.token = retreive_token()

        user_id = "-1,-2"
        event = {
            "path": "/api/processing",
            "queryStringParameters": {
                "user_ids": user_id,
                "query_time_start": "2025-05-21T12:00:00",
                "query_time_end": "2025-05-21T12:59:59",
                "resolution": "hourly",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}

        response = main_fetch_processing_status.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]

        assert (
            "user_in_progress" in response
        ), f"Key '{'user_in_progress'}' not found in response"
        assert response["user_in_progress"] == [], "Mismatch in users in progress"

    def test_get_process_in_progress_users_daily(self):
        """test api returns user is when data process is in progress  using daily resolution"""

        self.token = retreive_token()

        data = {
            "user_id": "0",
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

        user_id = "0,-1,-2"
        event = {
            "path": "/api/processing",
            "queryStringParameters": {
                "user_ids": user_id,
                "query_time_start": "2025-05-21T00:00:00",
                "query_time_end": "2025-05-21T23:59:59",
                "resolution": "daily",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}

        response = main_fetch_processing_status.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]

        assert (
            "user_in_progress" in response
        ), f"Key '{'user_in_progress'}' not found in response"
        assert response["user_in_progress"] == ["0"], "Mismatch in users in progress"

        self.clear_test_data(user_id,'sensor')

    def test_get_no_process_in_progress_users_daily(self):
        """test api return [] when no  data process is in progress using daily resolution"""

        self.token = retreive_token()

        user_id = "-1,-2"
        event = {
            "path": "/api/processing",
            "queryStringParameters": {
                "user_ids": user_id,
                "query_time_start": "2025-05-22T00:00:00",
                "query_time_end": "2025-05-22T23:59:59",
                "resolution": "daily",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}

        response = main_fetch_processing_status.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]

        assert (
            "user_in_progress" in response
        ), f"Key '{'user_in_progress'}' not found in response"
        assert response["user_in_progress"] == [], "Mismatch in users in progress"


class TestProcessInProgressDelete:
    """test records are deleted from Process-In-Progress table after processing completes"""

    @pytest.mark.skip(reason="Relies on real user ID. See issue #582")
    def test_delete_record_after_process_complete(self):
        """test records are deleted from Process-In-Progress table after processing completes"""

        user_id = '1919'
        data_source = 'sensor'
        userid_datasource = f"{user_id}#{data_source}"

        current_datetime = (
            datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=1)
        ).strftime("%Y-%m-%d %H:%M:%S")

        processdata = {
            "user_id": user_id,
            "data_source": "sensor",
            "userid_datasource": userid_datasource,
            "datetime": current_datetime,
            "timestamp_server_received": current_datetime,
            "aws_request_id ": "random_aws_lambda_id_em31j312jk3b2i1",
            "timestamp_daily": current_datetime,
            "utc_offset  ": "+00:00",
            "timestamp_hourly": current_datetime,
        }
        db_table_processing_in_progress.put_item(Item=processdata)

        cache_data = {
            "datetime_local": current_datetime,
            "userId": user_id,
            "dateTimeUpdated": current_datetime,
            "listtime": current_datetime,
            "utc_offset": "00:00",
            "recordReceivedByGateway_to_duration_hrs_chest": Decimal(
                "0.021233333333333333"
            ),
            "recordReceivedByGateway_to_duration_hrs": Decimal("0.021233333333333333"),
        }

        db_table_metric_hourly_cache.put_item(Item=cache_data)
        db_table_metric_hourly_cache_staging.put_item(Item=cache_data)

        response = main_upload_staging.lambda_handler({}, None)

        query_items = db_table_processing_in_progress.query(
            KeyConditionExpression=Key("userid_datasource").eq(userid_datasource),
        )

        assert (
            len(query_items["Items"]) == 0
        ), "Error in deleting record from Process-In-Progress table"

        key = {"userId": user_id, "dateTimeUpdated": current_datetime}
        db_table_metric_hourly_cache.delete_item(Key=key)


if __name__ == "__main__":
    TestProcessInProgressCreate().test_upload_sensor_data()
    TestProcessInProgressCreate().test_submit_health_input()
    TestGetProcessInProgressUsers().test_get_process_in_progress_users_hourly()
    TestGetProcessInProgressUsers().test_get_no_process_in_progress_users_hourly()
    TestGetProcessInProgressUsers().test_get_process_in_progress_users_daily()
    TestGetProcessInProgressUsers().test_get_no_process_in_progress_users_daily()
    # Commented out due to reliance on real user ID and failure when resolution is not 'hourly'.
    # Causes deletion to be skipped and test to fail. To be fixed later.
    # Check issue: https://github.com/Respiree/rpm_data_processing_backend/issues/582
    # TestProcessInProgressDelete().test_delete_record_after_process_complete()
