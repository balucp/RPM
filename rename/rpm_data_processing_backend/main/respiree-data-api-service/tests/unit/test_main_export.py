import json
import os
import sys
from pathlib import Path
import requests
from urllib.parse import quote
import pytest
import boto3
import re
from datetime import datetime, timezone, timedelta
from urllib.parse import unquote

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions import main_export
from all_functions.lib_settings import UI_URL_REST_API_BASE, table_data, bucket_name

from tests.unit.utils import delete_s3object, delete_record_from_table, get_utc_offset

from tests.unit.utils import (
    convert_floats_to_decimals
)
from all_functions.lib_settings import *

from configs import secrets

db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_table_metric_hourly_cache = boto3.resource("dynamodb").Table(table_metric_hourly_cache)
db_table_metric_daily_cache = boto3.resource("dynamodb").Table(table_metric_daily_cache)
db_table_device_readings = boto3.resource("dynamodb").Table(table_device_readings)

# %% get token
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


# %% function

def get_expected_filename_pattern(event):

    queryParams = event['params']['querystring']
    startDateTime = queryParams['startTime']
    stopDateTime = queryParams['endTime']
    OrganisationName = queryParams.get('organisationName', '').strip()
    users = json.loads(unquote(queryParams['users']))
    utc_offsets = [get_utc_offset(str(x['utc_offset'])) for x in users]
    utc_startDateTime = datetime.fromisoformat(startDateTime).replace(tzinfo=timezone.utc)
    utc_stopDateTime = datetime.fromisoformat(stopDateTime).replace(tzinfo=timezone.utc)
    offset = timezone(timedelta(hours=utc_offsets[0]['hours'], minutes=utc_offsets[0]['minutes']))
    local_startDateTime = utc_startDateTime.astimezone(offset)
    local_stopDateTime = utc_stopDateTime.astimezone(offset)
    date_range = f"{local_startDateTime.strftime('%d%m%Y %H_%M_%S')} to {local_stopDateTime.strftime('%d%m%Y %H_%M_%S')}"
    if OrganisationName:
        pattern = f"tmp_download/Respiree_PatientVitals_{OrganisationName}_{date_range}.xlsx"
    else:
        pattern = f"tmp_download/Respiree_PatientVitals_{date_range}.xlsx"

    pattern = pattern.replace(" ", "%20")

    return pattern


def find_pattern(pattern, string):
    # Regular expression pattern to match expression
    match = re.search(pattern, string)
    matched_pattern = match.group(0)
    return matched_pattern


# %% init params
db_table_data = boto3.resource("dynamodb").Table(table_data)


# %% test cases
class TestExport:

    @pytest.fixture(scope="session")
    def setup_teardown_seeion(self):

        # setup code
        data_input = {
            "userId": "-1",
            "dateTime": "1999-01-02 00:00:01",
            "dashboardMode": "RR",
            "RR": 10,
            "HR": 50,
            "SpO2": 100,
        }

        db_table_data.put_item(Item=data_input)

        yield

        # teardown code

        # delete dummy data in the DB
        delete_record_from_table(
            db_table_data,
            data_input["userId"],
            date_time=data_input["dateTime"],
            sort_key="dateTime",
        )

    def test_minutes_valid(self):

        event = {
            "path": "/dev/export/processed",
            "queryStringParameters": {
                "users": quote(r'[{"username":"dummy","id":-1,"utc_offset":"+08:00"}]'),
                "data": "RR,HR",
                "startTime": "1999-01-02T00:00:00",
                "endTime": "1999-01-02T00:00:02",
                "resolution": "minutes",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_export.lambda_handler(event, None)

        assert response["statusCode"] == 200, "statusCode is unexpected"
        assert "body" in response, "key 'body' is not in the response"

        # delete file in s3
        filename_pattern = get_expected_filename_pattern(event)
        filepath = find_pattern(filename_pattern, response["body"])
        filepath = filepath.replace("%3A", ":")
        delete_s3object(bucket_name, filepath)

    def test_hourly_valid(self):

        event = {
            "path": "/dev/export/processed",
            "queryStringParameters": {
                "users": quote(r'[{"username":"dummy","id":-1,"utc_offset":"+08:00"}]'),
                "data": "RR,HR",
                "startTime": "1999-01-02T00:00:00",
                "endTime": "1999-01-02T02:00:00",
                "resolution": "hourly",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_export.lambda_handler(event, None)

        assert response["statusCode"] == 200, "statusCode is unexpected"
        assert "body" in response, "key 'body' is not in the response"

        # delete file in s3
        filename_pattern = get_expected_filename_pattern(event)
        filepath = find_pattern(filename_pattern, response["body"])
        filepath = filepath.replace("%3A", ":")
        delete_s3object(bucket_name, filepath)

    def test_daily_valid(self):

        event = {
            "path": "/dev/export/processed",
            "queryStringParameters": {
                "users": quote(r'[{"username":"dummy","id":-1,"utc_offset":"+08:00"}]'),
                "data": "RR,HR",
                "startTime": "1999-01-01T16:00:00",
                "endTime": "1999-01-03T16:00:00",
                "resolution": "daily",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_export.lambda_handler(event, None)

        assert response["statusCode"] == 200, "statusCode is unexpected"
        assert "body" in response, "key 'body' is not in the response"

        # delete file in s3
        filename_pattern = get_expected_filename_pattern(event)
        filepath = find_pattern(filename_pattern, response["body"])
        filepath = filepath.replace("%3A", ":")
        delete_s3object(bucket_name, filepath)

    def test_minutes_invalid_missing_data(self):

        event = {
            "path": "/dev/export/processed",
            "queryStringParameters": {
                "users": quote(r'[{"username":"dummy","id":-1,"utc_offset":"+08:00"}]'),
                "startTime": "1999-01-02T00:00:00",
                "endTime": "1999-01-02T00:00:02",
                "resolution": "minutes",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_export.lambda_handler(event, None)

        assert response["statusCode"] == 400, "statusCode is unexpected"
        assert "body" in response, "key 'body' is not in the response"

    def test_hourly_invalid_missing_data(self):

        event = {
            "path": "/dev/export/processed",
            "queryStringParameters": {
                "users": quote(r'[{"username":"dummy","id":-1,"utc_offset":"+08:00"}]'),
                "startTime": "1999-01-02T00:00:00",
                "endTime": "1999-01-02T02:00:00",
                "resolution": "hourly",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_export.lambda_handler(event, None)

        assert response["statusCode"] == 400, "statusCode is unexpected"
        assert "body" in response, "key 'body' is not in the response"

    def test_daily_invalid_missing_data(self):

        event = {
            "path": "/dev/export/processed",
            "queryStringParameters": {
                "users": quote(r'[{"username":"dummy","id":-1,"utc_offset":"+08:00"}]'),
                "startTime": "1999-01-01T16:00:00",
                "endTime": "1999-01-03T16:00:00",
                "resolution": "daily",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_export.lambda_handler(event, None)

        assert response["statusCode"] == 400, "statusCode is unexpected"
        assert "body" in response, "key 'body' is not in the response"

    def test_export_processed_with_org_name(self):

        event = {
            "path": "/dev/export/processed",
            "queryStringParameters": {
                "users": quote(r'[{"username":"dummy","id":-1,"utc_offset":"+08:00"}]'),
                "data": "RR,HR",
                "organisationName": "Test Organisation",
                "startTime": "1999-01-02T00:00:00",
                "endTime": "1999-01-02T00:00:02",
                "resolution": "minutes",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_export.lambda_handler(event, None)

        assert response["statusCode"] == 200, "statusCode is unexpected"
        assert "body" in response, "key 'body' is not in the response"

        # delete file in s3
        filename_pattern = get_expected_filename_pattern(event)
        encoded_org = quote(event["queryStringParameters"]["organisationName"])
        assert encoded_org in filename_pattern, f"Encoded organisation name '{encoded_org}' not found in filename pattern"

        filepath = find_pattern(filename_pattern, response["body"])
        filepath = filepath.replace("%3A", ":")
        delete_s3object(bucket_name, filepath)


    def test_filename(self):

        event = {
            "path": "/dev/export/processed",
            "queryStringParameters": {
                "users": quote(r'[{"username":"orgreporttestpatientsubm2","id":0,"utc_offset":"+08:00"}]'),
                "data": "RR,HR",
                "startTime": "2025-07-14T16:00:00",
                "endTime": "2025-07-16T11:49:51",
                "resolution": "minutes",
                "organisationName": "ORG REPORT TEST",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_export.lambda_handler(event, None)

        assert response["statusCode"] == 200, "statusCode is unexpected"
        assert "body" in response, "key 'body' is not in the response"

        # delete file in s3
        filename_pattern = get_expected_filename_pattern(event)
        filepath = find_pattern(filename_pattern, response["body"])
        filepath = filepath.replace("%3A", ":")
        delete_s3object(bucket_name, filepath)

        expected_filename = filepath.replace('tmp_download/','')
        assert expected_filename in response['body'], f"'{expected_filename}' not found in '{response['body']}'"



class TestMinuteExportData:

    @pytest.fixture(autouse=True)
    def setup(self):

        self.manual_data = [
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:42",
                "datetime_server_received": "2001-07-08 13:01:42",
                "data_bp_sys": "90",
                "data_hr": "78",
            },
            {
                "user_id": "-3",
                "datetime": "2001-07-08 13:01:39",
                "datetime_server_received": "2001-07-08 13:01:39",
                "data_rr": "31",
                "data_bp_sys": "95",
            },
        ]

        # Inject dummy data to DB
        for data in self.manual_data:
            converted_data = convert_floats_to_decimals(data)
            db_table_health_input.put_item(Item=converted_data)


        self.bp_data = [
            {
                "pk": "-3#bp-device",
                "datetime": "2001-07-08 13:01:42",
                "bp_sys": "11",
                "bp_dia": "10",
            },
            {
                "pk": "-3#bp-device",
                "datetime": "2001-07-08 13:01:40",
                "bp_sys": "22",
                "bp_dia": "20",
            },
        ]

        # Inject dummy data to DB
        for data in self.bp_data:
            converted_data = convert_floats_to_decimals(data)
            db_table_device_readings.put_item(Item=converted_data)



        yield

        # teardown code
        for data in self.manual_data:

            #delete manual health  data
            db_table_health_input.delete_item(
                Key={
                    "user_id": data["user_id"],
                    "datetime": data["datetime"]
                }
            )


        # teardown code
        for data in self.bp_data:

            #delete manual health  data
            db_table_device_readings.delete_item(
                Key={
                    "pk": data["pk"],
                    "datetime": data["datetime"]
                }
            )


    def test_export_manual_health_inputs(self):

        event = {
            "path": "/dev/export/processed",
            "queryStringParameters": {
                "users": quote(r'[{"username":"xxx","id":"-3","utc_offset":"+05:30"},{"username":"yyy","id":"-30","utc_offset":"+05:30"}]'),
                "data": "RR,dutyCycle,tidal depth,HR,skinTemp,Spo2,skinContact,activity,ews,flag,wellness_stress,sleep_duration_seconds,signal_quality_status,HR_manual,RR_manual,Spo2_manual,body_temperature_manual,BP_systolic_manual,BP_diastolic_manual,blood_sugar,BP_diastolic,BP_systolic,weight",
                "startTime": "2001-07-08T12:50:42",
                "endTime": "2001-07-08T13:10:42",
                "resolution": "minutes",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_export.lambda_handler(event, None)

        assert response["statusCode"] == 200, "statusCode is unexpected"
        assert "body" in response, "key 'body' is not in the response"

        # delete file in s3
        filename_pattern = get_expected_filename_pattern(event)
        filepath = find_pattern(filename_pattern, response["body"])
        filepath = filepath.replace("%3A", ":")
        delete_s3object(bucket_name, filepath)

class TestHourlyExportData:

    @pytest.fixture(autouse=True)
    def setup(self):
        user_id ='-3'
        self.cache_data = [
            {
                "userId": user_id,
                "dateTimeUpdated": "2001-07-08 13:00:00",
                "BP_Sys": 101,
                "BP_Dia": 61,
                "weight": 67,
                "blood_sugar": 5.6,
                "RR": 33,
                "HR": 56,
                "SpO2": 97,
                "body_temperature": 37.3,            
                "activity": 10,           
            }
        ]

        # Inject dummy data to DB
        for data in self.cache_data:
            converted_data = convert_floats_to_decimals(data)
            db_table_metric_hourly_cache.put_item(Item=converted_data)

        yield

        # teardown code
        for data in self.cache_data:

            #delete cache  data
            db_table_metric_hourly_cache.delete_item(
                Key={
                    "userId": data["userId"],
                    "dateTimeUpdated": data["dateTimeUpdated"]
                }
            )


    def test_export_manual_health_inputs(self):

        event = {
            "path": "/dev/export/processed",
            "queryStringParameters": {
                "users": quote(r'[{"username":"xxx","id":"-3","utc_offset":"+00:00"},{"username":"yyy","id":"-4","utc_offset":"+05:30"},{"username":"zzz","id":"-5","utc_offset":"+08:00"}]'),
                "data": "RR,dutyCycle,tidal depth,HR,skinTemp,Spo2,skinContact,activity,ews,flag,wellness_stress,sleep_duration_seconds,signal_quality_status",
                "startTime": "2001-07-08T10:00:00",
                "endTime": "2001-07-08T15:00:00",
                "resolution": "hourly",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_export.lambda_handler(event, None)

        assert response["statusCode"] == 200, "statusCode is unexpected"
        assert "body" in response, "key 'body' is not in the response"

        # delete file in s3
        filename_pattern = get_expected_filename_pattern(event)
        filepath = find_pattern(filename_pattern, response["body"])
        filepath = filepath.replace("%3A", ":")
        delete_s3object(bucket_name, filepath)


class TestDailyExportData:

    @pytest.fixture(autouse=True)
    def setup(self):
        user_id ='-3'
        self.cache_data = [
            {
                "userId": user_id,
                "dateTimeUpdated": "2001-07-08 00:00:00",
                "BP_Sys": 101,
                "BP_Dia": 61,
                "weight": 67,
                "blood_sugar": 5.6,
                "RR": 33,
                "HR": 56,
                "SpO2": 97,
                "body_temperature": 37.3,            
                "activity": 10,           
            }
        ]

        # Inject dummy data to DB
        for data in self.cache_data:
            converted_data = convert_floats_to_decimals(data)
            db_table_metric_daily_cache.put_item(Item=converted_data)

        yield

        # teardown code
        for data in self.cache_data:

            #delete cache  data
            db_table_metric_daily_cache.delete_item(
                Key={
                    "userId": data["userId"],
                    "dateTimeUpdated": data["dateTimeUpdated"]
                }
            )


    def test_export_manual_health_inputs(self):

        event = {
            "path": "/dev/export/processed",
            "queryStringParameters": {
                "users": quote(r'[{"username":"xxx","id":"-3","utc_offset":"+00:00"},{"username":"yyy","id":"-30","utc_offset":"+05:30"},{"username":"zzz","id":"-40","utc_offset":"+08:00"}]'),
                "data": "RR,dutyCycle,tidal depth,HR,skinTemp,Spo2,skinContact,activity,ews,flag,wellness_stress,sleep_duration_seconds,signal_quality_status",
                "startTime": "2001-07-02T09:00:00",
                "endTime": "2001-07-10T09:00:00",
                "resolution": "daily",
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_export.lambda_handler(event, None)

        assert response["statusCode"] == 200, "statusCode is unexpected"
        assert "body" in response, "key 'body' is not in the response"

        # delete file in s3
        filename_pattern = get_expected_filename_pattern(event)
        filepath = find_pattern(filename_pattern, response["body"])
        filepath = filepath.replace("%3A", ":")
        delete_s3object(bucket_name, filepath)

if __name__ == "__main__":
    TestExport().test_minutes_valid()
    TestExport().test_hourly_valid()
    TestExport().test_daily_valid()
    TestExport().test_minutes_invalid_missing_data()
    TestExport().test_hourly_invalid_missing_data()
    TestExport().test_daily_invalid_missing_data()
    TestExport().test_export_processed_with_org_name()
    TestExport().test_filename()
    TestMinuteExportData().test_export_manual_health_inputs()
    TestHourlyExportData().test_export_manual_health_inputs()
    TestDailyExportData().test_export_manual_health_inputs()