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
    table_processing_in_progress
    )
from all_functions import main_submit_health_input
from tests.unit.utils import InitContext

from configs import secrets

# %% carete table object
db_health_input = boto3.resource("dynamodb").Table(table_health_input_name)
db_minute_cache = boto3.resource("dynamodb").Table(table_metric_minutes_cache)
db_table_processing_in_progress = boto3.resource("dynamodb").Table(table_processing_in_progress)
# %% Test cases


class TestHealthInputUpload:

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

    def test_health_input_valid_with_authentication(self):
        dummy_data = {
            "user_id": "0",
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
        response["body"] = json.loads(response["body"])

        assert response["statusCode"] == 200, "status code is not 200."

        db_health_input.delete_item(
            Key={
                "user_id": dummy_data["user_id"],
                "datetime": dummy_data["datetime_data_collected"].replace("T", " "),
            }
        )

        process_in_progress_data = db_table_processing_in_progress.query(
            KeyConditionExpression=Key('userid_datasource').eq(f"{dummy_data['user_id']}#health_input"),
        )
        items = process_in_progress_data.get('Items', [])
        for item in items:
            key_to_delete = {
                'userid_datasource': item['userid_datasource'],
                'datetime': item['datetime']
            }
            db_table_processing_in_progress.delete_item(Key=key_to_delete)


    def test_health_input_valid_partial_update(self):
        dummy_data_1 = {
            "user_id": "0",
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
        dummy_data_2 = {
            "user_id": "0",
            "datetime_data_collected": "2000-08-09T04:55:00",
            "data": {
                "bp_sys": 135,
                "bp_dia": 115,
                "weight": None,
                "blood_sugar": 6,
                "rr": None,
                "hr": None,
                "spo2": None,
                "body_temperature": 37,
            },

        }
        event = {"body": json.dumps(dummy_data_1)}
        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}
        keys_in_db = ["data_bp_sys", "data_bp_dia", "data_weight", "data_blood_sugar", "data_rr", "data_hr", "data_spo2", "data_body_temp"]

        response = main_submit_health_input.lambda_handler(event, InitContext())
        response["body"] = json.loads(response["body"])

        assert response["statusCode"] == 200, "status code is not 200."

        minute_entry = db_minute_cache.query(
            KeyConditionExpression=Key(db_primary_key).eq(dummy_data_1["user_id"])
        )
        assert minute_entry["Count"] > 0, "data was not found in db"
        minute_entry = minute_entry['Items'][0]

        health_entry = db_health_input.query(
            KeyConditionExpression=Key("user_id").eq(dummy_data_1["user_id"]) & Key("datetime").eq(dummy_data_1["datetime_data_collected"].replace("T", " "))
        )

        assert health_entry["Count"] > 0, "data was not found in db"
        health_entry = health_entry['Items'][0]

        # Convert all to string for comparison to workaround the Decimal return value issue
        in_db = {key: value for key, value in health_entry.items() if key in keys_in_db}
        uploaded = {
            "data_bp_sys": Decimal(dummy_data_1["data"]["bp_sys"]),
            "data_bp_dia": Decimal(dummy_data_1["data"]["bp_dia"]),
            "data_weight": Decimal(dummy_data_1["data"]["weight"]),
            "data_blood_sugar": Decimal(dummy_data_1["data"]["blood_sugar"]),
            "data_rr": Decimal(dummy_data_1["data"]["rr"]),
            "data_hr": Decimal(dummy_data_1["data"]["hr"]),
            "data_spo2": Decimal(dummy_data_1["data"]["spo2"]),
            "data_body_temp": Decimal("{:.{}f}".format(dummy_data_1["data"]["body_temperature"],1))
        }

        assert uploaded == in_db, "uploaded data doesn't match with data in db health input table"

        keys = ["manual_" + key for key in keys_in_db]
        keys.extend(["datetime_manual_" + key for key in keys_in_db])
        in_db = {key: minute_entry[key] for key in keys}
        uploaded = {"manual_" + key: value for key, value in uploaded.items()}
        uploaded.update({"datetime_" + key: dummy_data_1["datetime_data_collected"].replace("T", " ") for key in uploaded})

        assert uploaded == in_db, "data in DB minutes cache does not match expected value"

        ## Partially updating health data

        event["body"] = json.dumps(dummy_data_2)
        response = main_submit_health_input.lambda_handler(event, InitContext())
        response["body"] = json.loads(response["body"])

        assert response["statusCode"] == 200, "status code is not 200."

        minute_entry = db_minute_cache.query(
            KeyConditionExpression=Key(db_primary_key).eq(dummy_data_1["user_id"])
        )
        assert minute_entry["Count"] > 0, "data was not found in db"
        minute_entry = minute_entry['Items'][0]

        health_entry = db_health_input.query(
            KeyConditionExpression=Key("user_id").eq(dummy_data_2["user_id"]) & Key("datetime").eq(dummy_data_2["datetime_data_collected"].replace("T", " "))
        )

        assert health_entry["Count"] > 0, "data was not found in db"
        health_entry = health_entry['Items'][0]

        # Convert all to string for comparison to workaround the Decimal return value issue
        in_db = {key: value for key, value in health_entry.items() if key in keys_in_db}
        uploaded_2 = {
            "data_bp_sys": Decimal(dummy_data_2["data"]["bp_sys"]),
            "data_bp_dia": Decimal(dummy_data_2["data"]["bp_dia"]),
            "data_weight": None,
            "data_blood_sugar": Decimal(dummy_data_2["data"]["blood_sugar"]),
            "data_rr": None,
            "data_hr": None,
            "data_spo2": None,
            "data_body_temp": Decimal("{:.{}f}".format(dummy_data_2["data"]["body_temperature"],1))
        }

        assert uploaded_2 == in_db, "uploaded data doesn't match with data in db health input table"

        in_db = {key: minute_entry[key] for key in keys}
        uploaded.update({"manual_" + key: value for key, value in uploaded_2.items() if value})
        uploaded.update({"datetime_manual_" + key: dummy_data_2["datetime_data_collected"].replace("T", " ") for key, value in uploaded_2.items() if value})

        assert uploaded == in_db, "data in DB minutes cache does not match expected value"

        db_health_input.delete_item(
            Key={
                "user_id": dummy_data_1["user_id"],
                "datetime": dummy_data_1["datetime_data_collected"].replace("T", " "),
            }
        )

        db_health_input.delete_item(
            Key={
                "user_id": dummy_data_2["user_id"],
                "datetime": dummy_data_2["datetime_data_collected"].replace("T", " "),
            }
        )

        process_in_progress_data = db_table_processing_in_progress.query(
            KeyConditionExpression=Key('userid_datasource').eq(f"{dummy_data_1['user_id']}#health_input"),
        )
        items = process_in_progress_data.get('Items', [])
        for item in items:
            key_to_delete = {
                'userid_datasource': item['userid_datasource'],
                'datetime': item['datetime']
            }
            db_table_processing_in_progress.delete_item(Key=key_to_delete)

        process_in_progress_data = db_table_processing_in_progress.query(
            KeyConditionExpression=Key('userid_datasource').eq(f"{dummy_data_2['user_id']}#health_input"),
        )
        items = process_in_progress_data.get('Items', [])
        for item in items:
            key_to_delete = {
                'userid_datasource': item['userid_datasource'],
                'datetime': item['datetime']
            }
            db_table_processing_in_progress.delete_item(Key=key_to_delete)


    def test_health_input_valid_without_authentication(self):
        dummy_data = {
            "user_id": "0",
            "datetime_data_collected": "2000-08-10T04:41:53",
            "data": {
                "bp_dia": 90,
                "bp_sys": 80,
                "weight": 23.5,
                "blood_sugar": None,
            },
        }
        event = {"body": json.dumps(dummy_data)}

        response = main_submit_health_input.lambda_handler(event, InitContext())
        response["body"] = json.loads(response["body"])

        assert response["statusCode"] == 500, "status code is not 500."

        db_health_input.delete_item(
            Key={
                "user_id": dummy_data["user_id"],
                "datetime": dummy_data["datetime_data_collected"].replace("T", " "),
            }
        )

        process_in_progress_data = db_table_processing_in_progress.query(
            KeyConditionExpression=Key('userid_datasource').eq(f"{dummy_data['user_id']}#health_input"),
        )
        items = process_in_progress_data.get('Items', [])
        for item in items:
            key_to_delete = {
                'userid_datasource': item['userid_datasource'],
                'datetime': item['datetime']
            }
            db_table_processing_in_progress.delete_item(Key=key_to_delete)

    def test_health_input_missing_input_with_authentication(self):
        dummy_data = {
            "user_id": "0",
            "datetime_data_collected": "2000-08-10T04:41:53",
            "data": {
                "bp_dia": 90,
                "bp_sys": 80,
                "weight": 23.5,
                "blood_sugar": None,
            },
        }
        event = {"body": json.dumps(dummy_data)}
        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}

        response = main_submit_health_input.lambda_handler(event, InitContext())
        response["body"] = json.loads(response["body"])

        assert response["statusCode"] == 400, "status code is not 400."

        db_health_input.delete_item(
            Key={
                "user_id": dummy_data["user_id"],
                "datetime": dummy_data["datetime_data_collected"].replace("T", " "),
            }
        )

        process_in_progress_data = db_table_processing_in_progress.query(
            KeyConditionExpression=Key('userid_datasource').eq(f"{dummy_data['user_id']}#health_input"),
        )
        items = process_in_progress_data.get('Items', [])
        for item in items:
            key_to_delete = {
                'userid_datasource': item['userid_datasource'],
                'datetime': item['datetime']
            }
            db_table_processing_in_progress.delete_item(Key=key_to_delete)

    def test_health_input_valid_none_input_with_authentication(self):
        dummy_data = {
            "user_id": "0",
            "datetime_data_collected": "2000-08-09T04:41:53",
            "data": {
                "bp_dia": None,
                "bp_sys": None,
                "weight": None,
                "blood_sugar": None,
                "rr": None,
                "hr": None,
                "spo2": None,
                "body_temperature": None,
            },
        }
        event = {"body": json.dumps(dummy_data)}
        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}

        response = main_submit_health_input.lambda_handler(event, InitContext())
        response["body"] = json.loads(response["body"])

        assert response["statusCode"] == 200, "status code is not 200."

        db_health_input.delete_item(
            Key={
                "user_id": dummy_data["user_id"],
                "datetime": dummy_data["datetime_data_collected"].replace("T", " "),
            }
        )

        process_in_progress_data = db_table_processing_in_progress.query(
            KeyConditionExpression=Key('userid_datasource').eq(f"{dummy_data['user_id']}#health_input"),
        )
        items = process_in_progress_data.get('Items', [])
        for item in items:
            key_to_delete = {
                'userid_datasource': item['userid_datasource'],
                'datetime': item['datetime']
            }
            db_table_processing_in_progress.delete_item(Key=key_to_delete)

if __name__ == "__main__":
    TestHealthInputUpload().test_health_input_valid_with_authentication()
    TestHealthInputUpload().test_health_input_valid_without_authentication()
    TestHealthInputUpload().test_health_input_missing_input_with_authentication()
    TestHealthInputUpload().test_health_input_valid_none_input_with_authentication()
