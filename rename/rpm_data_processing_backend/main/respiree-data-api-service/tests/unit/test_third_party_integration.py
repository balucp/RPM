import boto3
import pytest
import json
import os
import sys
import requests
from pathlib import Path
from boto3.dynamodb.conditions import Key, Attr
from decimal import Decimal
import datetime

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions.lib_settings import (
    table_metric_hourly_cache_staging,
)
from all_functions import main_fetch_vital_readings
from all_functions import main_send_data_to_client

from tests.unit.utils import (
    InitContext,
)
from configs import secrets
from all_functions.lib_settings import UI_URL_REST_API_BASE


# %% Function
db_table_staging = boto3.resource("dynamodb").Table(
    table_metric_hourly_cache_staging
)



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

class TestThirdPartyIntegration:
    """test get api to return user ids of users whose data are in progress"""

    def clear_test_data(self, user_id):

        test_data = db_table_staging.query(
            KeyConditionExpression=Key("userId").eq(f"{user_id}#sensor#minutes")
        )
        for data in test_data["Items"]:
            key = {"userId": data["userId"], "dateTimeUpdated": data["dateTimeUpdated"]}
            db_table_staging.delete_item(Key=key)

    def test_get_vital_readings(self):
        """test api to fetch vital reading"""

        self.token = retreive_token()

        data = {
            "userId": "0#sensor#minutes",
            "dateTimeUpdated": "2025-02-15 03:05:25",
            "patient_id": "abcd",
            "rr": 1,
            "hr": 2,
            "spo2": 3,
            "rr_td": 4,
            "rr_dc": 5,
            "skin_temperature": 6,
            "activity": 7,
            "chest_signal_quality": "Good",
            "finger_signal_quality": "Good",
            "finger_skin_contact": "Good",
            "chest_skin_contact": "Good",
            "risk_probability": -1,
            "sensor_name": "AAA",
            "gateway_name": "bbbb",
            "sensor_battery": 33
        }

        db_table_staging.put_item(Item=data)

        user_id = "0,-1,-2"
        event = {
            "path": "/api/vitals/readings",
            "queryStringParameters": {
                "userid": user_id,
                "start": "2025-02-15T01:05:25",
                "end": "2025-02-15T04:05:25",
                "page": '1',
                "limit": '1',
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}

        response = main_fetch_vital_readings.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]

        expected_result = {
            "data": [
                {
                    "timestamp": "2025-02-15 03:05:25",
                    "patient_id": "abcd",
                    "data": {
                        "rr": 1.0,
                        "hr": 2.0,
                        "spo2": 3.0,
                        "rr_td": 4.0,
                        "rr_dc": 5.0,
                        "skin_temperature": 6.0,
                        "activity": 7.0,
                        "chest_signal_quality": "Good",
                        "finger_signal_quality": "Good",
                        "finger_skin_contact": "Good",
                        "chest_skin_contact": "Good",
                        "risk_probability": -1,
                    },
                    "device": {
                        "sensor_name": "AAA",
                        "gateway_name": "bbbb",
                        "sensor_battery": 33.0,
                    },
                }
            ],
            "totalCount": 1,
        }


        assert response == expected_result,'Mismatch in response'

        for uid in user_id.split(','):
            self.clear_test_data( uid)

    def test_missing_userid_parameter(self):
        """test api when userid is missing"""

        self.token = retreive_token()

        event = {
            "path": "/api/vitals/readings",
            "queryStringParameters": {
                "start": "2025-02-15T01:05:25",
                "end": "2025-02-15T04:05:25",
                "page": '1',
                "limit": '1',
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}
        response = main_fetch_vital_readings.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]
        assert "error" in response, "Incorrect Response"

    def test_missing_start_parameter(self):
        """test api when start is missing"""

        self.token = retreive_token()

        user_id = "0,-1,-2"

        event = {
            "path": "/api/vitals/readings",
            "queryStringParameters": {
                "userid": user_id,
                "end": "2025-02-15T04:05:25",
                "page": '1',
                "limit": '1',
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}
        response = main_fetch_vital_readings.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]
        assert "error" in response, "Incorrect Response"

    def test_missing_end_parameter(self):
        """test api when end is missing"""

        self.token = retreive_token()

        user_id = "0,-1,-2"

        event = {
            "path": "/api/vitals/readings",
            "queryStringParameters": {
                "userid": user_id,
                "start": "2025-02-15T04:05:25",
                "page": '1',
                "limit": '1',
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}
        response = main_fetch_vital_readings.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]
        assert "error" in response, "Incorrect Response"

    def test_missing_page_parameter(self):
        """test api when page is missing"""

        self.token = retreive_token()

        user_id = "0,-1,-2"

        event = {
            "path": "/api/vitals/readings",
            "queryStringParameters": {
                "userid": user_id,
                "start": "2025-02-15T04:05:25",
                "end": "2025-02-15T05:05:25",
                "limit": '1',
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}
        response = main_fetch_vital_readings.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]
        assert "error" in response, "Incorrect Response"

    def test_missing_limit_parameter(self):
        """test api when limit is missing"""

        self.token = retreive_token()

        user_id = "0,-1,-2"

        event = {
            "path": "/api/vitals/readings",
            "queryStringParameters": {
                "userid": user_id,
                "start": "2025-02-15T04:05:25",
                "end": "2025-02-15T05:05:25",
                "page": '1',
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(self.token)}
        response = main_fetch_vital_readings.lambda_handler(event, None)
        response = json.loads(response["body"])["response"]
        assert "error" in response, "Incorrect Response"




def test_send():


    data =  {
        "dateTimeServerReceived": "2025-12-26 03:08:09",
        "sensor_version": None,
        "totalPacket": 1.0,
        "dateTime": "2025-12-26 03:08:09",
        "hardwareMode": "pulse-oximetry",
        "dateTimeGatewaySent": "2025-11-05 09:35:28",
        "sensorID": "80e1279db2c8",
        "bucket": "respiree-sensor-data-mj7rfl8r0p",
        "battery": 80.0,
        "filename": "2963_HR_2025-11-05_09-35-28.txt",
        "dataColName": "{DDDDDDDDRRRRSSSSXXXYYYZZZTTTM}",
        "isGenModeFromDashboard": "false",
        "recordReceivedByGateway": 1034.0,
        "dateTimeSensor": "2025-12-26 03:08:09",
        "aws_request_id_upload": "8e88b58f-9aa6-4d75-a12e-a4cea02dd8ba",
        "userId": "2963",
        "recordCollectedBySensor": 5376.0,
        "num_record_error": "0",
        "packetNumber": "0",
        "dashboardMode": "HR",
        "filepath": "raw_data/2963/2963_HR_2025-11-05_09-35-28.txt",
        "utc_offset": "+08:00",
        "aws_request_id_metric": "23fbd9bf-1631-4175-8147-9c2e62125e5d",
        "resp_sp_version": "0.3.0-rc-8",
        "val_sd_signal_w_sqa": 50.4739,
        "list_sd_signal_w_sqa": [
            "54.367041780843664",
            "10.353070950476493",
            "50.47390299788596",
        ],
        "val_sd_signal_wo_sqa": 4.0867,
        "list_sensor_onskin_status_ratio": 0.0,
        "median_list_output_peakratio": 1.12,
        "list_output_peakratio": [
            "1.0632763322313323",
            "1.2859650236726472",
            "1.1024639549418336",
            "1.1402842151860724",
        ],
        "sensor_onskin_status_stdev": 0,
        "list_onskin_status_stdev_ratio": 0.33,
        "median_list_output_stdev": 65.55,
        "list_output_stdev": [
            "65.55444121237451",
            "124.8527995503327",
            "5.362951757712869",
        ],
        "median_list_output_skewness": -1.31,
        "list_output_skewness": [
            "7.277922623107945",
            "-5.322531606638924",
            "-1.312004947594195",
        ],
        "median_list_output_kurtosis": 44.22,
        "list_output_kurtosis": [
            "69.23470560895876",
            "44.21621032416094",
            "21.170230237835636",
        ],
        "list_phase_diff": [
            "1.1370561620156046",
            "0.03731295158330707",
            "0.39130342768677734",
            "0.9384979163360235",
        ],
        "HR": 70,
        "HR_tdomain": 65,
        "HR_fdomain": 51,
        "HR_fdomain_w_good_sqa": 70,
        "HR_fdomain_w_good_sqa_sd": 0.299,
        "HR_sd": 0.299,
        "SQA": 2,
        "SQA_index": 0.75,
        "accepted_frame": 3,
        "total_frame": 94,
        "accepted_frame_ratio": 0.03,
        "accepted_frame_tdomain": 0,
        "total_frame_tdomain": 79,
        "accepted_frame_tdomain_ratio": 0.0,
        "debug_norm_r": "norm_r is set to None",
        "SpO2": 100,
        "accepted_frame_spo2": 7,
        "total_frame_spo2": 100,
        "SpO2_sd": 3,
        "is_spo2_calc_error": False,
        "sensor_onskin_status": 1,
        "display_label": 0,
        "signal_quality_status": "Poor",
        "debug_data_length_too_short": {
            "threshold": {
                "RR": 1000,
                "HR": 654,
                "SpO2": 505,
                "finger_on_skin_algo": 754,
            },
            "is_shorter_than_threshold": 0,
        },
        "hr_chest": None,
        "recordServerReceived": 3000,
    }

    response = main_send_data_to_client.lambda_handler(data, InitContext())
    # response["body"] = json.loads(response["body"])

    # assert response["statusCode"] == 200
    # assert response["body"]["message"] == "variable data is empty"
    # assert response["body"]["statusCode"] == response["statusCode"]
    assert 1==2

if __name__ == "__main__":
    TestThirdPartyIntegration().test_get_vital_readings()
    TestThirdPartyIntegration().test_missing_userid_parameter()
    TestThirdPartyIntegration().test_missing_start_parameter()
    TestThirdPartyIntegration().test_missing_end_parameter()
    TestThirdPartyIntegration().test_missing_page_parameter()
    TestThirdPartyIntegration().test_missing_page_parameter()
    TestThirdPartyIntegration().test_missing_limit_parameter()
