import math
from boto3.dynamodb.conditions import Key, Attr
import boto3
import json
import os
import pandas as pd
import sys
from pathlib import Path
import datetime
import pytest
import requests

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions import lib_query_data_syncing
from all_functions import main_query_data_syncing
from all_functions import lib_settings as settings
from all_functions.lib_settings import UI_URL_REST_API_BASE
from configs import secrets
from tests.unit.utils import convert_floats_to_decimals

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

# %% test cases


def test_case_1():
    filepath_input = os.path.join(
        ".",
        "tests",
        "unit",
        "test_data",
        "test_data_main_query_data_syncing",
        "test_case_1",
        "test_data_1.csv",
    )
    df = pd.read_csv(filepath_input)

    # actual calculate_sensor_duration params
    queryItemsSensorDuration = df.to_dict(orient="records")
    key_dataSync = "dateTimeSensor"
    key_dateTimeServerReceived = "dateTimeServerReceived"
    key_recordReceivedByGateway = "recordReceivedByGateway"
    key_dashboardMode = "dashboardMode"
    df_selected = {
        "gateway_mac": ["leonpatient-app", "leonpatient-app", "leonpatient-app"],
        "source": [
            "Perfomatix_StompService",
            "Perfomatix_StompService",
            "Perfomatix_StompService",
        ],
        "userId": [228, 228, 228],
        "ping_timestamp": [
            "2023-03-23T10:15:31.035Z",
            "2023-03-23T10:24:48.332Z",
            "2023-03-23T10:30:48.334Z",
        ],
    }
    df_selected = pd.DataFrame(df_selected)
    data_length = 1
    startDateTime = datetime.datetime.strptime(
        "2023-03-23 10:00:59", "%Y-%m-%d %H:%M:%S"
    )
    stopDateTime = datetime.datetime.strptime(
        "2023-03-23 10:30:59", "%Y-%m-%d %H:%M:%S"
    )
    resolution = "daily"
    utc_offset = [8, 0]

    actual_sensor_duration_mins = lib_query_data_syncing.calculate_sensor_duration(
        queryItemsSensorDuration,
        key_dataSync,
        key_recordReceivedByGateway,
        key_dashboardMode,
        df_selected,
        key_dateTimeServerReceived,
        data_length,
        startDateTime,
        stopDateTime,
        resolution,
        utc_offset,
    )

    # expected sensor duration calculation
    df["dateTimeServerReceived"] = pd.to_datetime(df["dateTimeServerReceived"])

    # include +5 minutes for the last data point assuming online at that last data point for additional 5 minutes
    expected_sensor_duration = (
        df["dateTimeServerReceived"].iloc[-1]
        - df["dateTimeServerReceived"].iloc[0]
        + datetime.timedelta(minutes=5)
    )
    expected_sensor_duration_mins = expected_sensor_duration.total_seconds() // 60
    tolerance = 0.01
    assert math.isclose(
        expected_sensor_duration_mins, actual_sensor_duration_mins, rel_tol=tolerance
    )


class TestQueryDataSyncing:


    def setup_method(self):
        self.daily_cache_table = boto3.resource("dynamodb").Table(
            settings.table_metric_daily_cache
        )
        self.hourly_cache_table = boto3.resource("dynamodb").Table(
            settings.table_metric_hourly_cache
        )
    def __upload_dummy_data(self, table, items):
        for item in items:
            converted_input_data = convert_floats_to_decimals(item)
            table.put_item(Item=converted_input_data)

    def __query_data(self, table, user_id):
        query_response = table.query(
            KeyConditionExpression=Key("userId").eq(str(user_id)),
            ScanIndexForward=True,
        )
        return query_response["Items"]

    def __assert_output(self, api_response, expected_data):
        
        response_data = api_response['response']

        if isinstance(expected_data, dict):

            for key, expected_values in expected_data.items():
                assert key in response_data, f"Missing key in response: {key}"
                actual_values = response_data[key]
                assert actual_values == expected_values, f"Incorrect {key}"

        else:
            for i, expected_record in enumerate(expected_data):
                actual_record = next((record for record in response_data if record['id'] == expected_record['id']), None)
                assert actual_record is not None, f"No record found in response_data with id {expected_record['id']}"

                for key, expected_values in expected_record.items():
                    assert key in actual_record, f"Missing key in response: {key}"
                    actual_values = actual_record[key]
                    assert actual_values == expected_values, f"Incorrect {key}"


    def test_daily_single_id_valid(self):

        sample_data = [
            {
                "recordDateHourGateway": 1.5823152777777776,
                "utc_offset": "08:00",
                "datetime_local": "2025-04-29 00:00:00",
                "listdate": "2025-04-28 16:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-28 16:00:00",
            },
            {
                "activity":0,
                "RR": 16,
                "RR_DC": 52,
                "RR_TD_SD": 1,
                "activity_SD": 0,
                "datetime_local": "2025-04-30 00:00:00",
                "has_manual_reading": -1,
                "RR_DC_SD": 7,
                "listdate": "2025-04-29 16:00:00",
                "recordDateHourServerRR": 0.89,
                "recordReceivedByGateway_to_duration_hrs_chest": 0.28490000000000004,
                "recordReceivedByGateway_to_duration_hrs": 0.28490000000000004,
                "RR_SD": 3,
                "skin_temperature": 26.5,
                "RR_TD": 3,
                "recordDateHourGateway": 0.9806466666666666,
                "recordDateHourServer": 0.89,
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 16:00:00",
                "utc_offset": "08:00",
                "skin_temperature_SD": 0,
            },
        ]
        self.__upload_dummy_data(self.daily_cache_table, sample_data)

        user_id = "-5"
        event = {
            "path": "/query/data_syncing/trends",
            "queryStringParameters": {
                "start_datetime": "2025-04-28T16:00:00",
                "stop_datetime": "2025-04-30T15:59:59",
                "resolution": "daily",
                "data_type": "dateTimeSensor",
                "utc_offset": "+08:00",
                "id": user_id,
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}
        response = main_query_data_syncing.lambda_handler(event, None)
        response = json.loads(response["body"])  # ["response"]

        expected_data =  {
            'listdate': ['2025-04-29', '2025-04-30'], 
            'recordDateHourGateway': [1.5823152777777776, 0.9806466666666666], 
            'recordDateHourServer': [0.0, 0.89], 
            'recordDateHourServerRR': [0.0, 0.89], 
            'recordReceivedByGateway_to_duration_hrs_chest': [0.0, 0.28490000000000004], 
            'recordReceivedByGateway_to_duration_hrs': [0.0, 0.28490000000000004], 
            'recordDateHourServerHR': [0, 0], 
            'recordReceivedByGateway_to_duration_hrs_finger': [0, 0]
            }

        self.__assert_output(response, expected_data)

        items = self.__query_data(self.daily_cache_table, user_id)

        for i in range(len(items)):
            self.daily_cache_table.delete_item(
                Key={
                    "userId": items[i]["userId"],
                    "dateTimeUpdated": items[i]["dateTimeUpdated"],
                }
            )


    def test_daily_single_id_invalid_datetime_format(self):

        user_id = "0"
        event = {
            "path": "/query/data_syncing/trends",
            "queryStringParameters": {
                "start_datetime": "2023-04-03 16:00:00",
                "stop_datetime": "2023-04-04 15:59:59",
                "resolution": "daily",
                "data_type": "dateTimeSensor",
                "utc_offset": "+08:00",
                "id": user_id,
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(ValueError):
            response = main_query_data_syncing.lambda_handler(event, None)


    def test_daily_multiple_id_valid(self):


        sample_data =   [
                {
                    "recordDateHourGateway": 1.5823152777777776,
                    "utc_offset": "08:00",
                    "datetime_local": "2025-04-29 00:00:00",
                    "listdate": "2025-04-28 16:00:00",
                    "userId": "-5",
                    "dateTimeUpdated": "2025-04-28 16:00:00",
                },
                {
                    "recordDateHourGateway": 23.878208333333337,
                    "utc_offset": "08:00",
                    "datetime_local": "2025-04-29 00:00:00",
                    "listdate": "2025-04-28 16:00:00",
                    "userId": "-4",
                    "dateTimeUpdated": "2025-04-28 16:00:00",
                }            
            ]

        self.__upload_dummy_data(self.daily_cache_table, sample_data)


        list_user_id = "-5,-4"
        event = {
            "path": "/query/data_syncing/trends",
            "queryStringParameters": {
                "start_datetime": "2025-04-28T16:00:00",
                "stop_datetime": "2025-04-29T15:59:59",
                "resolution": "daily",
                "data_type": "dateTimeSensor",
                "utc_offset": "+08:00",
                "list_of_ids": list_user_id,
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}
        response = main_query_data_syncing.lambda_handler(event, None)
        response = json.loads(response["body"])  # ["response"]

        expected_data = [{
            'listdate': ['2025-04-29'], 
            'recordDateHourGateway': [1.5823152777777776], 
            'recordDateHourServer': [0], 
            'recordDateHourServerRR': [0], 
            'recordDateHourServerHR': [0], 
            'recordReceivedByGateway_to_duration_hrs': [0], 
            'recordReceivedByGateway_to_duration_hrs_finger': [0], 
            'recordReceivedByGateway_to_duration_hrs_chest': [0], 
            'id': '-5'
        }, {
            'listdate': ['2025-04-29'], 
            'recordDateHourGateway': [23.878208333333337], 
            'recordDateHourServer': [0], 
            'recordDateHourServerRR': [0], 
            'recordDateHourServerHR': [0], 
            'recordReceivedByGateway_to_duration_hrs': [0], 
            'recordReceivedByGateway_to_duration_hrs_finger': [0], 
            'recordReceivedByGateway_to_duration_hrs_chest': [0], 
            'id': '-4'
        }]


        self.__assert_output(response, expected_data)

        for user_id in list_user_id.split(','):
            items = self.__query_data(self.daily_cache_table, user_id)

            for i in range(len(items)):
                self.daily_cache_table.delete_item(
                    Key={
                        "userId": items[i]["userId"],
                        "dateTimeUpdated": items[i]["dateTimeUpdated"],
                    }
                )


    def test_daily_multiple_id_invalid_datetime_format(self):
        list_user_id = "0,1,2,3"
        event = {
            "path": "/query/data_syncing/trends",
            "queryStringParameters": {
                "start_datetime": "2023-04-03 16:00:00",
                "stop_datetime": "2023-04-04 15:59:59",
                "resolution": "daily",
                "data_type": "dateTimeSensor",
                "utc_offset": "+08:00",
                "list_of_ids": list_user_id,
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(ValueError):
            response = main_query_data_syncing.lambda_handler(event, None)


    def test_hourly_single_id_valid(self):

        sample_data = [
            {
                "recordDateHourGateway": 0.4001502777777778,
                "datetime_local": "2025-04-29 09:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 01:00:00",
                "listtime": "2025-04-29 01:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 01:00:00",
            },
            {
                "recordDateHourGateway": 0.45239999999999997,
                "datetime_local": "2025-04-29 10:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 02:00:00",
                "listtime": "2025-04-29 02:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 02:00:00",
            },
            {
                "recordDateHourGateway": 0.5761494444444445,
                "datetime_local": "2025-04-29 11:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 03:00:00",
                "listtime": "2025-04-29 03:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 03:00:00",
            },
            {
                "recordDateHourGateway": 0.14056444444444444,
                "datetime_local": "2025-04-29 15:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 07:00:00",
                "listtime": "2025-04-29 07:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 07:00:00",
            },
            {
                "activity": 0,
                "RR": 16,
                "RR_DC": 52,
                "RR_TD_SD": 1,
                "activity_SD": 0,
                "datetime_local": "2025-04-30 15:00:00",
                "NEWS": "nan",
                "listtime": "2025-04-30 07:00:00",
                "has_manual_reading": -1,
                "RR_DC_SD": 7,
                "recordDateHourServerRR": 0.89,
                "listtimehr": "2025-04-30 07:00:00",
                "recordReceivedByGateway_to_duration_hrs_chest": 0.28490000000000004,
                "recordReceivedByGateway_to_duration_hrs": 0.28490000000000004,
                "RR_SD": 3,
                "skin_temperature": 26.5,
                "RR_TD": 3,
                "recordDateHourGateway": 0.7870455555555556,
                "recordDateHourServer": 0.89,
                "userId": "-5",
                "dateTimeUpdated": "2025-04-30 07:00:00",
                "utc_offset": "08:00",
                "skin_temperature_SD": 0,
            },
            {
                "recordDateHourGateway": 0.17579444444444445,
                "datetime_local": "2025-04-30 16:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-30 08:00:00",
                "listtime": "2025-04-30 08:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-30 08:00:00",
            },
        ]

        self.__upload_dummy_data(self.hourly_cache_table, sample_data)

        user_id = "-5"
        event = {
            "path": "/query/data_syncing/trends",
            "queryStringParameters": {
                "start_datetime": "2025-04-28T16:00:00",
                "stop_datetime": "2025-04-30T15:59:59",
                "resolution": "hourly",
                "data_type": "dateTimeSensor",
                "id": user_id,
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}
        response = main_query_data_syncing.lambda_handler(event, None)
        response = json.loads(response["body"])  # ["response"]

        expected_data = {
            'recordDateHourGateway': [0.4001502777777778, 0.45239999999999997, 0.5761494444444445, 0.14056444444444444, 0.7870455555555556, 0.17579444444444445], 
            'listtimehr': ['2025-04-29 01:00:00', '2025-04-29 02:00:00', '2025-04-29 03:00:00', '2025-04-29 07:00:00', '2025-04-30 07:00:00', '2025-04-30 08:00:00'], 
            'listtime': ['2025-04-29 01:00:00', '2025-04-29 02:00:00', '2025-04-29 03:00:00', '2025-04-29 07:00:00', '2025-04-30 07:00:00', '2025-04-30 08:00:00'], 
            'recordDateHourServer': [0.0, 0.0, 0.0, 0.0, 0.89, 0.0], 
            'recordDateHourServerRR': [0.0, 0.0, 0.0, 0.0, 0.89, 0.0], 
            'recordReceivedByGateway_to_duration_hrs_chest': [0.0, 0.0, 0.0, 0.0, 0.28490000000000004, 0.0], 
            'recordReceivedByGateway_to_duration_hrs': [0.0, 0.0, 0.0, 0.0, 0.28490000000000004, 0.0], 
            'recordDateHourServerHR': [0, 0, 0, 0, 0, 0], 
            'recordReceivedByGateway_to_duration_hrs_finger': [0, 0, 0, 0, 0, 0]
        }
        self.__assert_output(response, expected_data)

        items = self.__query_data(self.hourly_cache_table, user_id)

        for i in range(len(items)):
            self.hourly_cache_table.delete_item(
                Key={
                    "userId": items[i]["userId"],
                    "dateTimeUpdated": items[i]["dateTimeUpdated"],
                }
            )


    def test_hourly_single_id_invalid_datetime_format(self):

        user_id = "0"
        event = {
            "path": "/query/data_syncing/trends",
            "queryStringParameters": {
                "start_datetime": "2023-04-03 16:00:00",
                "stop_datetime": "2023-04-04 15:59:59",
                "resolution": "hourly",
                "data_type": "dateTimeSensor",
                "id": user_id,
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(ValueError):
            response = main_query_data_syncing.lambda_handler(event, None)


    def test_hourly_multiple_id_valid(self):

        sample_data = [
            {
                "recordDateHourGateway": 0.4001502777777778,
                "datetime_local": "2025-04-29 09:00:00",
                "userId": "-4",
                "dateTimeUpdated": "2025-04-29 01:00:00",
                "listtime": "2025-04-29 01:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 01:00:00",
            },
            {
                "recordDateHourGateway": 0.45239999999999997,
                "datetime_local": "2025-04-29 10:00:00",
                "userId": "-4",
                "dateTimeUpdated": "2025-04-29 02:00:00",
                "listtime": "2025-04-29 02:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 02:00:00",
            },
            {
                "recordDateHourGateway": 0.5761494444444445,
                "datetime_local": "2025-04-29 11:00:00",
                "userId": "-4",
                "dateTimeUpdated": "2025-04-29 03:00:00",
                "listtime": "2025-04-29 03:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 03:00:00",
            },
            {
                "recordDateHourGateway": 0.14056444444444444,
                "datetime_local": "2025-04-29 15:00:00",
                "userId": "-4",
                "dateTimeUpdated": "2025-04-29 07:00:00",
                "listtime": "2025-04-29 07:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 07:00:00",
            },

            {
                "recordDateHourGateway": 0.9812966666666665,
                "datetime_local": "2025-04-29 00:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-28 16:00:00",
                "listtime": "2025-04-28 16:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-28 16:00:00",
            },
            {
                "recordDateHourGateway": 1.0511408333333332,
                "datetime_local": "2025-04-29 01:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-28 17:00:00",
                "listtime": "2025-04-28 17:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-28 17:00:00",
            },
            {
                "recordDateHourGateway": 0.9277922222222224,
                "datetime_local": "2025-04-29 02:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-28 18:00:00",
                "listtime": "2025-04-28 18:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-28 18:00:00",
            },
            {
                "recordDateHourGateway": 1.0160627777777778,
                "datetime_local": "2025-04-29 03:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-28 19:00:00",
                "listtime": "2025-04-28 19:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-28 19:00:00",
            },
            {
                "recordDateHourGateway": 0.8354936111111112,
                "datetime_local": "2025-04-29 04:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-28 20:00:00",
                "listtime": "2025-04-28 20:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-28 20:00:00",
            },
            {
                "recordDateHourGateway": 0.9809330555555554,
                "datetime_local": "2025-04-29 05:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-28 21:00:00",
                "listtime": "2025-04-28 21:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-28 21:00:00",
            },
            {
                "recordDateHourGateway": 0.981095,
                "datetime_local": "2025-04-29 06:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-28 22:00:00",
                "listtime": "2025-04-28 22:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-28 22:00:00",
            },
            {
                "recordDateHourGateway": 0.981481388888889,
                "datetime_local": "2025-04-29 07:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-28 23:00:00",
                "listtime": "2025-04-28 23:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-28 23:00:00",
            },
            {
                "recordDateHourGateway": 0.9813552777777778,
                "datetime_local": "2025-04-29 08:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 00:00:00",
                "listtime": "2025-04-29 00:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 00:00:00",
            },
            {
                "recordDateHourGateway": 0.9990436111111111,
                "datetime_local": "2025-04-29 09:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 01:00:00",
                "listtime": "2025-04-29 01:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 01:00:00",
            },
            {
                "recordDateHourGateway": 0.980935,
                "datetime_local": "2025-04-29 10:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 02:00:00",
                "listtime": "2025-04-29 02:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 02:00:00",
            },
            {
                "recordDateHourGateway": 0.9985572222222222,
                "datetime_local": "2025-04-29 11:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 03:00:00",
                "listtime": "2025-04-29 03:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 03:00:00",
            },
            {
                "recordDateHourGateway": 0.9814408333333333,
                "datetime_local": "2025-04-29 12:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 04:00:00",
                "listtime": "2025-04-29 04:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 04:00:00",
            },
            {
                "recordDateHourGateway": 0.9809575,
                "datetime_local": "2025-04-29 13:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 05:00:00",
                "listtime": "2025-04-29 05:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 05:00:00",
            },
            {
                "recordDateHourGateway": 0.9809280555555556,
                "datetime_local": "2025-04-29 14:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 06:00:00",
                "listtime": "2025-04-29 06:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 06:00:00",
            },
            {
                "recordDateHourGateway": 0.9809341666666668,
                "datetime_local": "2025-04-29 15:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 07:00:00",
                "listtime": "2025-04-29 07:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 07:00:00",
            },
            {
                "recordDateHourGateway": 0.9811052777777778,
                "datetime_local": "2025-04-29 16:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 08:00:00",
                "listtime": "2025-04-29 08:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 08:00:00",
            },
            {
                "recordDateHourGateway": 1.0160197222222223,
                "datetime_local": "2025-04-29 17:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 09:00:00",
                "listtime": "2025-04-29 09:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 09:00:00",
            },
            {
                "recordDateHourGateway": 0.9805688888888889,
                "datetime_local": "2025-04-29 18:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 10:00:00",
                "listtime": "2025-04-29 10:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 10:00:00",
            },
            {
                "recordDateHourGateway": 0.9809658333333334,
                "datetime_local": "2025-04-29 19:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 11:00:00",
                "listtime": "2025-04-29 11:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 11:00:00",
            },
            {
                "recordDateHourGateway": 0.9809638888888889,
                "datetime_local": "2025-04-29 20:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 12:00:00",
                "listtime": "2025-04-29 12:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 12:00:00",
            },
            {
                "recordDateHourGateway": 0.9810719444444446,
                "datetime_local": "2025-04-29 21:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 13:00:00",
                "listtime": "2025-04-29 13:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 13:00:00",
            },
            {
                "recordDateHourGateway": 0.9814302777777776,
                "datetime_local": "2025-04-29 22:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 14:00:00",
                "listtime": "2025-04-29 14:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 14:00:00",
            },
            {
                "recordDateHourGateway": 0.9830122222222223,
                "datetime_local": "2025-04-29 23:00:00",
                "userId": "-5",
                "dateTimeUpdated": "2025-04-29 15:00:00",
                "listtime": "2025-04-29 15:00:00",
                "utc_offset": "08:00",
                "listtimehr": "2025-04-29 15:00:00",
            },
        ]

        self.__upload_dummy_data(self.hourly_cache_table, sample_data)

        list_user_id = "-4,-5"
        event = {
            "path": "/query/data_syncing/trends",
            "queryStringParameters": {
                "start_datetime": "2025-04-28T16:00:00",
                "stop_datetime": "2025-04-29T15:59:59",
                "resolution": "hourly",
                "data_type": "dateTimeSensor",
                "utc_offset": "+08:00",
                "list_of_ids": list_user_id,
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query_data_syncing.lambda_handler(event, None)
        response = json.loads(response["body"])  # ["response"]

        expected_data = [{
            'recordDateHourGateway': [0.4001502777777778, 0.45239999999999997, 0.5761494444444445, 0.14056444444444444], 
            'listtimehr': ['2025-04-29 01:00:00', '2025-04-29 02:00:00', '2025-04-29 03:00:00', '2025-04-29 07:00:00'], 'listtime': ['2025-04-29 01:00:00', '2025-04-29 02:00:00', '2025-04-29 03:00:00', '2025-04-29 07:00:00'], 
            'recordDateHourServer': [0, 0, 0, 0], 
            'recordDateHourServerRR': [0, 0, 0, 0], 
            'recordDateHourServerHR': [0, 0, 0, 0], 
            'recordReceivedByGateway_to_duration_hrs': [0, 0, 0, 0], 
            'recordReceivedByGateway_to_duration_hrs_finger': [0, 0, 0, 0], 
            'recordReceivedByGateway_to_duration_hrs_chest': [0, 0, 0, 0], 
            'id': '-4'
            },
            {'recordDateHourGateway': [0.9812966666666665, 1.0511408333333332, 0.9277922222222224, 1.0160627777777778, 0.8354936111111112, 0.9809330555555554, 0.981095, 0.981481388888889, 0.9813552777777778, 0.9990436111111111, 0.980935, 0.9985572222222222, 0.9814408333333333, 0.9809575, 0.9809280555555556, 0.9809341666666668, 0.9811052777777778, 1.0160197222222223, 0.9805688888888889, 0.9809658333333334, 0.9809638888888889, 0.9810719444444446, 0.9814302777777776, 0.9830122222222223], 
             'listtimehr': ['2025-04-28 16:00:00', '2025-04-28 17:00:00', '2025-04-28 18:00:00', '2025-04-28 19:00:00', '2025-04-28 20:00:00', '2025-04-28 21:00:00', '2025-04-28 22:00:00', '2025-04-28 23:00:00', '2025-04-29 00:00:00', '2025-04-29 01:00:00', '2025-04-29 02:00:00', '2025-04-29 03:00:00', '2025-04-29 04:00:00', '2025-04-29 05:00:00', '2025-04-29 06:00:00', '2025-04-29 07:00:00', '2025-04-29 08:00:00', '2025-04-29 09:00:00', '2025-04-29 10:00:00', '2025-04-29 11:00:00', '2025-04-29 12:00:00', '2025-04-29 13:00:00', '2025-04-29 14:00:00', '2025-04-29 15:00:00'], 'listtime': ['2025-04-28 16:00:00', '2025-04-28 17:00:00', '2025-04-28 18:00:00', '2025-04-28 19:00:00', '2025-04-28 20:00:00', '2025-04-28 21:00:00', '2025-04-28 22:00:00', '2025-04-28 23:00:00', '2025-04-29 00:00:00', '2025-04-29 01:00:00', '2025-04-29 02:00:00', '2025-04-29 03:00:00', '2025-04-29 04:00:00', '2025-04-29 05:00:00', '2025-04-29 06:00:00', '2025-04-29 07:00:00', '2025-04-29 08:00:00', '2025-04-29 09:00:00', '2025-04-29 10:00:00', '2025-04-29 11:00:00', '2025-04-29 12:00:00', '2025-04-29 13:00:00', '2025-04-29 14:00:00', '2025-04-29 15:00:00'], 
             'recordDateHourServer': [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], 
             'recordDateHourServerRR': [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], 
             'recordDateHourServerHR': [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], 
             'recordReceivedByGateway_to_duration_hrs': [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], 
             'recordReceivedByGateway_to_duration_hrs_finger': [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], 
             'recordReceivedByGateway_to_duration_hrs_chest': [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0], 
             'id': '-5'
            }
            ]
        
        self.__assert_output(response, expected_data)

        for user_id in list_user_id.split(','):
            items = self.__query_data(self.hourly_cache_table, user_id)

            for i in range(len(items)):
                print(items[i]["userId"],items[i]["dateTimeUpdated"])
                self.hourly_cache_table.delete_item(
                    Key={
                        "userId": items[i]["userId"],
                        "dateTimeUpdated": items[i]["dateTimeUpdated"],
                    }
                )


    def test_hourly_multiple_id_invalid_datetime_format(self):
        list_user_id = "0,1,2,3"
        event = {
            "path": "/query/data_syncing/trends",
            "queryStringParameters": {
                "start_datetime": "2023-04-03 16:00:00",
                "stop_datetime": "2023-04-04 15:59:59",
                "resolution": "hourly",
                "data_type": "dateTimeSensor",
                "list_of_ids": list_user_id,
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        with pytest.raises(ValueError):
            response = main_query_data_syncing.lambda_handler(event, None)


    def test_filter_records_within_dynamic_date_range_single_id(self):

        user_id = "-1"
        sample_data = [
            {
                "userId": user_id,
                "dateTimeUpdated": "2025-03-10 18:30:00",
                "datetime_local": "2025-03-11 00:00:00",
                "listdate": "2025-03-10 18:30:00",
                "recordReceivedByGateway_to_duration_hrs": "0.97",
                "recordReceivedByGateway_to_duration_hrs_chest": "0.97",
            },
            {
                "userId": user_id,
                "dateTimeUpdated": "2025-03-11 18:30:00",
                "datetime_local": "2025-03-12 00:00:00",
                "listdate": "2025-03-11 18:30:00",
                "recordReceivedByGateway_to_duration_hrs": "1.81",
                "recordReceivedByGateway_to_duration_hrs_finger": "0.23",
                "recordDateHourServerRR": "2.5",
                "recordReceivedByGateway_to_duration_hrs_chest": "1.57",
            },
            {
                "userId": user_id,
                "dateTimeUpdated": "2025-03-12 00:00:00",
                "datetime_local": "2025-03-12 00:00:00",
                "listdate": "2025-03-12 00:00:00",
                "recordReceivedByGateway_to_duration_hrs": "0.83",
                "recordDateHourServerRR": "0.83",
                "recordReceivedByGateway_to_duration_hrs_chest": "0.28",
            },
        ]

        self.__upload_dummy_data(self.daily_cache_table, sample_data)

        event = {
            "path": "/query/data_syncing/trends",
            "queryStringParameters": {
                "start_datetime": "2025-03-10T18:30:00",
                "stop_datetime": "2025-03-13T09:04:57",
                "resolution": "daily",
                "data_type": "dateTimeSensor",
                "utc_offset": "+05:30",
                "id": user_id,
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query_data_syncing.lambda_handler(event, None)
        response = json.loads(response["body"])
        data = response["response"]
        expected_listdate = ["2025-03-11", "2025-03-12"]

        assert response["statusCode"] == 200, "statusCode is not successful."
        assert len(data["listdate"]) == len(
            set(data["listdate"])
        ), f"Duplicate 'listdate' found."
        assert set(data["listdate"]) == set(
            expected_listdate
        ), f"'listdate' values do not match expected values."

        items = self.__query_data(self.daily_cache_table, user_id)

        for i in range(len(items)):
            self.daily_cache_table.delete_item(
                Key={
                    "userId": items[i]["userId"],
                    "dateTimeUpdated": items[i]["dateTimeUpdated"],
                }
            )


    def test_filter_records_within_dynamic_date_range_multiple_id(self):

        list_user_id = [0, 1, 2]
        list_user_id_str = ",".join(map(str, list_user_id))
        for user_id in list_user_id:
            sample_data = [
                {
                    "userId": str(user_id),
                    "dateTimeUpdated": "2025-03-10 18:30:00",
                    "datetime_local": "2025-03-11 00:00:00",
                    "listdate": "2025-03-10 18:30:00",
                    "recordReceivedByGateway_to_duration_hrs": "0.97",
                    "recordReceivedByGateway_to_duration_hrs_chest": "0.97",
                },
                {
                    "userId": str(user_id),
                    "dateTimeUpdated": "2025-03-11 18:30:00",
                    "datetime_local": "2025-03-12 00:00:00",
                    "listdate": "2025-03-11 18:30:00",
                    "recordReceivedByGateway_to_duration_hrs": "1.81",
                    "recordReceivedByGateway_to_duration_hrs_finger": "0.23",
                    "recordDateHourServerRR": "2.5",
                    "recordReceivedByGateway_to_duration_hrs_chest": "1.57",
                },
                {
                    "userId": str(user_id),
                    "dateTimeUpdated": "2025-03-12 00:00:00",
                    "datetime_local": "2025-03-12 00:00:00",
                    "listdate": "2025-03-12 00:00:00",
                    "recordReceivedByGateway_to_duration_hrs": "0.83",
                    "recordDateHourServerRR": "0.83",
                    "recordReceivedByGateway_to_duration_hrs_chest": "0.28",
                },
            ]

            self.__upload_dummy_data(self.daily_cache_table, sample_data)

        event = {
            "path": "/query/data_syncing/trends",
            "queryStringParameters": {
                "start_datetime": "2025-03-10T18:30:00",
                "stop_datetime": "2025-03-13T09:04:57",
                "resolution": "daily",
                "data_type": "dateTimeSensor",
                "utc_offset": "+05:30",
                "list_of_ids": list_user_id_str,
            },
        }

        event["headers"] = {"Authorization": "Bearer {}".format(token)}

        response = main_query_data_syncing.lambda_handler(event, None)
        response = json.loads(response["body"])
        data = response["response"]
        expected_listdate = ["2025-03-11", "2025-03-12"]

        assert response["statusCode"] == 200, "statusCode is not successful."
        ids = [int(entry["id"]) for entry in data]
        assert set(list_user_id) == set(
            ids
        ), "Mismatch list_user_id and ids are not the same"
        for entry in data:
            assert len(entry["listdate"]) == len(
                set(entry["listdate"])
            ), f"Duplicate 'listdate' found."
            assert set(entry["listdate"]) == set(
                expected_listdate
            ), f"'listdate' values do not match expected values."

            items = self.__query_data(self.daily_cache_table, entry["id"])

            for i in range(len(items)):
                self.daily_cache_table.delete_item(
                    Key={
                        "userId": items[i]["userId"],
                        "dateTimeUpdated": items[i]["dateTimeUpdated"],
                    }
                )


# TODO: Than. add test cases where input parameters are incorrect. for ex, resolution is minutes, or data_type is not applicable
if __name__ == "__main__":
    test_case_1()
    TestQueryDataSyncing().test_daily_single_id_valid()
    TestQueryDataSyncing().test_daily_single_id_invalid_datetime_format()
    TestQueryDataSyncing().test_daily_multiple_id_valid()
    TestQueryDataSyncing().test_daily_multiple_id_invalid_datetime_format()
    TestQueryDataSyncing().test_hourly_single_id_valid()
    TestQueryDataSyncing().test_hourly_single_id_invalid_datetime_format()
    TestQueryDataSyncing().test_hourly_multiple_id_valid()
    TestQueryDataSyncing().test_hourly_multiple_id_invalid_datetime_format()
    TestQueryDataSyncing().test_filter_records_within_dynamic_date_range_single_id()
    TestQueryDataSyncing().test_filter_records_within_dynamic_date_range_multiple_id()

