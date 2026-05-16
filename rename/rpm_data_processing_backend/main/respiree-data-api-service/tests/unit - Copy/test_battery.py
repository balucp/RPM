import json
import os
import sys
from pathlib import Path
import requests
import pytest
import boto3

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions import main_query
from all_functions.lib_settings import (
    UI_URL_REST_API_BASE,
    table_health_input_name,
)
from all_functions.lib_common import check_skin_status_sequence


from tests.unit.utils import (
    convert_floats_to_decimals,
    batch_write_items,
)


from configs import secrets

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
print(res.json())

token = res.json()["access_token"]

# %% DynamoDB table

db_table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)


# %% test cases
def test_battery_list():

    user_id = "1360"
    event = {
        "path": "/dev/query/list",
        "queryStringParameters": {
            "list_of_id": user_id,
            "date_time": "2025-03-24T06:40:44",
            "resolution": "minutes",
        },
    }

    event["headers"] = {"Authorization": "Bearer {}".format(token)}

    response = main_query.lambda_handler(event, None)
    response = json.loads(response["body"])["response"]  # convert response to dict
    print(response)
    assert 1==2


# def test_battery_spot():

#     user_id = "1360"
#     event = {
#         "path": "/dev/query/spot",
#         "queryStringParameters": {
#             "id": user_id,
#             "date_time": "2025-03-24T06:25:35",
#             # "resolution": "minutes",
#         },
#     }

#     event["headers"] = {"Authorization": "Bearer {}".format(token)}

#     response = main_query.lambda_handler(event, None)
#     response = json.loads(response["body"])["response"]  # convert response to dict
#     print(response)
#     assert 1==2