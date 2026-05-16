import main_query_data_syncing
import requests
import json

import os
import sys
sys.path.append(os.path.dirname(os.path.dirname(os.path.realpath(__file__))))
from configs import secrets

id = '844'

event = {
  'path': '/query/data_syncing/trends',
  'queryStringParameters': {
    'start_datetime': '2023-04-03T16:00:00',
    'stop_datetime': '2023-04-04T15:59:59',
    'resolution': 'hourly',
    'data_type': 'dateTimeSensor',
    'utc_offset': '+08:00',
    'id': id,
  }
}


payload = json.dumps(secrets.auth_login)

headers = {
  'Content-Type': 'application/json',
}
res = requests.request('POST', 'https://devenv1.respiree.com/api/auth/login', data=payload, headers=headers)
token = res.json()['access_token']

event['headers'] = {
    'Authorization' : 'Bearer {}'.format(token)
}

response = main_query_data_syncing.lambda_handler(event, None)
# print("."*380)

# print("Parameters:", event)
# print("StatusCode", json.loads(response["body"])["statusCode"])
# print(json.loads(response["body"])["response"])
# print("."*380)
