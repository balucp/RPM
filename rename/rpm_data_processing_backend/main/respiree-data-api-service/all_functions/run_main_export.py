import main_export
import requests
import json

import os
import sys
sys.path.append(os.path.dirname(os.path.dirname(os.path.realpath(__file__))))
from configs import secrets

from urllib.parse import quote


event = {
    'path': '/dev/export/processed',
    'queryStringParameters': {
        'users': quote(r'[{"username":"leonpatient4","id":1057,"utc_offset":"+08:00"}]'),
        'data': 'RR,HR',
        'startTime': '2024-07-25T06:00:00',
        'endTime': '2023-07-25T08:30:00',
        'resolution': 'minutes',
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

response = main_export.lambda_handler(event, None)
print(response)