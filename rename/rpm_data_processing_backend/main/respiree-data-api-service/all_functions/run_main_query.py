import main_query
import requests
import json
import lib_settings as settings
import os
import sys
sys.path.append(os.path.dirname(os.path.dirname(os.path.realpath(__file__))))
from configs import secrets

x = 'dashboard'

# id = '56,198,199,778,779,822,602,844,829,228,797,828,693,233,860,851,718,840,736,632,841,742,610,786,654,774,702,698,701,599,787,825,130,488,393,607,731,507,824,738,846,700,722,756,781,848,721,733,65,836'
id = '1272'
if x == 'daily':
    event = {
        'path': '/dev/query/trends',
        'queryStringParameters': {
            'id': id,
            'start_datetime': '2022-09-25T16:00:00',
            'stop_datetime': '2022-10-04T15:59:59',
            'resolution': 'daily',
            'utc_offset': '+08:00',
        }
    }

elif x == 'minutes':
    event = {
        'path': '/dev/query/trends',
        'queryStringParameters': {
            'id': id,
            'start_datetime': '2024-03-25T05:26:07',
            # 'stop_datetime': '2024-03-25T10:26:07',
            # 'start_datetime': '2024-03-26T01:51:53',
            'stop_datetime': '2024-03-26T08:00:00',
            'resolution': 'minutes',
            'utc_offset': '+08:00'
        }
    }
elif x == 'hourly':
    event = {
        'path': '/dev/query/trends',
        'queryStringParameters': {
            'id': '519',
            'start_datetime': '2022-08-15T00:00:00',
            'stop_datetime': '2021-08-15T09:00:00',
            'resolution': 'hourly',
            'utc_offset': 8
        }
    }
elif x == 'spot':
    event = {
        'path': '/dev/query/spot',
        'queryStringParameters': {
            'id': id,
            'date_time': '2023-03-09T03:05:59',
            'utc_offset': '+08:00',
        }
    }

elif x == 'list':
    event = {
        'path': '/dev/query/list',
        'queryStringParameters': {
            'list_of_id': id,
            'date_time': '2023-04-03T07:50:59',
            'resolution': 'minutes'
        }
    }

elif x == 'dashboard':
    event = {
        'path': '/api/dashboard/list',
        'queryStringParameters': {
            'timestamp': '2025-09-03T00:00:00',
            'userId' : '2301',
            'resolution' : '',
            'organizationId' : 'ac372dde-483a-4407-9f35-6f4fcde9df67',
            'utcOffset' : '08:00'
        }
    }

payload = json.dumps(secrets.auth_login)

headers = {
  'Content-Type': 'application/json',
}
res = requests.request('POST', settings.UI_URL_REST_API_BASE +'/api/auth/login', data=payload, headers=headers)
token = res.json()['access_token']

event['headers'] = {
    'Authorization' : 'Bearer {}'.format(token)
}

response = main_query.lambda_handler(event, None)
print("."*380)
print("Running Query:", x)
print("Parameters:", event)
print("."*380)
if(x=='spot'):
    response = json.loads(response["body"])["response"]
    print(response)
if(x=='list'):
    response = json.loads(response["body"])
    print("Body :", response)
    print("."*100)
    # print("Number of keys :", len(response["response"][id]))
elif(x=='dashboard'):
    body = json.loads(response["body"])
    print(json.dumps(body, indent=4))
else:
    print(response)