import main_upload_staging_processing
import requests
import json
import lib_settings as settings
import os
import sys
sys.path.append(os.path.dirname(os.path.dirname(os.path.realpath(__file__))))
from configs import secrets


event = {
    'path': '/api/staging/process',
    "body": json.dumps({ "user_ids": "2218" , "timestamp": "2025-11-26 08:30:00"})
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

response = main_upload_staging_processing.lambda_handler(event, None)

print(response)
