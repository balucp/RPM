import logging
import requests

# Set the request headers for authentication and content-type
HEADERS = {
    "accept": "*/*",
    "server-auth-key": 'myDataServerAuthKey',
    "Content-Type": "application/json",
}
URL = "https://devenv1.respiree.com/api/data-server/patient-details"

url = f"{URL}?patientIds=2155"

response = requests.get(url, headers=HEADERS)
if response.status_code != 200:
    print('failed')
else:
    print('pass')
