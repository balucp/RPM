import main_upload

event = {
    'context': {
        'resource-path': '/dev/upload'
    },
    'body-json': {
        "userID": "0",
        "datetime": "2021-07-30 14:58:41",
        "battery": 20,
        "sensorID": "80e1261d4f7a",
        "mode": "RESPIRATORY RATE",
        "sensorMode": "GEN",
        "packetNumber": 1,
        "totalPacket": 6,
        "recordCollectedBySensor": 5376,
        "recordReceivedByGateway": 1034,
        "dataColName": "{DDDDDDDDRRRRSSSSXXXYYYZZZTTTM}",
        "data": [
            "6104137a004400007d47f1685142a",
            "6104137a004400007d37ef685142a",
        ]
    }
}

response = main_upload.lambda_handler(event, None)
print(response)