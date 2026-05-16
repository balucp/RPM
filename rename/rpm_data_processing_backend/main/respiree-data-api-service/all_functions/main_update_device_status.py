import json
import datetime
import boto3
from boto3.dynamodb.conditions import Key, Attr
import logging

import lib_update_devices_status
import lib_settings


logger = logging.getLogger()
# # logger.setLevel(logging.INFO)

# logging.basicConfig(level=logging.INFO)
# # print(len(logging.getLogger().handlers))

if len(logging.getLogger().handlers) > 0:
    # The Lambda environment pre-configures a handler logging to stderr. If a handler is already configured,
    # `.basicConfig` does not execute. Thus we set the level directly.
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)




def lambda_handler(event, context):
    logger.info({
        "event": "event",
        "input": event,
    })


    date_time = event['date_time'].replace(' ', 'T')
    
    
    """
    Update thru REST API
    """
    # update sensor last connection time
    sensorID = event['sensorID']
    url_POST_updateSensorLastConnectionTime = lib_settings.UI_URL_REST_API_BASE + lib_settings.UI_URL_REST_API_updateSensorLastConnectionTime
    

    data_payload = {
        "macId": sensorID,
        "lastConnectionTime": date_time
    }

    response = lib_update_devices_status.send_POST(url_POST_updateSensorLastConnectionTime, lib_settings.UI_REST_API_HEADER, data_payload)


    return {
        'statusCode': 200,
        'body': json.dumps('updated sucessfully')
    }



# url_POST_updateSensorLastConnectionTime = lib_settings.UI_URL_REST_API_BASE + lib_settings.UI_URL_REST_API_updateSensorLastConnectionTime
        

# data_payload = {
#     "macId": "80e1261dc056",
#     "lastConnectionTime": "2021-08-06 03:01:09"
# }
# response = lib_update_devices_status.send_POST(url_POST_updateSensorLastConnectionTime, lib_settings.UI_REST_API_HEADER, data_payload)

# print(response)

