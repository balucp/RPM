import json
import sys
import traceback
import numpy as np
import pandas as pd
import datetime
import pytz
import boto3
import requests
import operator

import lib_common as common
import lib_settings as settings
import lib_query
import lib_update_cache_incremental
from urllib.parse import urljoin

from boto3.dynamodb.conditions import Key
from decimal import Decimal

import logging
if len(logging.getLogger().handlers) > 0:
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)


# @common.check_valid_server_server_auth
def lambda_handler(event, context):
    logging.info(event)
    successful = False

    for i in range(len(event["Records"])):
        try:
            action = event["Records"][i]["eventName"]
            if action != "REMOVE":
                if "NewImage" in event["Records"][i]["dynamodb"]:
                    new_image = lib_update_cache_incremental.convert_dynamodb_item(event["Records"][i]["dynamodb"]["NewImage"])
                    minute_response = event["Records"][i]["dynamodb"]["NewImage"]
                    lib_update_cache_incremental.update_patient_list_cache(event["Records"][i]["dynamodb"]["NewImage"], new_image, 'minutes')
                else:
                    new_image = minute_response = None
                if "OldImage" in event["Records"][i]["dynamodb"]:
                    old_image = lib_update_cache_incremental.convert_dynamodb_item(event["Records"][i]["dynamodb"]["OldImage"])
                else:
                    old_image = None

                start_date, stop_date = lib_update_cache_incremental.daily_start_stop_timeframe(user_id=new_image["userId"], time_utc_str=new_image["dateTime"])

                response = lib_update_cache_incremental.handle_update_daily_cache(
                    user_id=new_image["userId"],
                    start_datetime=start_date,
                    stop_datetime=stop_date,
                    old_item=old_image,
                    new_item=new_image
                )
                daily_response = response
                lib_update_cache_incremental.update_patient_list_cache(response, new_image, 'daily')

                start_date, stop_date = lib_update_cache_incremental.hourly_start_stop_timeframe(user_id=new_image["userId"], time_utc_str=new_image["dateTime"])

                response = lib_update_cache_incremental.handle_update_hourly_cache(
                    user_id=new_image["userId"],
                    start_datetime=start_date,
                    stop_datetime=stop_date,
                    old_item=old_image,
                    new_item=new_image
                )
                hourly_response = response
                lib_update_cache_incremental.update_patient_list_cache(response, new_image, 'hourly')

                lib_update_cache_incremental.update_master_cache(minute_response, hourly_response, daily_response, new_image)
                #Sending to frontend real-time trigger as EWS to align with the rest of the front-end naming convention
                if "NEWS" in response:
                    event["Records"][i]["dynamodb"]["NewImage"]["EWS"] = { "N": response["NEWS"] }

                successful = True

                lambda_client = boto3.client('lambda')
                invoke_response = lambda_client.invoke(FunctionName=settings.aws_lambda_socket_trigger,
                                    InvocationType='Event',
                                    Payload=json.dumps(event, default=float))
            else:
                response = 'Invalid input'

        except Exception as e:
            logging.error('Exception: {}'.format(e))
            response = 'Exception has occurred'

    return {
        'statusCode': 200 if successful else 400,
        'headers': {
            'Access-Control-Allow-Headers' : 'Content-Type',
            'Access-Control-Allow-Origin': '*', # Allow from anywhere 
            'Access-Control-Allow-Methods': 'GET' # Allow only GET request 
        },
        'body': json.dumps({
            'statusCode': 200 if successful else 400,
            'response': response,
        }, default=float)
    }
