import json
import numpy as np
import boto3
import math
import pytz
from decimal import Decimal
import datetime

import lib_common
import lib_settings as settings
from boto3.dynamodb.conditions import Key
from lib_common import convert_decimals_to_floats, update_skin_contact_data,check_skin_status_sequence, get_patient_timezone

import logging
if len(logging.getLogger().handlers) > 0:
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)


def update(item, res):
    if res=='minutes':
        logging.info(f"Update metric minutes cache. resolution = {res}, items = {item}")
        is_trigger_cache = handle_update_minutes(item)
    else:
        is_trigger_cache = False
    return is_trigger_cache

def handle_update_minutes(item, decimal_place=2):
    """
    Update the metric minutes cache using the latest sensor payload.

    Args:
        item (dict): Incoming sensor payload already enriched with cache-friendly
            fields such as `dashboardMode`, `dateTime`, `RR`, `HR`, `SpO2`, etc.
            The payload is expected to represent a single minute level record.
        decimal_place (int, optional): Precision used when converting numeric
            temperature and activity values to `Decimal`. Defaults to 2.

    Returns:
        bool: `True` when the cache is written and downstream lambda is triggered.

    Notes:
        - Filters out bad quality readings for RR mode before updating vitals.
        - Maintains battery, sync timestamps, latest valid timestamps, and skin
          contact history per modality (chest/finger).
        - Persists the consolidated record to DynamoDB and triggers the AI
          prediction lambda when applicable.
    """

    # Process the incoming item to filter out bad quality data
    vital_signs_items = lib_common.remove_bad_data([item], True)
    filtered_item = vital_signs_items[0] # output will be list of 1 item

    dashboard_mode = item['dashboardMode']

    new_skin_contact_data = []
    for data in vital_signs_items:
        skin_data = {
            "dateTime": data["dateTime"],
            "dashboardMode": data["dashboardMode"],
            "sensor_onskin_status": data["sensor_onskin_status"],
            "display_label": data.get("display_label"),
        }
        skin_data["sensor_onskin_status"]: {
            0: 0,
            "0": 0,
            1: 1,
            "1": 1,
            -1: -1,
            "-1": -1,
        }.get(data["sensor_onskin_status"], -1)

        if skin_data["sensor_onskin_status"] in [0, 1]:
            new_skin_contact_data.append(skin_data)

    logging.info(f"Logging new_skin_contact_data = {new_skin_contact_data}")

    if dashboard_mode in ['RR']:
        filtered_item = lib_common.filter_data_based_on_quality_status([filtered_item], settings.list_quality_to_keep)

        if len(filtered_item)==1:
            filtered_item = filtered_item[0]

        try:
            signal_quality = filtered_item["signal_quality_status"]
        except:
            signal_quality = -1

        signal_quality_match = any(element == signal_quality for element in settings.list_quality_to_keep)

    else:
        signal_quality_match = True


    item['userId'] = str(item['userId']) # force userId to be str
    item['battery'] = int(item['battery']) # force battery to be integer

    # Query existing cache record from minutes cache table
    table = boto3.resource('dynamodb').Table(settings.table_metric_minutes_cache)
    queryItems = table.query(
        KeyConditionExpression=Key('userId').eq(item['userId'])
    )
    queryItems = queryItems['Items']

    # Create new item to be inserted in cache
    new_item = {
            "userId": item["userId"],
            "dateTimeServerReceived": item["dateTimeServerReceived"],
            "dateTime": item["dateTime"],
            "dateTimeServerReceived": item["dateTimeServerReceived"],
            "battery": item['battery'],
            "dashboardMode": item["dashboardMode"],
            "sensorID": item["sensorID"],
            "hardwareMode": item["hardwareMode"],
            "last_sync": item["dateTimeGatewaySent"]
        }
    if 'utc_offset' in item:
        new_item['utc_offset'] = item['utc_offset']

    # If cache record exists, update the new item with existing values
    if len(queryItems) > 0:
        queryItems[0].update(new_item)
        new_item = queryItems[0].copy()

    # Update cache with latest value (chest and finger)
    if dashboard_mode=="RR":
        new_item["battery_chest"] = item["battery"]
        new_item["last_sync_chest"] = item["dateTimeGatewaySent"]
        new_item["dateTime_chest"] = item["dateTime"]
    elif dashboard_mode=="HR":
        new_item["battery_finger"] = item["battery"]
        new_item["last_sync_finger"] = item["dateTimeGatewaySent"]
        new_item["dateTime_finger"] = item["dateTime"]

    # check if it returns NaN
    # try:
    #     bool_is_response_nan = np.isnan(filtered_item["userId"])
    # except:
    #     bool_is_response_nan = True

    # update only if signal quality >= moderate
    # if signal_quality_match:
    #     is_trigger_cache = True # update table
    # else:
    #     is_trigger_cache = False
    is_trigger_cache = True

    # Update cache dict values
    if len(filtered_item)>0:
        # if not bool_is_response_nan: # this record is GOOD data

        # Update vital cache if it is GOOD data
        if not np.isnan(float(filtered_item["userId"])):
            
            cache_skin_contact = 0

            if dashboard_mode == "RR":
                try:
                    new_rr = int(item["RR"])
                    cache_skin_contact = 1
                    skin_contact_chest = 1
                    
                    new_item["dateTime_latest_valid_chest"] = item["dateTime"]
                except Exception as e:
                    new_rr = settings.val_replace_NaN
                    skin_contact_chest = 0
                    logging.error(f"Cannot convert RR to INT type. Error message is {e}")
                
                new_item['RR'] = new_rr
                new_item["skin_contact_chest"] = skin_contact_chest

            elif dashboard_mode == "HR":
                try: 
                    new_hr = int(item["HR"])
                    new_spo2 = int(item["SpO2"])
                    cache_skin_contact = 1
                    skin_contact_finger = 1

                    new_item["dateTime_latest_valid_finger"] = item["dateTime"]
                except Exception as e:
                    new_hr = settings.val_replace_NaN
                    new_spo2 = settings.val_replace_NaN
                    skin_contact_finger = 0
                    logging.error(f"Cannot convert HR or SpO2 to INT type. Error message is {e}")

                new_item["HR"] = new_hr
                new_item["SpO2"] = new_spo2
                new_item["skin_contact_finger"] = skin_contact_finger
            
            new_item["skin_contact"] = cache_skin_contact

        # Update other metrics
        if dashboard_mode == "RR":
            new_item["skinTemp"] = Decimal("{:.{}f}".format(item["skin_temperature"], decimal_place))
            new_item["bodyTemp"] = Decimal("{:.{}f}".format(item["body_temperature"], decimal_place))
            new_item["activity"] = Decimal("{:.{}f}".format(item["activity"], decimal_place))
            # new_item["dateTime_latest_valid_chest"] = item["dateTime"]
        # elif dashboard_mode == "HR":
        #     new_item["dateTime_latest_valid_finger"] = item["dateTime"]

    else:
        new_item["skin_contact"] = 0 # BAD
        if dashboard_mode == "RR":
            new_item["skin_contact_chest"] = 0
        elif dashboard_mode == "HR":
            new_item["skin_contact_finger"] = 0

    if 'skin_contact_data' in new_item:
        old_skin_contact_data = new_item['skin_contact_data']

        hr_list = [d for d in old_skin_contact_data if d.get("dashboardMode") == "HR"]
        rr_list = [d for d in old_skin_contact_data if d.get("dashboardMode") == "RR"]

        if new_skin_contact_data:
            latest_entry = new_skin_contact_data[0]
            dashboardmode = latest_entry.get("dashboardMode")
            if dashboardmode == "RR":
                rr_list.append(new_skin_contact_data[0])
                rr_list = rr_list[-4:]
            elif dashboardmode == "HR":
                hr_list.append(new_skin_contact_data[0])
                hr_list = hr_list[-4:]
            new_item['skin_contact_data'] = hr_list + rr_list
    else:
        if new_skin_contact_data:
            new_item['skin_contact_data'] = new_skin_contact_data

    new_item = update_skin_contact_data(
        latest_item = new_skin_contact_data,
        new_item = new_item,
        latest_datetime = item["dateTime"]
    )

    logging.info(f"Logging new_item after update skin_contact_data = {new_item}")

    if is_trigger_cache:
        new_item['source'] = settings.DATA_SOURCE["Sensor"]
        table.put_item(Item=new_item)
        logging.info(f"record added min-metric-cache {new_item}")
        try:
            logging.info({
                        "message": f"triggering aws lambda",
                        "level": "info",
                        "data": new_item
                    })

            func_payload = {
                "data" : convert_decimals_to_floats(new_item),
                "source" : settings.DATA_SOURCE["Sensor"]
            }
            logging.info({
                "event": "lambda_invoke_start",
                "lambda_function": settings.aws_lambda_ai_prediction_trigger,
                "data": func_payload["data"]
            })
            lambda_client = boto3.client('lambda')
            invoke_response = lambda_client.invoke(FunctionName=settings.aws_lambda_ai_prediction_trigger, 
                                InvocationType='RequestResponse',
                                Payload=json.dumps(func_payload))

            response_lambda = json.loads(invoke_response['Payload'].read())
            status = response_lambda['status']
            message = response_lambda['message']
            logging.info(
                {   "status": status,
                    "message": message,
                    "level": "info"
                }
            )
        except Exception as e:
            logging.error({
                    "message": f"Fail to invoke {settings.aws_lambda_ai_prediction_trigger}. error message is {e}.",
                    "level": "error"
                })
    else:
        logging.info(f"This input item does not trigger update {item}")

    return is_trigger_cache
