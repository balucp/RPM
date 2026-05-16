import json
import boto3
import sys
import traceback
import json
import pytz
import datetime

from boto3.dynamodb.conditions import Key, Attr
from lib_common import check_valid_bearer, convert_decimals_to_floats
from lib_settings import (
    table_metric_hourly_cache_staging,
    COMMON_HEADERS,
    val_replace_NaN,
)

import logging

if len(logging.getLogger().handlers) > 0:
    # The Lambda environment pre-configures a handler logging to stderr. If a handler is already configured,
    # `.basicConfig` does not execute. Thus we set the level directly.

    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)
# Extend common headers with method-specific override

common_header = {**COMMON_HEADERS, "Access-Control-Allow-Methods": "GET"}

staging_table = boto3.resource("dynamodb").Table(table_metric_hourly_cache_staging)

val_nan = val_replace_NaN


def paginate_list(data, page=1, limit=10):
    total_items = len(data)
    total_pages = (total_items + limit - 1) // limit

    start = (page - 1) * limit
    end = start + limit
    items = data[start:end]

    return {
        "items": items,
        "page": page,
        "limit": limit,
        "total_items": total_items,
        "total_pages": total_pages,
        "has_next": page < total_pages,
        "has_prev": page > 1,
    }


def handle_query_vital_readings(user_list, start_datetime, end_datetime, page, limit):
    try:
        user_list = user_list.split(",")
        readings = []
        output_response = {"data": [], "totalCount": 0}

        for user_id in user_list:
            user_id = f"{user_id}#sensor#minutes"

            queryItems = []

            key_condition_expression = Key("userId").eq(str(user_id)) & Key(
                "dateTimeUpdated"
            ).between(start_datetime, end_datetime)

            projection_expression = "dateTimeUpdated, patient_id, rr,hr,spo2,rr_td,rr_dc,skin_temperature,activity,chest_signal_quality,finger_signal_quality,finger_skin_contact,chest_skin_contact,sensor_name,gateway_name,sensor_battery"
            queryResponse = staging_table.query(
                KeyConditionExpression=key_condition_expression,
                ProjectionExpression=projection_expression,
            )
            if len(queryResponse["Items"]) > 0:
                queryItems.extend(queryResponse["Items"])
            while "LastEvaluatedKey" in queryResponse:
                queryResponse = staging_table.query(
                    KeyConditionExpression=key_condition_expression,
                    ProjectionExpression=projection_expression,
                    ExclusiveStartKey=queryResponse["LastEvaluatedKey"],
                )
                queryItems.extend(queryResponse["Items"])
            readings.extend(queryItems)
        if len(readings) > 0:
            readings.sort(key=lambda x: x["dateTimeUpdated"], reverse=True)
        paginated_result = paginate_list(readings, page, limit)
        page_data = paginated_result["items"]
        output_response["totalCount"] = len(readings)

        for data in page_data:

            data_dict = {
            "timestamp": data["dateTimeUpdated"],
            "patient_id": data["patient_id"] if "patient_id" in data else val_nan,
            "data": {
                "rr": data["rr"] if "rr" in data else val_nan,
                "hr": data["hr"] if "hr" in data else val_nan,
                "spo2": data["spo2"] if "spo2" in data else val_nan,
                "rr_td": data["rr_td"] if "rr_td" in data else val_nan,
                "rr_dc": data["rr_dc"] if "rr_dc" in data else val_nan,
                "skin_temperature": data["skin_temperature"] if "skin_temperature" in data else val_nan,
                "activity": data["activity"] if "activity" in data else val_nan,
                "chest_signal_quality": data["chest_signal_quality"] if "chest_signal_quality" in data else val_nan,
                "finger_signal_quality": data["finger_signal_quality"] if "finger_signal_quality" in data else val_nan,
                "finger_skin_contact": data["finger_skin_contact"] if "finger_skin_contact" in data else val_nan,
                "chest_skin_contact": data["chest_skin_contact"] if "chest_skin_contact" in data else val_nan,
                "risk_probability": val_nan,
            },
            "device": {
                "sensor_name": data["sensor_name"] if "sensor_name" in data else val_nan,
                "gateway_name": data["gateway_name"] if "gateway_name" in data else val_nan,
                "sensor_battery": data["sensor_battery"] if "sensor_battery" in data else val_nan
            }
            }

            data_dict = convert_decimals_to_floats(data_dict)
            output_response["data"].append(data_dict)
        return output_response,False
    except Exception as e:
        exc_type, exc_value, exc_traceback = sys.exc_info()
        err = "\n".join(traceback.format_exception(*sys.exc_info()))
        logging.error(f"Error in handle_query_vital_readings(). error message is {err}")
        return err,True

def is_valid_datetime_format(date_str):
    try:
        datetime.datetime.strptime(date_str, '%Y-%m-%dT%H:%M:%S')
        return True
    except ValueError:
        return False

@check_valid_bearer
def lambda_handler(event, context):
    logging.info(f"event: {event}")

    try:
        event["params"] = {}
        event["context"] = {}
        event["params"]["querystring"] = event["queryStringParameters"]

        params = event.get("params", {}).get("querystring", {})
        user_list = params.get("userid")
        start_datetime = params.get("start")
        end_datetime = params.get("end")
        page = params.get("page")
        limit = params.get("limit")

        has_validation_error = False
        if not user_list:
            result =  {
                "error": "Missing required parameters: userid is required."
            }
            has_validation_error = True
        if not start_datetime:
            result = {
                "error": "Missing required parameters: start is required."
            }
            has_validation_error = True
        if not end_datetime:
            result = {
                "error": "Missing required parameters: end is required."
            }
            has_validation_error = True
        if not page:
            result = {
                "error": "Missing required parameters: page is required."
            }
            has_validation_error = True
        if not limit:
            result = {
                "error": "Missing required parameters: limit is required."
            }
            has_validation_error = True

        if has_validation_error == True:
            return {
                "statusCode": 400,
                "headers": common_header,
                "body": json.dumps(
                    {
                        "statusCode": 400,
                        "response": result,
                    }
                ),
            } 

     
        if is_valid_datetime_format(start_datetime) == False:
            result = {
                "error": "Incorrect format: start should be in  YYYY-MM-DDTHH:MM:SS"
            }
            has_validation_error = True
        if is_valid_datetime_format(end_datetime) == False:
            result = {
                "error": "Incorrect format: end should be in  YYYY-MM-DDTHH:MM:SS"
            }
            has_validation_error = True

        if has_validation_error == True:
            return {
                "statusCode": 400,
                "headers": common_header,
                "body": json.dumps(
                    {
                        "statusCode": 400,
                        "response": result,
                    }
                ),
            } 

        if type(page) == str:
            page = int(page)
        if type(limit) == str:
            limit = int(limit)
        start_datetime = start_datetime.replace('T',' ')
        end_datetime = end_datetime.replace('T',' ')

        result,has_error = handle_query_vital_readings(
            user_list, start_datetime, end_datetime, page, limit
        )

        if has_error == False:
            return {
                "statusCode": 200,
                "headers": common_header,
                "body": json.dumps(
                    {
                        "statusCode": 200,
                        "response": result,
                    }
                ),
            }
        else:
            return {
                "statusCode": 400,
                "headers": common_header,
                "body": json.dumps(
                    {
                        "statusCode": 400,
                        "response": result,
                    }
                ),
            } 
    except Exception as e:
        exc_type, exc_value, exc_traceback = sys.exc_info()
        err = "\n".join(traceback.format_exception(*sys.exc_info()))
        logging.error(f"failed request /api/vitals/readings. error message is {err}")
        return {
            "statusCode": 400,
            "headers": common_header,
            "body": json.dumps(
                {
                    "statusCode": 400,
                    "response": "Error in API",
                }
            ),
        }
