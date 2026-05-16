import json
import boto3
import sys
import traceback
import json
import pytz
import datetime

from boto3.dynamodb.conditions import Key, Attr
from lib_common import (
    check_valid_bearer,
)
from lib_settings import (
    table_processing_in_progress, COMMON_HEADERS
)
import logging

if len(logging.getLogger().handlers) > 0:
    # The Lambda environment pre-configures a handler logging to stderr. If a handler is already configured,
    # `.basicConfig` does not execute. Thus we set the level directly.
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)

# Extend common headers with method-specific override
common_header = {
    **COMMON_HEADERS,
    "Access-Control-Allow-Methods": "GET"
    }

@check_valid_bearer
def lambda_handler(event, context):
    logging.info(f"event: {event}")

    try:

        event["params"] = {}
        event["context"] = {}
        event["params"]["querystring"] = event["queryStringParameters"]
        event["context"]["resource-path"] = event["path"]

        queryParams = event["params"]["querystring"]
        query_time_start = queryParams["query_time_start"]
        query_time_end = queryParams["query_time_end"]
        user_ids = queryParams["user_ids"]
        resolution = queryParams["resolution"]

        user_list = [id.strip() for id in user_ids.split(",")]
        query_time_start = pytz.utc.localize(
            datetime.datetime.strptime(query_time_start, "%Y-%m-%dT%H:%M:%S")
        )
        query_time_end = pytz.utc.localize(
            datetime.datetime.strptime(query_time_end, "%Y-%m-%dT%H:%M:%S")
        )
        if resolution == "hourly":

            start_datetime_str = query_time_start.strftime("%Y-%m-%d %H:%M:%S")
            end_datetime_str = query_time_end.strftime("%Y-%m-%d %H:%M:%S")
            key = "timestamp_hourly"

        if resolution == "daily":

            start_datetime_str = query_time_start.strftime("%Y-%m-%d %H:%M:%S")
            end_datetime_str = query_time_end.strftime("%Y-%m-%d %H:%M:%S")
            key = "timestamp_daily"

        db_table_processing_in_progress = boto3.resource("dynamodb").Table(
            table_processing_in_progress
        )

        user_in_progress = []
        for user_id in user_list:
            sensor_items = db_table_processing_in_progress.query(
                KeyConditionExpression=Key("userid_datasource").eq(f"{user_id}#sensor"),
                FilterExpression=Attr(key).between(
                    str(start_datetime_str), str(end_datetime_str)
                ),
                ScanIndexForward=False,
            )

            if len(sensor_items["Items"]) > 0:
                user_in_progress.append(user_id)
                continue

            mhi_items = db_table_processing_in_progress.query(
                KeyConditionExpression=Key("userid_datasource").eq(f"{user_id}#health_input"),
                FilterExpression=Attr(key).between(
                    str(start_datetime_str), str(end_datetime_str)
                ),
                ScanIndexForward=False,
            )

            if len(mhi_items["Items"]) > 0:
                user_in_progress.append(user_id)
                continue


            other_items = db_table_processing_in_progress.query(
                KeyConditionExpression=Key("userid_datasource").eq(f"{user_id}#other"),
                FilterExpression=Attr(key).between(
                    str(start_datetime_str), str(end_datetime_str)
                ),
                ScanIndexForward=False,
            )

            if len(other_items["Items"]) > 0:
                user_in_progress.append(user_id)
                continue

        result = {"user_in_progress": user_in_progress}
        logging.info(f'user_in_progress is  {user_in_progress} on {str(datetime.datetime.now())}')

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
    except Exception as e:
        exc_type, exc_value, exc_traceback = sys.exc_info()
        err = "\n".join(traceback.format_exception(*sys.exc_info()))
        logging.error(f"failed request  /api/processing. error message is {err}")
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