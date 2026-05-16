import json
import numpy as np
import datetime
import boto3
import math

import lib_settings as settings
import lib_query_data_syncing
import lib_common as common

# Extend common headers with method-specific override
common_header = {
    **settings.COMMON_HEADERS,
    "Access-Control-Allow-Methods": "GET"
    }


@common.check_valid_bearer
def lambda_handler(event, context):
    print(event)

    # modify input for AWS SAM
    event["params"] = {}
    event["context"] = {}
    event["params"]["querystring"] = event["queryStringParameters"]
    event["context"]["resource-path"] = event["path"]

    resource_path = event["context"]["resource-path"]
    resource_path_end = resource_path.split("/")[-1]

    stopDateTimeStr = event["params"]["querystring"]["stop_datetime"]
    startDateTimeStr = event["params"]["querystring"]["start_datetime"]
    data_type = event["params"]["querystring"]["data_type"]

    stopDateTime = datetime.datetime.strptime(
        stopDateTimeStr, "%Y-%m-%dT%H:%M:%S"
    )  # to datetime format
    startDateTime = datetime.datetime.strptime(
        startDateTimeStr, "%Y-%m-%dT%H:%M:%S"
    )  # to datetime format

    if (
        resource_path_end == "trends"
        and "querystring" in event["params"]
        and "list_of_ids" in event["params"]["querystring"]
    ):
        listOfIds = event["params"]["querystring"]["list_of_ids"]
        resolution = event["params"]["querystring"]["resolution"]
        try:  # check UTC offset
            input_utc_offset = event["params"]["querystring"]["utc_offset"]
            if input_utc_offset[0] == "-":  # negative offset
                input_utc_offset = input_utc_offset.replace(
                    "-", ""
                )  # remove negative sign
                input_utc_offset = input_utc_offset.split(":")
                utc_offset_hour = -int(input_utc_offset[0])
                utc_offset_minute = -int(input_utc_offset[1])
            else:
                input_utc_offset = input_utc_offset.split(":")
                utc_offset_hour = int(input_utc_offset[0])
                utc_offset_minute = int(input_utc_offset[1])

        except:  # set utc offset = 0
            utc_offset_hour = 0
            utc_offset_minute = 0

        utc_offset = [utc_offset_hour, utc_offset_minute]

        listOfIds = [str(item) for item in listOfIds.split(",")]
        _response = lib_query_data_syncing.get_data_syncing_trends_list(
            startDateTime, stopDateTime, resolution, utc_offset, listOfIds
        )
        response = ""
        return {
            "statusCode": 200,
            "headers": common_header,
            "body": json.dumps(
                {
                    "statusCode": 200,
                    "response": _response,
                }
            ),
        }

    elif (
        resource_path_end == "trends"
        and "querystring" in event["params"]
        and "id" in event["params"]["querystring"]
    ):
        resolution = event["params"]["querystring"]["resolution"]
        userID = event["params"]["querystring"]["id"]
        try:  # check UTC offset
            input_utc_offset = event["params"]["querystring"]["utc_offset"]
            if input_utc_offset[0] == "-":  # negative offset
                input_utc_offset = input_utc_offset.replace(
                    "-", ""
                )  # remove negative sign
                input_utc_offset = input_utc_offset.split(":")

                utc_offset_hour = -int(input_utc_offset[0])
                utc_offset_minute = -int(input_utc_offset[1])
            else:
                input_utc_offset = input_utc_offset.split(":")

                utc_offset_hour = int(input_utc_offset[0])
                utc_offset_minute = int(input_utc_offset[1])

        except:  # set utc offset = 0
            utc_offset_hour = 0
            utc_offset_minute = 0

        utc_offset = [utc_offset_hour, utc_offset_minute]
        response = lib_query_data_syncing.get_data_syncing_trends(
            userID, startDateTime, stopDateTime, resolution, utc_offset
        )
        return {
            "statusCode": 200,
            "headers": common_header,
            "body": json.dumps(
                {
                    "statusCode": 200,
                    "response": response,
                }
            ),
        }
