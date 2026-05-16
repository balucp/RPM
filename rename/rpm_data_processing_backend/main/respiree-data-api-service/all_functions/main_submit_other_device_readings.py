import json
import boto3
import sys
import traceback
from urllib.parse import urljoin
from datetime import datetime

from boto3.dynamodb.conditions import Key
import lib_settings as settings
from lib_common import (
    get_utc_timenow,
    convert_floats_to_decimals,
    check_valid_bearer_or_referer
)
from lib_settings import (
    table_metric_minutes_cache,
    db_primary_key,
    table_device_readings,
    COMMON_HEADERS,
)
from lib_common import (
    insert_to_process_cache,
    convert_decimals_to_floats,
    update_device_last_connection,
)

import logging

if len(logging.getLogger().handlers) > 0:
    # The Lambda environment pre-configures a handler logging to stderr. If a handler is already configured,
    # `.basicConfig` does not execute. Thus we set the level directly.
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)

# Extend common headers with method-specific override
common_header = {**COMMON_HEADERS, "Access-Control-Allow-Methods": "POST"}

import lib_update_spot_cache

@check_valid_bearer_or_referer #TODO: change to check_valid_bearer when app is ready
def lambda_handler(event, context):

    logging.info(f"event: {event}")

    try:
        request_id = context.aws_request_id

        resource_path = event.get("path", "")
        resource_path_end = resource_path.split("/")[-1]

        body = json.loads(event["body"])
        observations = body.get("data", {})

        logging.info(
            {
                "request_id": request_id,
                "message": "received input",
                "event": event,
                "body": body,
                "level": "info",
            }
        )
        allowed_reasource = ["bp-device", "emr"]

        if resource_path_end in allowed_reasource:

            if resource_path_end == "bp-device":
                mandatory_fields = [
                    "bloodPressureSystolic",
                    "bloodPressureDiastolic",
                    "deviceId",
                    "userId"
                ]
                user_id = body["userId"]
            elif resource_path_end == "emr":
                mandatory_fields = ["user_id", "data", "datetime_data_collected"]
                user_id = body["user_id"]

            if all(key in body for key in mandatory_fields):

                if isinstance(user_id, int):
                    user_id = str(user_id)

                if resource_path_end == "bp-device":
                    bp_sys = body["bloodPressureSystolic"]
                    bp_dia = body["bloodPressureDiastolic"]
                    bp_device_id = body["deviceId"]
                    source = "bp-device"
                    data_source = settings.DATA_SOURCE["Other"]

                    update_device_last_connection(
                        bp_device_id,
                        urljoin(
                            settings.UI_URL_REST_API_BASE,
                            settings.URL_UPDATE_EXTERNAL_DEVICE_LAST_CONNECTION,
                        ),
                        settings.UI_REST_API_HEADER,
                        request_id,
                    )

                else:
                    source = "emr"
                    data_source = settings.DATA_SOURCE["EMR"]

                pk = f"{user_id}#{source}"

                # get date time from server
                _, utc_datetime = get_utc_timenow()

                # save bp-device data to DB
                data_table = boto3.resource("dynamodb").Table(table_device_readings)

                item = {
                    "pk": pk,
                    "datetime": utc_datetime,
                    "user_id": user_id,
                }
                if resource_path_end == "bp-device":
                    item.update({"bp_sys": bp_sys, "bp_dia": bp_dia})
                else:
                    dt_str = body.get("datetime_data_collected")
                    data_collected_datetime = datetime.fromisoformat(dt_str).strftime("%Y-%m-%d %H:%M:%S")
                    item.update(
                        {
                            "hr": observations.get("hr"),
                            "rr": observations.get("rr"),
                            "bp_sys": observations.get("bp_sys"),
                            "bp_dia": observations.get("bp_dia"),
                            "spo2": observations.get("spo2"),
                            "body_temperature": observations.get("body_temperature"),
                            "blood_sugar": observations.get("blood_sugar"),
                            "weight": observations.get("weight"),
                            "datetime_data_collected": data_collected_datetime,
                        }
                    )
                items = convert_floats_to_decimals(item)
                data_table.put_item(Item=items)
                logging.info(
                    {
                        "event": "save data to otherDeviceReadingTable",
                        "item_pk": items.get("pk"),
                        "item_content": items,
                    }
                )

                """create entry in process-in-progress table"""
                insert_to_process_cache(items, data_source.lower(), request_id)

                ## Update minute cache
                """
                Update minute cache with the latest valid health input. If there's no previous record, create it.
                """
                minute_cache = boto3.resource("dynamodb").Table(
                    table_metric_minutes_cache
                )
                query_response = minute_cache.query(
                    KeyConditionExpression=Key(db_primary_key).eq(user_id)
                )

                if resource_path_end == "bp-device":
                    source_name = "other"
                    vital_datetime = utc_datetime
                else:
                    source_name = "emr"
                    vital_datetime = item.get("datetime_data_collected")

                # keep only non-Null/None and not empty values
                exclude = ["user_id", "datetime", "aws_request_id", "pk"]
                valid_input = {
                    f"{source_name}_" + key: value
                    for key, value in items.items()
                    if value and key not in exclude
                }
                valid_input.update({"datetime_" + key: vital_datetime for key in valid_input})
                if query_response["Count"] > 0:
                    updated = query_response["Items"][0]
                    updated["dateTime"] = items["datetime"]
                else:
                    updated = {"userId": user_id, "dateTime": items["datetime"]}
                updated["source"] = data_source
                updated.update(valid_input)
                minute_cache.put_item(Item=updated)

                spot_item = {}
                if resource_path_end == "bp-device":
                    spot_item["userId"] = items["pk"]
                    spot_item["bp_sys"] = items.get("bp_sys")
                    spot_item["bp_dia"] = items.get("bp_dia")
                    spot_item["dateTimeServerReceived"] = items["datetime"]
                    spot_item["dateTime"] = items["datetime"]
                else:
                    spot_item["userId"] = items["pk"]
                    spot_item["hr"] = items.get("hr")
                    spot_item["rr"] = items.get("rr")
                    spot_item["bp_sys"] = items.get("bp_sys")
                    spot_item["bp_dia"] = items.get("bp_dia")
                    spot_item["spo2"] = items.get("spo2")
                    spot_item["body_temperature"] = items.get("body_temperature")
                    spot_item["blood_sugar"] = items.get("blood_sugar")
                    spot_item["weight"] = items.get("weight")
                    spot_item["dateTimeServerReceived"] = items["datetime"]
                    spot_item["dateTime"] = items["datetime_data_collected"]
                lib_update_spot_cache.update(spot_item)

                # Invoke the AI prediction Lambda function to calculate the prediction score
                try:
                    key_mapping = {"user_id": "userId", "datetime": "dateTime"}
                    if resource_path_end == "bp-device":
                        key_mapping.update(
                            {
                                "bp_sys": "BP_Sys",
                                "bp_dia": "BP_Dia",
                            }
                        )
                    newItems = {
                        new_key: items[old_key]
                        for old_key, new_key in key_mapping.items()
                        if old_key in items
                    }
                    newItems = convert_floats_to_decimals(newItems)
                    logging.info(
                        {
                            "message": f"triggering aws lambda",
                            "level": "info",
                            "data": newItems,
                        }
                    )

                    func_payload = {
                        "data": convert_decimals_to_floats(newItems),
                        "source": data_source,
                    }
                    logging.info(
                        {
                            "event": "lambda_invoke_start",
                            "lambda_function": settings.aws_lambda_ai_prediction_trigger,
                            "data": func_payload["data"],
                        }
                    )
                    lambda_client = boto3.client("lambda")
                    invoke_response = lambda_client.invoke(
                        FunctionName=settings.aws_lambda_ai_prediction_trigger,
                        InvocationType="RequestResponse",
                        Payload=json.dumps(func_payload),
                    )

                    response_lambda = json.loads(invoke_response["Payload"].read())
                    status = response_lambda["status"]
                    message = response_lambda["message"]
                    logging.info(
                        {"status": status, "message": message, "level": "info"}
                    )
                except Exception as e:
                    logging.error(
                        {
                            "message": f"Fail to invoke {settings.aws_lambda_ai_prediction_trigger}. error message is {e}.",
                            "level": "error",
                        }
                    )

                return {
                    "statusCode": 200,
                    "headers": common_header,
                    "body": json.dumps(
                        {
                            "statusCode": 200,
                            "response": "api executed successfully",
                        }
                    ),
                }
            else:
                logging.error(
                    f"failed request  /data/others. Mandatory fields are missing in request"
                )
                return {
                    "statusCode": 400,
                    "headers": common_header,
                    "body": json.dumps(
                        {
                            "statusCode": 400,
                            "response": "Mandatory fields are missing in request",
                        }
                    ),
                }
    except Exception as e:
        exc_type, exc_value, exc_traceback = sys.exc_info()
        err = "\n".join(traceback.format_exception(*sys.exc_info()))
        logging.error(f"failed request  /data/others. error message is {err}")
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
