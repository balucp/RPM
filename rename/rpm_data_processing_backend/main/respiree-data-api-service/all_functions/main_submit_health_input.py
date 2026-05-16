import json
import boto3
from boto3.dynamodb.conditions import Key
import lib_settings as settings
from lib_common import (
    get_utc_timenow,
    is_valid_datetime_format,
    check_valid_bearer,
    convert_floats_to_decimals,
)
from lib_settings import table_health_input_name, table_metric_minutes_cache, db_primary_key
from lib_common import insert_to_process_cache, convert_decimals_to_floats

import logging

if len(logging.getLogger().handlers) > 0:
    # The Lambda environment pre-configures a handler logging to stderr. If a handler is already configured,
    # `.basicConfig` does not execute. Thus we set the level directly.
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)

# Extend common headers with method-specific override
common_header = {
    **settings.COMMON_HEADERS, 
    "Access-Control-Allow-Methods": "POST"
    }

# TODO:Than. authentication
# TODO:Than. write doc including diagram and expected inputs (required fields)
# TODO:Than. read table name, pk, and sk from template.yaml instead of hardcoding it
# TODO:Than. write unit test case

"""
* return the appropriate HTTP status code to indicate the success or failure of the POST request. For example, use 201 Created for successful resource creation and 400 Bad Request for client-side errors.
* Include Version in Request Headers - Consider incorporating versioning in your API to allow for future changes without breaking existing clients. Include the version information in the API endpoint or headers.
"""


@check_valid_bearer
def lambda_handler(event, context):
    """
    expected input
    * user_id
    * datetime_data_collected (yyyy-mm-ddThh:mm:ss)
    * data.bp_sys
    * data.bp_dia
    * data.weight
    * data.blood_sugar
    * data.rr
    * data.hr
    * data.spo2
    * data.body_temperature

    store in table
    * user_id
    * datetime (yyyy-mm-dd hh:mm:ss)
    * aws_request_id
    * data_bp_sys
    * data_bp_dia
    * data_weight
    * data_blood_sugar
    * data_rr
    * data_hr
    * data_spo2
    * data_body_temp
    * datetime_server_received
    """

    request_id = context.aws_request_id  # lambda request id

    # convert event body to dict
    body = json.loads(event["body"])

    logging.info(
        {
            "request_id": request_id,
            "message": "received input",
            "event": event,
            "body": body,
            "level": "info",
        }
    )

    try:

        # extract data from the body
        user_id = body["user_id"]
        datetime = body["datetime_data_collected"]
        data_bp_sys = body["data"]["bp_sys"]
        data_bp_dia = body["data"]["bp_dia"]
        data_weight = body["data"]["weight"]
        data_blood_sugar = body["data"]["blood_sugar"]
        data_rr = body["data"]["rr"]
        data_hr = body["data"]["hr"]
        data_spo2 = body["data"]["spo2"]
        data_body_temp = body["data"]["body_temperature"]

        if is_valid_datetime_format(datetime):

            # convert datetime format
            datetime = datetime.replace("T", " ")

            # get date time from server
            _, datetime_server_received = get_utc_timenow()

            # initialize the DynamoDB table resource
            table_health_input = boto3.resource("dynamodb").Table(
                table_health_input_name
            )

            # create item to be saved
            items = {
                "user_id": user_id,
                "datetime": datetime,
                "datetime_server_received": datetime_server_received,
                "aws_request_id": request_id,
                "data_bp_sys": data_bp_sys,
                "data_bp_dia": data_bp_dia,
                "data_weight": data_weight,
                "data_blood_sugar": data_blood_sugar,
                "data_rr": data_rr,
                "data_hr": data_hr,
                "data_spo2": data_spo2,
                "data_body_temp": data_body_temp,
            }

            # convert flot to Decimal before putting it to DynamoDB
            items = convert_floats_to_decimals(items)

            # save item to DynamoDB
            table_health_input.put_item(Item=items)

            """create entry in process-in-progress table"""
            insert_to_process_cache(items,'health_input',request_id)

            ## Update minute cache
            """
            Update minute cache with the latest valid health input. If there's no previous record, create it.
            """
            minute_cache = boto3.resource("dynamodb").Table(table_metric_minutes_cache)
            query_response = minute_cache.query(
                KeyConditionExpression=Key(db_primary_key).eq(user_id)
            )

            # keep only non-Null/None and not empty values
            exclude = ["user_id", "datetime", "datetime_server_received", "aws_request_id"]
            valid_input = { "manual_" + key: value for key,value in items.items() if value and key not in exclude }
            valid_input.update({"datetime_" + key: datetime for key in valid_input})
            if query_response['Count'] > 0:
                updated = query_response['Items'][0]
                updated["dateTime"] = items["datetime"]
            else:
                updated = {
                    "userId": user_id,
                    "dateTime": items["datetime"]
                }
            updated["source"] = settings.DATA_SOURCE["MHI"]
            updated.update(valid_input)
            minute_cache.put_item(Item=updated)
            try:
                key_mapping = {
                    'data_rr': 'RR',
                    'data_hr': 'HR',
                    'data_spo2': 'SpO2',
                    'data_body_temp': 'body_temperature',
                    'data_bp_sys': 'BP_Sys',
                    'data_bp_dia': 'BP_Dia',
                    'user_id': 'userId',
                    'datetime': 'dateTime'
                }
                newItems = {
                    new_key: items[old_key]
                    for old_key, new_key in key_mapping.items()
                    if old_key in items
                }
                newItems = convert_floats_to_decimals(newItems)
                logging.info({
                        "message": f"triggering aws lambda",
                        "level": "info",
                        "data": newItems
                    })
            
                func_payload = {
                        "data" : convert_decimals_to_floats(newItems),
                        "source" : settings.DATA_SOURCE["MHI"]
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

            is_successful = True
            response = "record has been created"

    except Exception as e:

        response = f"unable to create health input record. error message is {e}"
        is_successful = False

        logging.error(
            {
                "request_id": request_id,
                "message": response,
                "level": "error",
            }
        )

    return {
        "statusCode": 200 if is_successful else 400,
        "headers": common_header,
        "body": json.dumps(
            {
                "statusCode": 200 if is_successful else 400,
                "response": response,
            }
        ),
    }
