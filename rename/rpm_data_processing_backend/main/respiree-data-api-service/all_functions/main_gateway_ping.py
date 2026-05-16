import logging

logger = logging.getLogger()
logger.setLevel("INFO")

logger.info("starting respiree_gateway_ping")

import json
import os
from datetime import datetime, timezone, timedelta
import math
import pytz

import boto3
import boto3.exceptions
import requests

import lib_settings as settings
from lib_update_compliance import cache_table_update

# Extend common headers with method-specific override
common_header = {
    **settings.COMMON_HEADERS,
    "Access-Control-Allow-Methods": "POST"
    }


def get_secret_value(secret_arn):
    session = boto3.session.Session()
    client = session.client(
        service_name="secretsmanager", region_name=os.environ.get("AWS_REGION")
    )

    try:
        get_secret_value_response = client.get_secret_value(SecretId=secret_arn)
        if "SecretString" in get_secret_value_response:
            secret = get_secret_value_response["SecretString"]
            # Parse the secret string into a dictionary if it's JSON
            try:
                secret = json.loads(
                    secret
                )  # Convert the JSON string to a Python dictionary
            except json.JSONDecodeError:
                raise ValueError("The secret string is not in JSON format.")
        else:
            secret = get_secret_value_response["SecretBinary"]
        return secret
    except boto3.exceptions.botocore.exceptions.ClientError as client_err:
        raise Exception(f"Couldn't retrieve secret: {client_err}")


def lambda_handler(event, context):
    logger.info("event: %s", event)

    headers = event.get("headers")
    bearer_token = headers.get("Authorization")

    body = json.loads(event.get("body"))
    gateway_mac = body.get("gateway_mac")
    source = body.get("source")
    last_connection_time = (
        datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    )
    patient_id = body.get("patientId", None)
    fw_version = body.get("fwVersion", None)

    # gateway application mode
    if patient_id:
        try:
            response = update_application_last_connection(
                bearer_token=bearer_token,
                patient_id=patient_id,
                last_connection_time=last_connection_time,
                fw_version=fw_version,
            )
            store_gateway_ping(
                gateway_mac=gateway_mac,
                ping_timestamp=last_connection_time,
                source=source,
                user_id=patient_id,
            )
        except requests.exceptions.HTTPError as http_err:
            message = f"HTTP Error when POST to /api/gateway/app-mode/last-connection-time: {http_err}"
            logger.exception(message)
            return format_response(
                status_code=(
                    http_err.response.status_code
                    if http_err.response.status_code
                    else 500
                ),
                message=message,
                error=http_err,
            )
        except requests.exceptions.ConnectionError as conn_err:
            message = f"Connection Error when POST to /api/gateway/app-mode/last-connection-time: {conn_err}"
            logger.exception(message)
            return format_response(
                status_code=502,
                message=message,
                error=conn_err,
            )
        except requests.exceptions.Timeout as timeout_err:
            message = f"Timeout Error when POST to /api/gateway/app-mode/last-connection-time: {timeout_err}"
            logger.exception(message)
            return format_response(
                status_code=504,
                message=message,
                error=timeout_err,
            )
        except requests.exceptions.RequestException as req_err:
            message = f"Request Error when POST to /api/gateway/app-mode/last-connection-time: {req_err}"
            logger.exception(message)
            return format_response(
                status_code=400,
                message=message,
                error=req_err,
            )
        except boto3.exceptions.botocore.exceptions.ClientError as client_err:
            message = f"Client Error when saving into DynamoDB: {client_err}"
            logger.exception(message)
            return format_response(
                status_code=400,
                message=message,
                error=client_err,
            )
        except Exception as err:
            message = f"Unexpected Error Occurred: {err}"
            logger.exception(message)
            return format_response(status_code=500, message=message, error=err)

    # physical gateway mode
    else:
        try:
            response = get_patient_id_from_mac_id(gateway_mac=gateway_mac)
            patient_id = response.get("patientId")
            store_gateway_ping(
                gateway_mac=gateway_mac,
                ping_timestamp=last_connection_time,
                source=source,
                user_id=patient_id,
            )
        except requests.exceptions.HTTPError as http_err:
            message = f"HTTP Error when GET to /gateway/assigned-patient/{gateway_mac}: {http_err}"
            logger.exception(message)
            return format_response(
                status_code=(
                    http_err.response.status_code
                    if http_err.response.status_code
                    else 500
                ),
                message=message,
                error=http_err,
            )
        except requests.exceptions.ConnectionError as conn_err:
            message = f"Connection Error when GET to /gateway/assigned-patient/{gateway_mac}: {conn_err}"
            logger.exception(message)
            return format_response(status_code=502, message=message, error=conn_err)
        except requests.exceptions.Timeout as timeout_err:
            message = f"Timeout Error when GET to /gateway/assigned-patient/{gateway_mac}: {timeout_err}"
            logger.exception(message)
            return format_response(status_code=504, message=message, error=timeout_err)
        except requests.exceptions.RequestException as req_err:
            message = f"Request Error when GET to /gateway/assigned-patient/{gateway_mac}: {req_err}"
            logger.exception(message)
            return format_response(status_code=400, message=message, error=req_err)
        except boto3.exceptions.botocore.exceptions.ClientError as client_err:
            message = f"Client Error when saving into DynamoDB: {client_err}"
            logger.exception(message)
            return format_response(status_code=400, message=message, error=client_err)
        except Exception as err:
            message = f"Unexpected Error Occurred: {err}"
            logger.exception(message)
            return format_response(status_code=500, message=message, error=err)

    logger.info("Success")
    return format_response(
        status_code=200, message="Success", error=None, timestamp=last_connection_time
    )


def update_application_last_connection(
    bearer_token, patient_id, last_connection_time, fw_version
):
    logger.info(
        "update_application_last_connection params  bearer_token: %s, patient_id: %s, last_connection_time: %s, fw_version: %s",
        bearer_token,
        patient_id,
        last_connection_time,
        fw_version,
    )
    post_headers = {
        "Content-Type": "application/json",
        "Authorization": bearer_token,
    }

    post_body = json.dumps(
        {
            "patientId": patient_id,
            "lastConnectionTime": last_connection_time,
            "fwVersion": fw_version,
        }
    )
    post_url = f"https://{os.environ.get('HOST_NAME')}/api/gateway/app-mode/last-connection-time"
    response = requests.post(url=post_url, headers=post_headers, data=post_body)
    # response.raise_for_status()  # Raise an exception for HTTP errors (4xx and 5xx status codes)
    logger.info("update_application_last_connection response: %s", response.json())
    return response.json()


def get_patient_id_from_mac_id(gateway_mac):
    logger.info("get_patient_id_from_mac_id params  gateway_mac: %s", gateway_mac)
    get_url = f"https://{os.environ.get('HOST_NAME')}:443/api/gateway/assigned-patient/{gateway_mac}"
    secret_arn = os.environ.get("AUTH_TOKEN_SECRET_ARN")
    secret_value = get_secret_value(secret_arn)

    # Ensure the secret_value is a dictionary and contains 'AUTH_TOKEN'
    if isinstance(secret_value, dict) and "AUTH_TOKEN" in secret_value:
        auth_token = secret_value["AUTH_TOKEN"]
    else:
        raise ValueError("AUTH_TOKEN not found in the secret value.")

    get_headers = {
        "Content-Type": "application/json",
        "auth-token": auth_token,
    }
    response = requests.get(url=get_url, headers=get_headers)
    # response.raise_for_status()  # Raise an exception for HTTP errors (4xx and 5xx status codes)
    logger.info("get_patient_id_from_mac_id response: %s", response.json())
    return response.json()


def store_gateway_ping(gateway_mac, ping_timestamp, source, user_id):
    logger.info(
        "store_gateway_ping params  gateway_mac: %s, ping_timestamp: %s, source: %s, user_id: %s",
        gateway_mac,
        ping_timestamp,
        source,
        user_id,
    )
    ddb = boto3.resource("dynamodb")
    table = ddb.Table(os.environ.get("TABLE_NAME"))

    if user_id is None:
        response = table.put_item(
            Item={
                "gateway_mac": gateway_mac,
                "ping_timestamp": ping_timestamp,
                "source": source,
            }
        )
    else:
        response = table.put_item(
            Item={
                "gateway_mac": gateway_mac,
                "ping_timestamp": ping_timestamp,
                "source": source,
                "userId": user_id,
            }
        )
    logger.info("store_gateway_ping response: %s", response)

    """ Cache table Update"""
    key_data_sync = "dateTimeGatewaySent"
    update_datetime = ping_timestamp.split('.')[0]
    cache_table_update(str(user_id), update_datetime, key_data_sync)

    return response


def format_response(status_code, message, error=None, timestamp=None):
    body = {
        "message": message,
    }

    if timestamp is not None:
        body["timestamp"] = timestamp

    if error is not None:
        body["errors"] = str(error)
    return {"statusCode": status_code, "headers": common_header, "body": json.dumps(body)}
