# NOTE this script is for POC of the system intrgration
# TODO:Than. Consider separate this function to differetn backend service
import sys
import traceback
import json
import numpy as np
import boto3
import math
import requests
import logging
import datetime
import time
from urllib.parse import urljoin
from decimal import Decimal

import lib_settings as settings
from config_integration import integration_organization_config_dict
from boto3.dynamodb.conditions import Key


if len(logging.getLogger().handlers) > 0:
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)

staging_table = boto3.resource("dynamodb").Table(settings.table_metric_hourly_cache_staging)


def reset_dict_values(d):
    for key in d:
        if isinstance(d[key], dict):
            reset_dict_values(d[key])  # Recursively reset nested dictionaries
        else:
            d[key] = None


def generate_timenow():
    timenow = str(datetime.datetime.utcnow())
    timenow = timenow.split(".")[0]
    return timenow


def send_data(url, headers, payload, request_id):
    # logging.info(f"payload: {payload}")
    res = requests.post(url, json=payload, headers=headers)

    logging.info(
        {
            "message": f"Send data to the client endpoint. Response: {res}",
            "level": "info",
            "payload": payload,
            "url": url,
            "headers": headers,
            "status_code": res.status_code,
            "request_id": request_id,
        }
    )
    return res


def download_and_save_from_s3(bucket, key, local_path):
    """Download a file from S3 and save it locally."""
    # Initialize S3 client
    s3 = boto3.client("s3")
    obj = s3.get_object(Bucket=bucket, Key=key)
    with open(local_path, "w") as file:
        file.write(obj["Body"].read().decode("utf-8"))


def get_patient_info(user_id, dashboard_mode):
    url_get_devices = urljoin(
        settings.UI_URL_REST_API_BASE,
        settings.UI_URL_REST_API_getMultiplePatientDevicesInfo,
    )

    res = requests.get(
        url_get_devices,
        headers=settings.UI_REST_API_HEADER,
        params={"patientIdArray": [user_id]},
    )
    res = res.json()

    res_sensors = res[user_id][0]["sensors"]

    if dashboard_mode == res_sensors[0]["sensorType"]:
        res_sensor = res_sensors[0]
    elif dashboard_mode == res_sensors[1]["sensorType"]:
        res_sensor = res_sensors[1]

    sensor_name = res_sensor["name"]
    gateway_name = res[user_id][0]["gateways"][0]["name"]
    patient_id = res[user_id][0]["userId"]

    return sensor_name, gateway_name, patient_id


def send_data_with_certs(url, headers, payload, config_cert):
    # AWS S3 Bucket and File Names
    BUCKET_NAME = config_cert["BUCKET_NAME"]
    CERT_KEY = config_cert["CERT_KEY"]
    PRIVATE_KEY = config_cert["PRIVATE_KEY"]
    CA_KEY = config_cert["CA_KEY"]

    # Temporary file paths in AWS Lambda
    CERT_PATH = config_cert["CERT_PATH"]
    KEY_PATH = config_cert["KEY_PATH"]
    CA_PATH = config_cert["CA_PATH"]

    # def lambda_handler(event, context):
    # Download cert & key from S3 and save to /tmp
    download_and_save_from_s3(BUCKET_NAME, CERT_KEY, CERT_PATH)
    download_and_save_from_s3(BUCKET_NAME, PRIVATE_KEY, KEY_PATH)
    download_and_save_from_s3(BUCKET_NAME, CA_KEY, CA_PATH)

    # # Send request with dynamically loaded cert and key
    response = requests.post(
        url, headers=headers, data=payload, cert=(CERT_PATH, KEY_PATH), verify=CA_PATH
    )

    return response


def convert_datetime_format(timesatmp):
    # convert to 'yyyy-mm-ddThh:mm:ss+0000'
    output = timesatmp.replace(" ", "T")
    output = f"{output}+0000"
    return output

def save_to_staging(item, payload, method):

    if method == 1:
        staging_record = {
        "dateTimeUpdated": item["dateTime"],
        "patient_id": item["patient_id"],
        "rr": payload["RR"],
        "hr": payload["HR"],
        "spo2": payload["SpO2"],
        "rr_td": payload["TD"],
        "rr_dc": payload["DC"],
        "skin_temperature": payload["skin_temperature"],
        "activity": payload["activity"],
        "sensor_battery": payload["battery"],
        }
        if 'signal_quality_status'in payload:
            staging_record['chest_signal_quality'] = payload["signal_quality_status"]

    if method == 2:
        staging_record = {
        "dateTimeUpdated": item["dateTime"],
        "patient_id": item["patient_id"],
        "rr": payload["RR"],
        "skin_temperature": payload["skin_temperature"],
        "activity": payload["activity"],
        "sensor_battery": payload["battery"],
        }

    if method == 3:
        staging_record = {
        "dateTimeUpdated": payload["timestamp"],
        "patient_id": payload["patient_id"],
        "rr": payload["data"]["rr"],
        "hr": payload["data"]["hr"],
        "spo2": payload["data"]["spo2"],
        "rr_td": payload["data"]["rr_td"],
        "rr_dc": payload["data"]["rr_dc"],
        "skin_temperature": payload["data"]["skin_temperature"],
        "activity": payload["data"]["activity"],
        "chest_signal_quality": payload["data"]["chest_signal_quality"],
        "finger_signal_quality": payload["data"]["finger_signal_quality"],
        "finger_skin_contact": payload["data"]["finger_skin_contact"],
        "chest_skin_contact": payload["data"]["chest_skin_contact"],
        "sensor_name": payload["device"]["sensor_name"],
        "gateway_name": payload["device"]["gateway_name"],
        "sensor_battery": payload["device"]["sensor_battery"],
        }

    staging_record = {k: v for k, v in staging_record.items() if v not in (None, -1)}
    staging_record['userId'] = f'{item["userId"]}#sensor#minutes'
    staging_record["ttl"] = int(time.time()) + 86400  
    staging_record = convert_floats_to_decimals(staging_record)
    staging_table.put_item(Item = staging_record)

    logging.info(
        {
            "message": f"record added to staging",
            "level": "info",
            "data": staging_record,
        }
    )

def execute(item, request_id, config):

    ## init config for the test env client
    URL = config["URL"]
    HEADERS = config["HEADERS"]
    VALID_MODE = config["VALID_MODE"]
    payload = config["PAYLOAD_TEMPLATE"].copy()
    VAL_NAN = config["VAL_NAN"]
    METHOD = config["METHOD"]
    CERTIFICATE = config.get("CERTIFICATE")
    JSON_DUMPS_PAYLOAD = config.get("JSON_DUMPS_PAYLOAD")

    dashboard_mode = item["dashboardMode"]

    ## check if mode is valid
    if dashboard_mode in VALID_MODE:

        if METHOD == 1:  # default

            ## update payload
            payload["sensor_id"] = item["sensorID"]
            payload["battery"] = int(item["battery"])
            payload["flag"] = 0

            if dashboard_mode == "RR":
                payload["activity"] = item["activity"]
                payload["skin_temperature"] = float(item["skin_temperature"])
                payload["signal_quality"] = item["signal_quality_status"]
                payload["datetime_chest"] = convert_datetime_format(item["dateTime"])

                if item["RR"] not in ["nan"]:
                    payload["RR"] = int(item["RR"])
                    payload["TD"] = item["RR_TD"]
                    payload["DC"] = item["RR_DC"]

                ## if off skin, set flag and mask RR
                if item["sensor_onskin_status"] == 0:
                    payload["flag"] = 1
                    payload["RR"] = VAL_NAN
                    payload["TD"] = VAL_NAN
                    payload["DC"] = VAL_NAN

            if dashboard_mode == "HR":

                payload["datetime_finger"] = convert_datetime_format(item["dateTime"])

                if item["HR"] not in ["nan"]:
                    payload["HR"] = int(item["HR"])

                if item["SpO2"] not in ["nan"]:
                    payload["SpO2"] = int(item["SpO2"])

                ## if off skin, set flag and mask RR
                if item["sensor_onskin_status"] == 0:
                    payload["flag"] = 1
                    payload["HR"] = VAL_NAN
                    payload["SpO2"] = VAL_NAN

        elif METHOD == 2:  # customized
            ## update payload
            payload["datetime"] = convert_datetime_format(item["dateTime"])
            payload["activity"] = item["activity"]
            payload["skin_temperature"] = float(item["skin_temperature"])
            payload["sensor_id"] = item["sensorID"]
            payload["battery"] = int(item["battery"])
            payload["flag"] = 0

            if item["RR"] not in ["nan"]:
                payload["RR"] = int(item["RR"])

            ## if off skin, set flag and mask RR
            if item["sensor_onskin_status"] == 0:
                payload["flag"] = 1
                payload["RR"] = VAL_NAN

        elif METHOD == 3:  # customized

            reset_dict_values(payload)

            payload["timestamp"] = item["dateTime"]
            payload["patient_id"] = item["patient_id"]
            payload["device"]["sensor_name"] = item["sensor_name"]
            payload["device"]["gateway_name"] = item["gateway_name"]
            payload["device"]["sensor_battery"] = int(item["battery"])
            payload["data"]["risk_probability"] = None

            if dashboard_mode == "RR":

                payload["data"]["skin_temperature"] = item["skin_temperature"]
                payload["data"]["activity"] = item["activity"]
                payload["data"]["chest_signal_quality"] = item["signal_quality_status"]
                payload["data"]["chest_skin_contact"] = item["sensor_onskin_status"]

                if (item["RR"] not in [None, "nan"]) and (
                    item["sensor_onskin_status"] == 1
                ):
                    payload["data"]["rr"] = item["RR"]
                    payload["data"]["rr_td"] = item["RR_TD"]
                    payload["data"]["rr_dc"] = item["RR_DC"]

            elif dashboard_mode == "HR":

                payload["data"]["finger_skin_contact"] = item["sensor_onskin_status"]

                if item["display_label"] == 1:  # indicate that finger data is good
                    payload["data"]["hr"] = item["HR"]
                    payload["data"]["spo2"] = item["SpO2"]
                    payload["data"]["finger_signal_quality"] = "Good"
                else:
                    payload["data"]["finger_signal_quality"] = "Bad"

        save_to_staging(item, payload, METHOD)
        
        if JSON_DUMPS_PAYLOAD:
            payload = json.dumps(payload)

        ## send to client
        if CERTIFICATE is None:
            res = send_data(URL, HEADERS, payload, request_id)
        else:
            res = send_data_with_certs(URL, HEADERS, payload, CERTIFICATE)

        res_status_code = res.status_code

        logging.info(
            {
                "message": f"attemp to send data to the defined endpoint",
                "level": "info",
                "payload": payload,
                "config": config,
                "request_id": request_id,
            }
        )

    else:
        res_status_code = VAL_NAN
        logging.info(
            {
                "message": f"data is not forwarded to any endpoint. invalid sensor mode",
                "level": "info",
                "request_id": request_id,
            }
        )

    return payload, res_status_code


def convert_floats_to_decimals(obj):
    if isinstance(obj, float):
        return Decimal(str(obj))
    elif isinstance(obj, dict):
        return {k: convert_floats_to_decimals(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [convert_floats_to_decimals(elem) for elem in obj]
    else:
        return obj


def get_patient_organization_detail(user_id, **api_config):

    url = f"{api_config['url_base']}{api_config['url_path']}"

    headers = {
        "accept": "*/*",
        "server-auth-key": api_config["headers"]["server-auth-key"],
        "Content-Type": "application/json",
    }

    url_resp = requests.get(url, params={"patientIds": user_id}, headers=headers)
    logging.info(
        {
            "message": f"query patient detail",
            "level": "info",
            "url": url,
            "status_code": url_resp.status_code,
            "request_id": request_id,
        }
    )

    url_resp = url_resp.json()[0]

    output = {}

    try:
        output["organization_name"] = url_resp["patient"]["organization"]["name"]
        output["organization_api_enabled"] = url_resp["patient"]["organization"][
            "organizationSettings"
        ]["enableClientApi"]
        output["data_push_url"] = url_resp["patient"]["organization"][
            "organizationSettings"
        ]["clientApiPostRegistrationDataPushUrl"]
        output["data_push_token"] = url_resp["patient"]["organization"][
            "organizationSettings"
        ]["clientApiAuthToken"]
    except Exception as e:
        output["organization_name"] = ""
        output["organization_api_enabled"] = None
        output["data_push_url"] = None
        output["data_push_token"] = None

        logging.error(
            {
                "message": f"Fail to extract organization settings from the API response. Exception error message is {e}",
                "level": "error",
                "request_id": request_id,
            }
        )
    return output


def handle_send_data_to_client(item, request_id):

    bool_data_is_sent = False
    bool_error = False

    """ check config of the user's organization """
    response_org = get_patient_organization_detail(
        item["userId"],
        url_base=settings.UI_URL_REST_API_BASE,
        url_path=settings.UI_URL_REST_API_getPatientDetails,
        headers=settings.UI_REST_API_HEADER,
    )

    ## handle error
    try:
        """check if API is enabled"""
        if response_org["organization_api_enabled"]:

            try:
                # use customized config for the organization
                config = integration_organization_config_dict[
                    response_org["organization_name"]
                ].copy()
            except:
                config = integration_organization_config_dict["default"].copy()

            config["URL"] = response_org["data_push_url"]
            config["HEADERS"]["Authorization"] = response_org["data_push_token"]

            logging.info(
                {
                    "message": f"organization_api_enabled is True. start processing the payload",
                    "level": "info",
                    "load_config": config,
                    "request_id": request_id,
                }
            )

            try:
                sensor_name, gateway_name, patient_id = get_patient_info(
                    item["userId"], item["dashboardMode"]
                )
            except Exception as e:
                sensor_name, gateway_name, patient_id = None, None, None

            item["sensor_name"] = sensor_name
            item["gateway_name"] = gateway_name
            item["patient_id"] = patient_id

            payload, res_status_code = execute(item, request_id, config.copy())

            if res_status_code in [200, 204]:
                bool_data_is_sent = True

                ## if response is success, save payload in new DB
                table = boto3.resource("dynamodb").Table(settings.table_data_sent_out)

                # store payload
                record = {
                    "userId": item["userId"],
                    "dateTimeServerReceived": item["dateTimeServerReceived"],
                    "dateTimeDataSent": generate_timenow(),
                    "payload": convert_floats_to_decimals(payload),
                    "dateTime": item["dateTime"],
                    "lambda_request_id": request_id,
                    "response_status_code": res_status_code,
                    "config": convert_floats_to_decimals(config),
                    "organization_setting": response_org,
                }

                table.put_item(Item=record)

        else:
            logging.info(
                {
                    "message": f"API integration is not enabled for this user id.",
                    "level": "info",
                    "request_id": request_id,
                }
            )

    except Exception as e:
        exc_type, exc_value, exc_traceback = sys.exc_info()
        err = "\n".join(traceback.format_exception(*sys.exc_info()))
        logging.error(
            {
                "message": f"Fail to process in data integration process. Exception error message is {err}",
                "level": "error",
                "request_id": request_id,
            }
        )
        bool_error = True
    return bool_data_is_sent, bool_error


def lambda_handler(event, context):

    global request_id

    request_id = context.aws_request_id  # lambda request id

    logging.info(
        {
            "message": f"invoke data integration lambda function",
            "level": "info",
            "event": event,
            "request_id": request_id,
        }
    )

    bool_data_is_sent, bool_error = handle_send_data_to_client(event, request_id)

    response = {
        "bool_data_is_sent": bool_data_is_sent,
        "bool_error": bool_error,
        "aws_request_id": request_id,
    }

    return response
