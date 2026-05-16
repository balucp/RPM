import json
import boto3
import pytz
import math
import numpy as np
from boto3.dynamodb.conditions import Key, Attr
import requests
import datetime as dt
from datetime import timedelta
from urllib.parse import urljoin
import os
import logging

import lib_common as common
import lib_settings as settings
from lib_update_compliance import cache_table_update
from lib_common import insert_to_process_cache, get_patient_timezone

import warnings
warnings.filterwarnings("ignore")

""" Logging """
logger = logging.getLogger()
# # logger.setLevel(logging.INFO)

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


def update_sensor_last_connect(sensorID, host, request_id=None):
    """update sensor last connection time with App backend"""
    backend_url = urljoin(host, settings.UI_URL_REST_API_updateSensorLastConnectionTime)
    last_connection_time = dt.datetime.now().strftime("%Y-%m-%dT%H:%M:%S.000Z")
    payload = {"macId": sensorID, "lastConnectionTime": last_connection_time}
    logging.info(
        {
            "request_id": request_id,
            "message": "update sensor last connection time in the App server",
            "payload": payload,
            "level": "info",
        }
    )
    auth_key = settings.UI_REST_API_HEADER
    res = requests.post(backend_url, data=payload, headers=auth_key).json()
    return res


@common.check_valid_referer
def lambda_handler(event, context):

    request_id = context.aws_request_id  # lambda request id

    logging.info(
        {
            "request_id": request_id,
            "message": "log input",
            "event": event,
            "level": "info",
        }
    )

    bucket_name = settings.bucket_name
    dbPrimaryKey = settings.db_primary_key
    dbSortKey = settings.db_sort_key
    prefix = settings.s3_prefix

    # # Depreciated, use this if mapping templates is used in the API gateway
    # event_input = event['body-json']
    # Use the following if API gateway is set to 'Use Lambda Proxy integration'
    # event_input = json.loads(event['body'])

    try:
        if "body-json" in event:
            event_input = event["body-json"]
        elif "body" in event:
            event_input = json.loads(event["body"])

    except Exception as e:
        logging.error(
            {
                "request_id": request_id,
                "message": f"there is no 'body-json' or 'body' in the event input. Assign event_input = event. Error: {e}",
                "level": "error",
            }
        )

    """ get compulsory info """
    userID = event_input["userID"].replace("_", "-")
    dashboardMode = event_input["sensorMode"].upper()
    packetNumber = str(event_input["packetNumber"])
    totalPacket = event_input["totalPacket"]
    dataInput = event_input["data"]

    # if dataInput is empty, exit the loop
    if len(dataInput) == 0:
        response = {
            "statusCode": 200,
            "message": "variable data is empty"
            }

        logging.info(
            {
                "request_id": request_id,
                "message": "variable data is empty",
                "level": "info",
            }
        )

        return {"statusCode": 200, "headers": common_header, "body": json.dumps(response)}

    # save data with UTC time
    dateTime, dateTimeStr = common.convert_str_to_datetime(event_input["datetime"])

    serverDateTime = dt.datetime.now().replace(
        microsecond=0
    )  # .strftime("%Y-%m-%d %H:%M:%S")

    # TODO check if this is needed
    if (
        serverDateTime - dateTime
    ).total_seconds() > 60 * 60 * 24 * 30 * 12:  # more than one year
        dateTime = serverDateTime
        dateTimeStr = dateTime.strftime("%Y-%m-%d %H:%M:%S")

        logging.info(
            {
                "request_id": request_id,
                "message": f"use server time as dateTime ({dateTime})",
                "level": "info",
            }
        )

    splitDatetime = dateTimeStr.split(" ")
    date = splitDatetime[0]
    time = splitDatetime[1].replace(":", "-")

    """ extarct other variable from the payload """
    try:
        sensorID = event_input["sensorID"]
        # res = update_sensor_last_connect(sensorID, settings.UI_URL_REST_API_BASE)
        res = update_sensor_last_connect(
            sensorID, settings.UI_URL_REST_API_BASE, request_id
        )
    except:
        sensorID = "None"

    try:
        battery = event_input["battery"]
    except:
        battery = "None"

    try:
        dataColName = event_input["dataColName"]
    except:
        dataColName = "None"

    try:
        recordCollectedBySensor = event_input["recordCollectedBySensor"]
    except:
        recordCollectedBySensor = "None"

    try:
        recordReceivedByGateway = event_input["recordReceivedByGateway"]
    except:
        recordReceivedByGateway = "None"

    try:
        hardwareMode = event_input["mode"].lower()
        hardwareMode = hardwareMode.replace(" ", "-")
    except:
        if dashboardMode == "RR":
            hardwareMode = "respiratory-rate"
        elif dashboardMode == "HR":
            hardwareMode = "pulse-oximetry"
        logging.info(
            {
                "request_id": request_id,
                "message": f"Parameters 'mode' is missing, {hardwareMode} is assigned",
                "level": "info",
            }
        )

    """ dashboardMode == 'GEN' """
    if dashboardMode == "GEN":
        isGenModeFromDashboard = "true"

        if hardwareMode == "respiratory-rate":
            dashboardMode = "RR"
        elif hardwareMode == "pulse-oximetry":
            dashboardMode = "HR"
    else:
        isGenModeFromDashboard = "false"

    """ file name and path """
    filename = userID + "_" + dashboardMode + "_" + date + "_" + time + ".txt"
    filepath = os.path.join(prefix, userID, filename)  # prefix+'/'+userID+'/'+filename

    """ extract data to array """
    try:
        if dataColName == "{datetime|sensor1|sensor2}":  # gateway fw 2.0.8
            dataFormat = "2"
        elif dataColName == "{DDDDDDDDRRRSSSXXXYYYZZZTTTM}":  # gateway fw 2.0.10
            dataFormat = "3"
        elif dataColName == "{DDDDDDDDRRRRSSSSXXXYYYZZZTTTM}":  # gateway fw 2.0.13a
            dataFormat = "4"
        elif (
            dataColName == "{ADDDDDDDDRRRRSSSSXXXYYYZZZTTTMBB,RRRRSSSSXXXYYYZZZ}"
        ):  # gateway fw 2.0.14
            dataFormat = "5"
        else:
            dataFormat = "1"
    except Exception as e:
        logging.error(
            {
                "request_id": request_id,
                "message": f"Fail to extract data column format. Error exception message is {e}",
                "level": "error",
            }
        )

    num_record_error = 0
    data = []
    for i in range(0, len(dataInput)):

        try:

            if dataFormat == "1":
                data = np.append(data, dataInput[i]).reshape(-1, len(dataInput[i]))

            elif dataFormat == "2":

                temp_dataInput = dataInput[i].split("|")

                # temp_epoch_time = temp_dataInput[0]
                temp_epoch_time = int(
                    temp_dataInput[0], 16
                )  # dt.datetime.fromtimestamp(int(temp_dataInput[0], 16)).strftime('%Y-%m-%d %H:%M:%S')
                temp_s1 = int(temp_dataInput[1], 16)
                temp_s2 = int(temp_dataInput[2], 16)

                temp_data = np.array([temp_epoch_time, temp_s1, temp_s2])
                data = np.append(data, temp_data).reshape(-1, len(temp_data))

            elif dataFormat == "3":
                temp_dataInput = dataInput[i]  # .split('|')

                # temp_epoch_time = temp_dataInput[0]
                temp_epoch_time = int(
                    temp_dataInput[0:8], 16
                )  # dt.datetime.fromtimestamp(int(temp_dataInput[0], 16)).strftime('%Y-%m-%d %H:%M:%S')
                temp_s1 = int(temp_dataInput[8:11], 16)
                temp_s2 = int(temp_dataInput[11:14], 16)
                temp_accl_x = int(temp_dataInput[14:17], 16)
                temp_accl_y = int(temp_dataInput[17:20], 16)
                temp_accl_z = int(temp_dataInput[20:23], 16)
                temp_temperature = int(temp_dataInput[23:26], 16)
                temp_mode = int(temp_dataInput[26], 16)

                temp_motion = np.sqrt(
                    np.square(temp_accl_x)
                    + np.square(temp_accl_y)
                    + np.square(temp_accl_z)
                )

                # temp_data = np.array([temp_epoch_time, temp_s1, temp_s2])

                # temp_data = np.array([temp_epoch_time, temp_s1, temp_s2, temp_accl_x, temp_accl_y, temp_accl_z, temp_temperature, temp_mode])

                if hardwareMode == "respiratory-rate":
                    temp_data = np.array(
                        [
                            temp_epoch_time,
                            temp_s1,
                            temp_motion,
                            temp_accl_x,
                            temp_accl_y,
                            temp_accl_z,
                            temp_temperature,
                            temp_mode,
                        ]
                    )
                elif hardwareMode == "pulse-oximetry":
                    temp_data = np.array(
                        [
                            temp_epoch_time,
                            temp_s1,
                            temp_s2,
                            temp_accl_x,
                            temp_accl_y,
                            temp_accl_z,
                            temp_temperature,
                            temp_mode,
                        ]
                    )

                data = np.append(data, temp_data).reshape(-1, len(temp_data))

            elif dataFormat == "4":  # {DDDDDDDDRRRRSSSSXXXYYYZZZTTTM}
                temp_dataInput = dataInput[i]

                temp_epoch_time = int(temp_dataInput[0:8], 16)
                temp_s1 = int(temp_dataInput[8:12], 16)
                temp_s2 = int(temp_dataInput[12:16], 16)
                temp_accl_x = int(temp_dataInput[16:19], 16)
                temp_accl_y = int(temp_dataInput[19:22], 16)
                temp_accl_z = int(temp_dataInput[22:25], 16)
                temp_temperature = int(temp_dataInput[25:28], 16)
                temp_mode = int(temp_dataInput[28], 16)

                temp_motion = np.sqrt(
                    np.square(temp_accl_x)
                    + np.square(temp_accl_y)
                    + np.square(temp_accl_z)
                )

                if hardwareMode == "respiratory-rate":
                    temp_data = np.array(
                        [
                            temp_epoch_time,
                            temp_s1,
                            temp_motion,
                            temp_accl_x,
                            temp_accl_y,
                            temp_accl_z,
                            temp_temperature,
                            temp_mode,
                        ]
                    )
                elif hardwareMode == "pulse-oximetry":
                    temp_data = np.array(
                        [
                            temp_epoch_time,
                            temp_s1,
                            temp_s2,
                            temp_accl_x,
                            temp_accl_y,
                            temp_accl_z,
                            temp_temperature,
                            temp_mode,
                        ]
                    )

                data = np.append(data, temp_data).reshape(-1, len(temp_data))

            # ADDDDDDDDRRRRSSSSXXXYYYZZZTTTMBB # will this be the first one all the time
            # RRRRSSSSXXXYYYZZZ

            # ADDDDDDDDRRRRSSSSXXXYYYZZZTTTMBB
            elif (
                dataFormat == "5"
            ):  # {ADDDDDDDDRRRRSSSSXXXYYYZZZTTTMBB,RRRRSSSSXXXYYYZZZ}
                # temp_dataInput = dataInput[i]
                temp_dataInput = str(dataInput[i])

                if len(temp_dataInput) == 32:
                    temp_epoch_time = int(temp_dataInput[1:9], 16)
                    temp_s1 = int(temp_dataInput[9:13], 16)
                    temp_s2 = int(temp_dataInput[13:17], 16)
                    temp_accl_x = int(temp_dataInput[17:20], 16)
                    temp_accl_y = int(temp_dataInput[20:23], 16)
                    temp_accl_z = int(temp_dataInput[23:26], 16)
                    temp_temperature = int(temp_dataInput[26:29], 16)
                    temp_mode = int(temp_dataInput[29], 16)
                    temp_battery = int(temp_dataInput[30:32], 16)
                elif len(temp_dataInput) == 17:
                    temp_s1 = int(temp_dataInput[0:4], 16)
                    temp_s2 = int(temp_dataInput[4:8], 16)
                    temp_accl_x = int(temp_dataInput[8:11], 16)
                    temp_accl_y = int(temp_dataInput[11:14], 16)
                    temp_accl_z = int(temp_dataInput[14:17], 16)

                temp_motion = np.sqrt(
                    np.square(temp_accl_x)
                    + np.square(temp_accl_y)
                    + np.square(temp_accl_z)
                )

                if hardwareMode == "respiratory-rate":
                    temp_data = np.array(
                        [
                            temp_epoch_time,
                            temp_s1,
                            temp_motion,
                            temp_accl_x,
                            temp_accl_y,
                            temp_accl_z,
                            temp_temperature,
                            temp_mode,
                            temp_battery,
                        ]
                    )
                elif hardwareMode == "pulse-oximetry":
                    temp_data = np.array(
                        [
                            temp_epoch_time,
                            temp_s1,
                            temp_s2,
                            temp_accl_x,
                            temp_accl_y,
                            temp_accl_z,
                            temp_temperature,
                            temp_mode,
                            temp_battery,
                        ]
                    )

                data = np.append(data, temp_data).reshape(-1, len(temp_data))

        except Exception as e:
            # TODO have test case to test this log
            logging.error(
                {
                    "request_id": request_id,
                    "message": f"Fail to detect data format for user {userID}, dateTime {dateTimeStr}",
                    "level": "error",
                    "data": {
                        "userId": userID,
                        "dateTime": dateTimeStr,
                    },
                }
            )
            num_record_error += 1

    ## error handling
    ## if only 0 is sent
    if len(data) == 0:
        data = np.array([[0, 0, 0]])

    ## error handling
    ## when no data in flash memory and sensor connected to charing cable
    ## gateway send a single record of 0,0,0
    ## reject this
    if len(data) == 1:
        if data[0, 0] == 0:  # default timestamp
            response = "no data in flash memory"
            return {"statusCode": 200, "headers": common_header, "body": json.dumps(response)}

    # remove [0,0,0] at the end
    if sum(data[-1]) == 0:
        data = data[0:-1, :]

    # if dataFormat in ['2', '3']:
    if dataFormat not in ["1"]:
        dateTimeGatewaySent = dateTimeStr

        if len(data) == 1:
            recordTimestamp = data[0, 0]

        else:
            for j in range(len(data) - 1, -1, -1):
                recordTimestamp = data[j, 0]  # .0
                # print(recordTimestamp)
                if recordTimestamp != 4294967295:
                    break

        dateTimeSensor = dt.datetime.fromtimestamp(recordTimestamp).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        # dateTimeSensor = dt.datetime.fromtimestamp(data[-1,0]).strftime('%Y-%m-%d %H:%M:%S') #dt.datetime.fromtimestamp(int(data[-1,0])).strftime('%Y-%m-%d %H:%M:%S')
        dateTimeSensor = str(dateTimeSensor)

        splitDatetime = dateTimeSensor.split(" ")
        date = splitDatetime[0]
        time = splitDatetime[1].replace(":", "-")

    elif dataFormat in ["1"]:
        dateTimeGatewaySent = dateTimeStr
        dateTimeSensor = dateTimeStr

    """
    if data available in S3
    """
    table = boto3.resource("dynamodb").Table(settings.table_data)
    queryResponse = table.query(
        KeyConditionExpression=Key(dbPrimaryKey).eq(userID)
        & Key(dbSortKey).eq(dateTimeStr)
    )

    if queryResponse["Count"] > 0:

        logging.info(
            {
                "request_id": request_id,
                "message": f"Length Item in DB: {len(queryResponse['Items'])}",
                "level": "info",
            }
        )

        item = queryResponse["Items"][0]

        previousPacketNumber = item["packetNumber"]

        packetNumber = previousPacketNumber + "," + packetNumber
        item["packetNumber"] = packetNumber

        item["dateTimeSensor"] = dateTimeSensor
        item["dateTimeServerReceived"] = str(serverDateTime)

        previous_num_record_error = item["num_record_error"]
        item["num_record_error"] = str(
            num_record_error + int(previous_num_record_error)
        )

        """ concat new data to previous data """
        previousData = common.download_data_from_bucket(bucket_name, filepath)
        data = np.vstack([previousData, data])

    else:
        item = {
            "userId": userID,
            "dateTime": dateTimeStr,
            "hardwareMode": hardwareMode,
            "dashboardMode": dashboardMode,
            "isGenModeFromDashboard": isGenModeFromDashboard,
            "dataColName": dataColName,
            "filename": filename,
            "sensorID": sensorID,
            "filepath": filepath,
            "bucket": bucket_name,
            "battery": battery,
            "packetNumber": packetNumber,
            "totalPacket": totalPacket,
            "recordCollectedBySensor": recordCollectedBySensor,
            "recordReceivedByGateway": recordReceivedByGateway,
            "dateTimeGatewaySent": dateTimeGatewaySent,
            "dateTimeSensor": dateTimeSensor,
            "dateTimeServerReceived": str(serverDateTime),
            "num_record_error": str(num_record_error),
        }
    
    # get sensor version
    try:
        import requests
        from urllib.parse import urljoin

        url_sensor = urljoin(
            settings.UI_URL_REST_API_BASE, f"{settings.UI_URL_REST_API_SENSOR}/{sensorID}"
        )
        HEADERS = {
            "accept": "*/*",
            "server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"],
            "Content-Type": "application/json",
        }

        response_sensor = (requests.get(url_sensor, headers=HEADERS)).json()
        sensor_version = response_sensor.get("fwVersion", None)

    except Exception as e:
        logging.error(f"error when getting sensor details. error message is {e}")
        sensor_version = None
    
    # store sensor version in the item
    item['sensor_version'] = sensor_version


    """ store lastest aws request_id """
    item["aws_request_id_upload"] = request_id

    """ save to s3 """
    common.writeToS3(data, bucket_name, filepath, filename)

    """ dynamodb """
    try:
        org_timezone = get_patient_timezone(str(userID))
        org_tz = pytz.timezone(org_timezone)
        org_time = dt.datetime.now(org_tz)
        offset_str = f'{org_time.strftime("%z")[0:3]}:{org_time.strftime("%z")[3:]}'
        item['utc_offset'] = offset_str
    except Exception as e:
        logging.error(f"Fail to get patient timezone. error message is {e}.")
        item['utc_offset'] = "+00:00"
    table.put_item(Item=item)

    """ Cache table Update"""
    key_data_sync = "dateTimeSensor"
    update_datetime = item['dateTimeSensor']
    cache_table_update(str(userID), update_datetime, key_data_sync)

    """create entry in process-in-progress table"""
    insert_to_process_cache(item,'sensor',request_id)


    response = {
        "userID": userID,
        "statusCode": 200,
        "dateTimeGatewaySent": item["dateTimeGatewaySent"],
        "dateTimeServerReceived": item["dateTimeServerReceived"],
    }

    return {"statusCode": 200, "headers": common_header, "body": json.dumps(response)}
