import json
import lib_settings as settings
import datetime
import lib_query_data_syncing as data_syncing
from boto3.dynamodb.conditions import Key, Attr
import requests
import lib_settings
import lib_common as common
import logging
import boto3
import pytz
import copy


from lib_query import (
    get_other_spot_data,
    get_devices_data,
    display_battery
)
from lib_settings import table_health_input_name

# @common.check_valid_bearer
val_replace_NaN = settings.val_replace_NaN
from urllib.parse import urljoin


if len(logging.getLogger().handlers) > 0:
    # The Lambda environment pre-configures a handler logging to stderr. If a handler is already configured,
    # `.basicConfig` does not execute. Thus we set the level directly.
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)


def convert_data(data, user_id):
    output_converted = {"patientIdInt": int(user_id), "data": {}}
    # Iterate over the keys in the original dictionary and add them to the simplified dictionary
    for key in data[user_id]:
        output_converted["data"][key] = data[user_id][key]

    return output_converted


def filter_old_entries(item, datetime_treshold):
    mapping = {
        "dateTime_latest_valid_chest": ["RR", "bodyTemp", "skinTemp"],
        "dateTime_latest_valid_finger": ["HR", "SpO2"],
        "datetime_manual_data_hr": ["manual_data_hr"],
        "datetime_manual_data_rr": ["manual_data_rr"],
        "datetime_manual_data_spo2": ["manual_data_spo2"],
        "datetime_manual_data_bp_sys": ["manual_data_bp_sys"],
        "datetime_manual_data_bp_dia": ["manual_data_bp_dia"],
        "datetime_manual_data_blood_sugar": ["manual_data_blood_sugar"],
        "datetime_manual_data_body_temp": ["manual_data_body_temp"],
        "datetime_manual_data_weight": ["manual_data_weight"],
        "datetime_external_data_bp_sys": ["external_bp_sys"],
        "datetime_external_data_bp_dia": ["external_bp_dia"],
    }

    filtered_item = copy.deepcopy(item)

    # if the value originates from earlier then the treshold time, set it to val_NAN
    for datetime_key, key_list in mapping.items():
        if (datetime_key in item) and (pytz.utc.localize(datetime.datetime.strptime(item[datetime_key], "%Y-%m-%d %H:%M:%S")) < datetime_treshold):
            for key in key_list:
                filtered_item[key] = val_replace_NaN

    return filtered_item

def get_latest_vitals(data: dict, latest_vital_mapping: dict, val_NaN=settings.val_replace_NaN):
    """
    Selects the most recent value for each vital based on mapped datetime fields.
    Adds `latest_<vital>` keys to the result; uses `val_NaN` if no valid data is found.
    """

    def parse_datetime_field(value):
        try:
            return datetime.datetime.strptime(value, "%Y-%m-%d %H:%M:%S") if isinstance(value, str) else None
        except Exception:
            return None

    result = dict(data)

    for vital, mapping in latest_vital_mapping.items():
        valid_times = []
        for src_field, dt_field in mapping.items():
            try:
                dt = parse_datetime_field(result.get(dt_field))
                reading = result.get(src_field)
                # print(f"src_field = {src_field}\t\tdt_field = {dt_field}\t\t dt = {dt} \t\t reading = {reading}")
                if dt and reading:
                    valid_times.append((dt, src_field))
            except Exception as e:
                logging.error(f"Error parsing datetime for field {dt_field}: {e}")
                continue
        latest = max(valid_times, key=lambda x: x[0], default=(None, None))
        result[f"latest_{vital}"] = result.get(latest[1], val_NaN) if latest[0] else val_NaN

    return result

def handle_list_trigger(data, user_id):
    dt_now_utc = datetime.datetime.now(pytz.utc)
    dt_treshold_utc = dt_now_utc - datetime.timedelta(minutes=lib_settings.list_timedelta["MINUTES"])

    data = filter_old_entries(data, dt_treshold_utc)
    logging.info(f"data after executing filter_old_entries {data}")

    # get sensor info
    sensor_data = {user_id: {}}
    get_devices_data(sensor_data, user_id)
    get_other_spot_data(sensor_data, user_id, "minutes", dt_now_utc)

    data.update(sensor_data[user_id])
    display_battery(data,'realtime-trigger',sensor_data[user_id])

    latest_vital_mapping = {
        "rr": {
            "RR": "dateTime_latest_valid_chest",
            "manual_data_rr": "datetime_manual_data_rr",
            "emr_rr": "datetime_emr_rr"
        },
        "hr": {
            "HR": "dateTime_latest_valid_finger",
            "manual_data_hr": "datetime_manual_data_hr",
            "emr_hr": "datetime_emr_hr"
        },
        "spo2": {
            "SpO2": "dateTime_latest_valid_finger",
            "manual_data_spo2": "datetime_manual_data_spo2",
            "emr_spo2": "datetime_emr_spo2"
        },
        "skinTemp": {
            "skinTemp": "dateTime_latest_valid_chest"
        },
        "bodyTemp": {
            "manual_data_body_temp": "datetime_manual_data_body_temp",
            "emr_body_temperature": "datetime_emr_body_temperature"
        },
        "activity": {
            "activity": "dateTime_latest_valid_chest"
        },
        "bpDia": {
            "manual_data_bp_dia": "datetime_manual_data_bp_dia",
            "emr_bp_dia": "datetime_emr_bp_dia",
            "other_bp_dia": "datetime_other_bp_dia"
        },
        "bpSys": {
            "manual_data_bp_sys": "datetime_manual_data_bp_sys",
            "emr_bp_sys": "datetime_emr_bp_sys",
            "other_bp_sys": "datetime_other_bp_sys"
        }
    }
    data = get_latest_vitals(data, latest_vital_mapping)

    url_POST_patient_update_trigger_list = urljoin(
        settings.UI_URL_REST_API_BASE, settings.UI_URL_REST_API_patientUpdateTriggerList
    )

    try:
        output_converted = json.dumps( {"patientIdInt": int(user_id), "data": data} )

        headers = {
            "accept": "*/*",
            "server-auth-key": lib_settings.UI_REST_API_HEADER["server-auth-key"],
            "Content-Type": "application/json",
        }
        url_resp = requests.post(
            url_POST_patient_update_trigger_list, headers=headers, data=output_converted
        )
        logging.info(f"url_resp {url_resp}")

        return output_converted

    except requests.exceptions.RequestException as e:
        logging.error("An error occurred:", e)

def handle_trend_trigger(output_response_trend, user_id, dateTime):
    # data upload does not require gateway ping so leave empty
    table_gatewayping = boto3.resource("dynamodb").Table(settings.table_gateway_ping)
    vitals_table = boto3.resource("dynamodb").Table(settings.table_data)
    resolution = "daily"
    key_data_sync = "dateTimeSensor"

    timezone = common.get_patient_timezone(user_id)
    timezone = pytz.timezone(timezone)

    # round off to end of day for the stoptime
    stop_datetime = dateTime
    stop_datetime = stop_datetime.astimezone(pytz.utc).replace(tzinfo=None)
    start_datetime = dateTime - datetime.timedelta(days=3)

    # Get the midnight time in the UTC timezone for the patient timezone
    dt_timezone = timezone.localize(start_datetime)
    midnight_timezone = datetime.time(hour=0, minute=0, second=0, microsecond=0)
    midnight_utc_timezone = timezone.localize(
        datetime.datetime.combine(dt_timezone.date(), midnight_timezone)
    ).astimezone(pytz.utc)

    # Replace the time in dt with midnight_utc_timezone's time
    start_datetime = start_datetime.replace(
        hour=midnight_utc_timezone.hour,
        minute=midnight_utc_timezone.minute,
        second=midnight_utc_timezone.second,
    )

    data_length = (stop_datetime - start_datetime).days + 1

    # Get the timezone offset as a timedelta object
    date_time_now = datetime.datetime.utcnow()
    offset = timezone.utcoffset(date_time_now)

    # Calculate the offset hours and minutes
    offset_hours = int(offset.total_seconds() / 3600)
    offset_minutes = int((offset.total_seconds() % 3600) / 60)

    # Format the output as a tuple [x, y]
    utc_offset = [offset_hours, offset_minutes]

    output_response_trend = data_syncing.get_data_syncing_trends(
        user_id,
        start_datetime,
        stop_datetime,
        resolution,
        utc_offset
    )

    url_POST_patient_update_trigger_trend = urljoin(
        settings.UI_URL_REST_API_BASE,
        settings.UI_URL_REST_API_patientUpdateTriggerTrend,
    )

    try:
        output_response_trend = {user_id: output_response_trend}
        output_converted = convert_data(output_response_trend, user_id)
        output_converted = json.dumps(output_converted)
        headers = {
            "accept": "*/*",
            "server-auth-key": lib_settings.UI_REST_API_HEADER["server-auth-key"],
            "Content-Type": "application/json",
        }
        url_resp = requests.post(
            url_POST_patient_update_trigger_trend,
            headers=headers,
            data=output_converted,
        )

        return output_converted

    except requests.exceptions.RequestException as e:
        logging.error("An error occurred:", e)


def lambda_handler(event, context):

    logging.info(
        {
            "request_id": context.aws_request_id,
            "message": "received input",
            "event": event,
            "level": "info",
        }
    )

    response_body = []
    for i in range(len(event["Records"])):
        output_response_list = {}
        output_response_trend = {}
        action = event["Records"][i]["eventName"]
        if action != "REMOVE":
            new_image = event["Records"][i]["dynamodb"]["NewImage"]
            input = {}
            for key, value in new_image.items():
                if "N" in value:
                    input[key] = float(value["N"])
                elif "S" in value:
                    input[key] = value["S"]

            user_id = input["userId"]
            output_response_list[user_id] = input

            date_now = datetime.datetime.now()
            date_str = date_now.strftime("%Y-%m-%d %H:%M:%S")
            dateTime = datetime.datetime.strptime(date_str, "%Y-%m-%d %H:%M:%S")

            output_list_trigger = handle_list_trigger(input, user_id)
            logging.info(f"output_list_trigger is {output_list_trigger}")

            output_trend_trigger = handle_trend_trigger(
                output_response_trend, user_id, dateTime
            )

            response_body.append({
                "trend_trigger": output_trend_trigger,
                "list_trigger": output_list_trigger,
            })
        else:
            response_body.append({
                "message": "Error occured"
            })
    logging.info(f"response_body is {response_body}")
    return {
        "statusCode": 200,
        "headers": settings.COMMON_HEADERS, 
        "body": json.dumps(response_body),
    }
