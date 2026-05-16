import json
import numpy as np
import datetime
import boto3
import requests
import pytz
from decimal import Decimal
import pandas as pd
import copy
import sys
import traceback
import lib_common as common
import lib_settings as settings
import lib_query_data_syncing
from lib_settings import table_health_input_name,table_device_readings
from boto3.dynamodb.conditions import Key
from lib_query import (
    cal_data_length, generate_dummy, get_user_metrics, handle_spot_trend_query, 
    generate_dummy_mgh_data, generate_demo_data, get_spot_data_from_cache_v2, 
    get_spot_data, convert_spot_table_to_string, get_user_metrics, plot_raw_signal,
    get_gateway_and_sensor_status, get_other_spot_data, get_devices_data_multiple, 
    EarlyWarningScore, load_from_cache, get_latest_health_input, query_health_input, 
    get_earliest, get_trend_from_cache, get_latest_input, query_observations_data_input,
    display_battery, load_from_patient_list_cache)
from urllib.parse import urljoin
from datetime import timedelta
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import logging
if len(logging.getLogger().handlers) > 0:
    # The Lambda environment pre-configures a handler logging to stderr. If a handler is already configured,
    # `.basicConfig` does not execute. Thus we set the level directly.
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)

PATIENT_PREDICTION_SCORE_URL = urljoin(
    settings.AI_BACKEND_URL, settings.UI_URL_REST_API_getPredictionScore
)

HEADERS = {
    "accept": "*/*",
    "server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"],
    "Content-Type": "application/json",
}

# Extend common headers with method-specific override
common_header = {
    **settings.COMMON_HEADERS, 
    "Access-Control-Allow-Methods": "GET",
    "Content-Type": "application/json"
    }

def get_utc_offset(utc_offset_str):
    try:
        if utc_offset_str[0] == '-': # negative offset
            utc_offset_str = utc_offset_str.replace('-', '') # remove negative sign
            utc_offset_str = utc_offset_str.split(':')
            
            utc_offset_hour = -int(utc_offset_str[0])
            utc_offset_minute = -int(utc_offset_str[1])
        else:
            utc_offset_str = utc_offset_str.split(':')
            
            utc_offset_hour = int(utc_offset_str[0])
            utc_offset_minute = int(utc_offset_str[1])

    except:
        utc_offset_hour = 0
        utc_offset_minute = 0
    
    return {
        'hours' : utc_offset_hour,
        'minutes' : utc_offset_minute
    }


def convert_display_time(saved_time_utc, utc_offset):
    # utc offset in hours
    display_time = saved_time_utc + datetime.timedelta(seconds=(utc_offset*3600))
    display_time = display_time.strftime('%Y-%m-%d %H:%M:%S')

    return display_time

def get_cache_latest(ids_list, date_time, utc_offset,resolution):
    ids = [id.strip() for id in ids_list.split(',')]

    try:
        if not utc_offset:
            # we assume all IDs come from the same Organization
            timezone = common.get_patient_timezone(ids[0])
            offset = datetime.datetime.now(pytz.timezone(timezone)).utcoffset()
        else:
            offset = get_utc_offset(utc_offset)
            offset = datetime.timedelta(hours=utc_offset["hours"], minutes=utc_offset["minutes"])
    except Exception as e:
        offset = datetime.timedelta(hours=0, minutes=0)

    stop_date_time = date_time

    if resolution == "hourly":
        list_timedelta_resolution = "HOURS"
        start_date_time = stop_date_time - datetime.timedelta(
            hours=settings.list_timedelta[list_timedelta_resolution]
        )
        metric_cache = boto3.resource('dynamodb').Table(settings.table_metric_hourly_cache)
        stop_datetime_SK = ((stop_date_time + offset).replace(minute=0, second=0, microsecond=0) - offset).strftime('%Y-%m-%d %H:%M:%S')
        start_date_time_SK = ((start_date_time + offset).replace(minute=0, second=0, microsecond=0) - offset).strftime('%Y-%m-%d %H:%M:%S')
    else:
        list_timedelta_resolution = "DAYS"
        start_date_time = stop_date_time - datetime.timedelta(
            days=settings.list_timedelta[list_timedelta_resolution] - 1
        ) 
        metric_cache = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)
        stop_datetime_SK = ((stop_date_time + offset).replace(hour=0, minute=0, second=0, microsecond=0) - offset).strftime('%Y-%m-%d %H:%M:%S')
        start_date_time_SK = ((start_date_time + offset).replace(hour=0, minute=0, second=0, microsecond=0) - offset).strftime('%Y-%m-%d %H:%M:%S')

    latest = {}
    for current_id in ids:
        if resolution == 'hourly':
            key_condition_expression=Key('userId').eq(current_id) & Key('dateTimeUpdated').between(start_date_time_SK, stop_datetime_SK)
            query_items = common.query_dynamodb_table(
                table=metric_cache,
                key_condition_expression=key_condition_expression
            )
        else:
            key_condition_expression=Key('userId').eq(current_id) & Key('dateTimeUpdated').between(start_date_time_SK, stop_datetime_SK)

            query_items = common.query_dynamodb_table(
                table=metric_cache,
                key_condition_expression=key_condition_expression
            )

        #fetch the latest not null values of columns in dataframe
        df_query_items = pd.DataFrame(query_items)
        if not df_query_items.empty:
            latest_item = df_query_items.sort_values("dateTimeUpdated", ascending=False).apply(
                lambda col: col.dropna().iloc[0] if col.name != "dateTimeUpdated" else None
            )
        else:
            latest_item = {}

        map_fields = {
            "weight": "weight_manual",
            "blood_sugar": "blood_sugar_manual",
            "NEWS": "EWS"
        }
        for old_name, new_name in map_fields.items():
            if old_name in latest_item:
                latest_item[new_name] = latest_item.pop(old_name)

        latest[current_id] = latest_item
    return latest

def get_daily_cache_trend(current_id, start_date_time_utc_str, stop_date_time_utc_str):
    start_date = datetime.datetime.strptime(start_date_time_utc_str, '%Y-%m-%dT%H:%M:%S')
    stop_date = datetime.datetime.strptime(stop_date_time_utc_str, '%Y-%m-%dT%H:%M:%S')

    metric_cache = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)
    query_items = common.query_dynamodb_table(
        table=metric_cache,
        key_condition_expression=Key('userId').eq(current_id) & Key('dateTimeUpdated').between(str(start_date.strftime('%Y-%m-%d %H:%M:%S')), str(stop_date.strftime('%Y-%m-%d %H:%M:%S')))
    )
    if len(query_items) > 0:
        # rename fields to accommodate existing logic
        map_fields = {
            "weight": "weight_manual",
            "blood_sugar": "blood_sugar_manual",
            "NEWS": "EWS"
        }
        for item in query_items:
            for old_name, new_name in map_fields.items():
                if old_name in item:
                    item[new_name] = item.pop(old_name)

        # If there are multiple entries for the same day, we remove duplicates and keep the earliest
        df = pd.DataFrame(query_items)
        df['date'] = df["dateTimeUpdated"].apply(lambda x: x.split(" ")[0])
        df['dt'] = pd.to_datetime(df['dateTimeUpdated'])
        to_keep = df.sort_values('dt').drop_duplicates('date', keep='first').index.to_list()
        query_items = [query_items[item] for item in to_keep]

    return query_items

@common.check_valid_bearer
def lambda_handler(event, context):
    logging.info(event)

    # modify input for AWS SAM
    event['params'] = {}
    event['context'] = {}
    event['params']['querystring'] = event['queryStringParameters']
    event['context']['resource-path'] = event['path']

    resource_path = event['context']['resource-path']
    resource_path_end = resource_path.split('/')[-1]

    try:
        date_time = event['params']['querystring']['stop_date'] # for trends (optional)
        dateTime = datetime.datetime.strptime(date_time, '%Y-%m-%d') # to datetime format
    except:
        event_querystring = event['params']['querystring']
        if "date_time" in event_querystring.keys():
            date_time = event_querystring["date_time"]
        elif "stop_datetime" in event_querystring.keys():
            date_time = event_querystring["stop_datetime"]
        elif "timestamp" in event_querystring.keys():
            date_time = event_querystring["timestamp"]
        # try:
        #     date_time = event['params']['querystring']['date_time']
        # except:
        #     date_time = event['params']['querystring']['stop_datetime']
        dateTime = datetime.datetime.strptime(date_time, '%Y-%m-%dT%H:%M:%S') # to datetime format

    if resource_path.endswith('/dashboard/list'):
        response = handle_patient_list_query_via_cache(event, dateTime)

    elif resource_path_end == 'list':
        try:
            event["params"]["latest_cache"] = get_cache_latest(event['params']['querystring']['list_of_id'], dateTime, event["params"]["querystring"].get("utc_offset", None),event['params']['querystring']['resolution'])
        except:
            event["params"]["latest_cache"] = get_cache_latest(event['params']['querystring']['id'], dateTime, event["params"]["querystring"].get("utc_offset", None),event['params']['querystring']['resolution'])


        if settings.USE_METRIC_CACHE:
            response = handle_list_query_via_cache(event, dateTime)
        else:
            response = handle_list_query(event, dateTime)

        # #TODO:Than. optimize the logic
        # # get EWS and BP

        if event['params']['querystring']['resolution'] == 'minutes':
            table_health_input = boto3.resource('dynamodb').Table(table_health_input_name)
            
            for current_id, current_metric in response.items():

                # get BP. if resolution is daily -> compyte median, and if resolution is minutes -> check if it is in the last 15 min
                #TODO:Than. implement the logic according to the requirement. current implementaion means for demo only.
                # current logic for BP - display latest BP in the last 24 hrs.

                datetime_start = dateTime - datetime.timedelta(minutes=settings.list_timedelta['MINUTES'])

                #fetch lated reading from health input

                query_items = table_health_input.query(
                    KeyConditionExpression=Key('user_id').eq(current_id)
                    & Key("datetime").between(str(datetime_start), str(dateTime)),
                    ScanIndexForward=False,
                )["Items"]

                try:
                    
                    map_heath_input_metrics_config = {
                        "RR_manual": "data_rr",
                        "HR_manual": "data_hr",
                        "SpO2_manual": "data_spo2",
                        "BP_Sys": "data_bp_sys",
                        "BP_Dia": "data_bp_dia",
                        "body_temp_manual": "data_body_temp",
                        "weight_manual": "data_weight",
                        "blood_sugar_manual": "data_blood_sugar",
                    }

                    for metric_key, data_key in map_heath_input_metrics_config.items():
                        current_metric[metric_key] = get_latest_input(
                            query_items, data_key,'manual-health-input'
                        )
                except Exception as e:
                    logging.error(f"failed to get health input. error message is {e}")



                #fetch lated reading from BP -Device

                db_table_device_readings = boto3.resource("dynamodb").Table(
                    table_device_readings
                )

                map_other_device_metrics_config = {
                    "bp_sys_device": "bp_sys",
                    "bp_dia_device": "bp_dia",
                }

                map_emr_input_metrics_config = {
                    "RR_emr": "rr",
                    "HR_emr": "hr",
                    "SpO2_emr": "spo2",
                    "BP_Sys_emr": "bp_sys",
                    "BP_Dia_emr": "bp_dia",
                    "body_temp_emr": "body_temperature",
                    "weight_emr": "weight",
                    "blood_sugar_emr": "blood_sugar",
                }

                config_map = {
                    "emr": map_emr_input_metrics_config,
                    "bp-device": map_other_device_metrics_config,
                }

                for device_type in settings.other_device_types:

                    pk = f'{current_id}#{device_type}'
                    query_items = db_table_device_readings.query(
                        KeyConditionExpression=Key('pk').eq(pk)
                        & Key("datetime").between(str(datetime_start), str(dateTime)),
                        ScanIndexForward=False,
                    )["Items"]

                    try:
                        metrics_config = config_map.get(device_type, {})
                        for metric_key, data_key in metrics_config.items():
                            current_metric[metric_key] = get_latest_input(
                                query_items, data_key, device_type
                            )
                    except Exception as e:
                        logging.error(f"failed to get {device_type} observations. error message is {e}")


                if "EWS" in event["params"]["latest_cache"][current_id]:
                    current_metric["EWS"] = event["params"]["latest_cache"][current_id]["EWS"]
                
                response[current_id] = current_metric


    elif resource_path_end == 'trends':
        response = handle_trend_query(event, dateTime)

    elif resource_path_end == 'spot':
        if settings.USE_SPOT_CACHE:
            response = handle_spot_query_via_cache(event, dateTime)
        else:
            response = handle_spot_query(event, dateTime)
        
    elif resource_path_end == 'metrics':
        response = handle_metrics_query(event, dateTime)

    elif resource_path_end in ['bp-device', 'emr']:
        response = handle_query_monitoring_data(event, resource_path_end)
        
    else:
        response = 'WRONG resource path. {} is not available'.format(resource_path)
        logging.info(response)

    return {
        "statusCode": 200,
        "headers": common_header,
        "body": json.dumps({
            "statusCode": 200,
            "response": response,
        }, default=float)
    }


def handle_list_query_via_cache(event, dateTime, resolution=None):
    
    list_id = event['params']['querystring']['list_of_id']
    list_id = [id.strip() for id in list_id.split(',')]
    # try:
    #     list_resolution = event['params']['querystring']['resolution']
    # except KeyError:
    #     list_resolution = 'daily'   
    if resolution is None:
        list_resolution = event['params']['querystring']['resolution']
    else:
        list_resolution = resolution

    response = {}
    dict_devices = get_devices_data_multiple(list_id) 
    for user_id in list_id:
        # Case 1 - If user is to generate dummy data on the fly
        if user_id in settings.list_demo_id:
            response[user_id] =  generate_dummy('list_of_patient')
        
        # Case 2 - If user is to be loaded from the cache
        else:
            load_from_cache(response, user_id, list_resolution, dateTime)
            response[user_id].update(dict_devices[user_id])
            get_other_spot_data(response, user_id, list_resolution, dateTime)

        # TO BE REWORKED, this is just a hack
        # pump in daily cache data into the response
        if (list_resolution == 'hourly' or list_resolution == 'daily') and (user_id not in settings.list_demo_id):
            to_update = {
                "RR": -1,
                "HR": -1,
                "SpO2": -1,
                "body_temperature": -1,
                "RR_TD": -1,
                "BP_Sys": -1,
                "BP_Dia": -1,
                "weight_manual": -1,
                "blood_sugar_manual": -1,
                "EWS": -1,
                "skin_temperature": -1,
                "activity": -1,
            }


            # reset fields
            response[user_id].update(to_update)
            #take available fields from daily cache
            for field in to_update:
                if field in event["params"]["latest_cache"][user_id]:
                    response[user_id][field] = event["params"]["latest_cache"][user_id][field]
                    if field == 'skin_temperature':
                        response[user_id]['skinTemp'] = event["params"]["latest_cache"][user_id]['skin_temperature']
                    if field == 'body_temperature':
                        response[user_id]['bodyTemp'] = event["params"]["latest_cache"][user_id]['body_temperature']

        display_battery(response[user_id],'list',dict_devices[user_id])


    return response


def handle_list_query(event, dateTime):
    list_id = event['params']['querystring']['list_of_id']
    list_id = [id.strip() for id in list_id.split(',')]

    windowsize_baseline = settings.windowsize_baseline
    startDateTime = dateTime - datetime.timedelta(minutes=windowsize_baseline) # last N minutes
    stopDateTime = dateTime
    logging.info("patient list lookback config is {} minutes (from [{}] to [{}])".format(windowsize_baseline, startDateTime, stopDateTime))

    table = boto3.resource('dynamodb').Table(settings.table_data)
    val_replace_NaN = settings.val_replace_NaN
    list_demo_id = settings.list_demo_id


    response = {}
    for user_id in list_id:
        
        if user_id in list_demo_id:
            response[user_id] =  generate_dummy('list_of_patient')
        else: 
            response[user_id] =  get_user_metrics(table, user_id, startDateTime, stopDateTime, val_replace_NaN)

            temp_metrics = generate_dummy('metrics')
            try:
                for key in temp_metrics.keys():
                    del response[user_id][key]
            except Exception as e:
                logging.error('error while trying to delete key in patient list. error message is {}'.format(e))

        # convert UTC time to local display time
        # if isinstance(response[user_id]['last_sync'], str):
        #     display_time = datetime.datetime.strptime(response[user_id]['last_sync'], '%Y-%m-%d %H:%M:%S')
        #     display_time = display_time.strftime('%Y-%m-%d %H:%M:%S')
        #     response[user_id]['last_sync'] = display_time
        

    return response


def handle_trend_query(event, dateTime):
    # Add list of date in text for daily trends
    def append_list_date(response, startDateTime, utc_offset, resolution, data_length):
        info = []
        ret_key = "listtime" if resolution in ["hourly", "minutes"] else "listdate"

        offset = datetime.timedelta(
            hours=utc_offset["hours"], minutes=utc_offset["minutes"]
        )
        trends_vital_sign_minutes_resolution = (
            settings.trends_vital_sign_minutes_resolution
        )

        # TODO:QH currently this behavior does not take into account utc_offseet
        for i in range(0, data_length):
            if resolution == "daily":
                if not (
                    i == data_length
                    and (startDateTime + offset).hour == 0
                    and (startDateTime + offset).minute == 0
                ):
                    tmp_date = str(startDateTime + datetime.timedelta(days=i))
                    info.append(tmp_date)

            elif resolution == "hourly":
                tmp_time = (startDateTime + datetime.timedelta(hours=i)).replace(
                    minute=0, second=0, microsecond=0
                )
                info.append(str(tmp_time)[0:-3])
            elif resolution == "minutes":
                if (
                    hasattr(settings, "list_nuh_demo_id")
                    and userID in settings.list_nuh_demo_id
                ):
                    info.append(
                        str(
                            startDateTime
                            + datetime.timedelta(
                                minutes=i * trends_vital_sign_minutes_resolution
                            )
                        )
                    )
                else:
                    info.append(
                        str(
                            startDateTime
                            + datetime.timedelta(
                                minutes=i * trends_vital_sign_minutes_resolution
                            )
                        )
                    )
        response["metrics"][ret_key] = info
        response["metrics_SD"][ret_key] = info

    # Add the overall mean of the statistics
    def append_overall_mean(response):
        val_replace_NaN = settings.val_replace_NaN
        for key in response["metrics"].keys():
            if key in ["xaxis", "listdate", "listtime"]:
                continue

            temp = np.array(response["metrics"][key])
            temp = temp[temp != val_replace_NaN]

            if len(temp) == 0:
                temp = val_replace_NaN

            if key in ["RR_TD"]:
                response["metrics_overall_mean"][key] = np.mean(temp)
            else:
                response["metrics_overall_mean"][key] = int(np.mean(temp))

    def merge_df_data_with_health_input(df_data, df_health, df_other, df_emr, merge_on):

        # merge two df together
        if ((len(df_health) == 0) and (len(df_data) == 0)) or (
            (len(df_health) == 0) and (len(df_data) > 0)
        ):
            merged_df = pd.concat([df_data, df_health], ignore_index=True)
        else:
            merged_df = pd.merge(df_data, df_health, on=merge_on, how="outer")

        merged_df = pd.merge(merged_df, df_other, on=merge_on, how="outer")
        merged_df = pd.merge(merged_df, df_emr, on=merge_on, how="outer")

        # sort datetime
        merged_df = merged_df.sort_values(merge_on)

        # fill in NaN with -1
        merged_df.fillna(-1, inplace=True)

        return merged_df

    def fetch_predictions(user_id, start_datetime_str, end_datetime_str, resolution, utc_offset):
        start_datetime = datetime.datetime.strptime(start_datetime_str, '%Y-%m-%dT%H:%M:%S')
        end_datetime = datetime.datetime.strptime(end_datetime_str, '%Y-%m-%dT%H:%M:%S')
        if ':' not in utc_offset:
            hours = int(utc_offset)
            minutes = 0
        else:
            parts = utc_offset.split(':')
            hours = int(parts[0])
            minutes = int(parts[1]) if len(parts) > 1 else 0
        utc_offset_str = f'{hours:02}:{minutes:02}'
        offset = timedelta(hours=hours, minutes=minutes)
        start_datetime_with_offset = start_datetime + offset
        end_datetime_with_offset = end_datetime + offset
        start_datetime_str_with_offset = start_datetime_with_offset.strftime('%Y-%m-%dT%H:%M:%S')
        end_datetime_str_with_offset = end_datetime_with_offset.strftime('%Y-%m-%dT%H:%M:%S')
        params = {
            "user_ids[]": user_id,
            "start_datetime": start_datetime_str_with_offset,
            "end_datetime": end_datetime_str_with_offset,
            "resolution": resolution,
            "utc_offset": utc_offset_str
        }
        retry_strategy = Retry(
                total=settings.max_retry,
                status_forcelist=settings.status_forcelist,
                allowed_methods=["HEAD", "GET", "OPTIONS"],
                backoff_factor=settings.retry_delay_seconds,
                raise_on_status=False
            )
        adapter = HTTPAdapter(max_retries=retry_strategy)
        with requests.Session() as session:
            session.mount("https://", adapter)
            session.mount("http://", adapter)
            try:
                response = session.get(PATIENT_PREDICTION_SCORE_URL, params=params, headers=HEADERS, timeout=settings.max_timeout)
                response.raise_for_status()
                data = response.json().get('data', [])
                return data[0].get('prediction_data', []) if data else []
            except Exception as e:
                logging.error(f"Error fetching predictions: {e}")
                return []

    userID = event["params"]["querystring"]["id"]
    resolution = event["params"]["querystring"]["resolution"]
    response_dict = {}

    try:
        utc_offset_str = event["params"]["querystring"]["utc_offset"]
        utc_offset = get_utc_offset(utc_offset_str)
    except Exception as e:
        utc_offset_str = "00:00"
        utc_offset = {"hours": 0, "minutes": 0}

    table = boto3.resource("dynamodb").Table(settings.table_data)
    val_replace_NaN = settings.val_replace_NaN
    list_demo_id = settings.list_demo_id

    # Step 1 - Calculate the data length and the actual start/stop period
    startDateTime, stopDateTime, data_length = cal_data_length(
        dateTime, resolution, event["params"]["querystring"]["start_datetime"]
    )

    # Step 2 - Generate the initial data structure
    temp_metrics = generate_dummy("trends-{}".format(resolution), data_length)

    # if hasattr(settings, 'list_nuh_demo_id') and userID in settings.list_nuh_demo_id:
    #     temp_metrics = generate_dummy('trends-minutes-nuh-demo', data_length)

    ids = [id.strip() for id in userID.split(',')]
    id_list_length = len(ids)
    # Step 4: Calculate the metrics and std dev information
    desired_attr = [
        "RR",
        "HR",
        "SpO2",
        "RR_TD",
        "RR_DC",
        "body_temperature",
        "skin_temperature",
        "activity",
    ]  # TODO: consider move this to config file

    if resolution == "minutes":
        desired_attr.append("dashboardMode")
        desired_attr.append("hr_chest")

    cond_attr = [
        "RR",
        "HR",
        "HR",
        "RR",
        "RR",
        "RR",
        "RR",
    ]  # TODO: consider move this to config file
    attr_required = {
        "RR": ["RR", "RR_TD", "RR_DC", "body_temperature", "skin_temperature"],
        "HR": ["HR", "SpO2"],
    }  # TODO: if this is not needed, remove it
    options = {
        "data_length": data_length,
        "resolution": resolution,
        "valReplaceNaN": val_replace_NaN,
        "min_hr_finger_required_within_hour": settings.min_hr_finger_required_within_hour,
        "min_hr_finger_required_within_day": settings.min_hr_finger_required_within_day,
        "trends_vital_sign_minutes_resolution": settings.trends_vital_sign_minutes_resolution,
        "utc_offset": utc_offset,
        "use_optimisation": True,
    }
    for id in ids:
        response = {}
        response[id] = {"metrics": {}, "metrics_SD": {}, "metrics_overall_mean": {}}
        response[id]["metrics"] = temp_metrics
        # for key in response[id]['metrics'].keys():
        #     response[id]['metrics'][key] = (val_replace_NaN * np.ones(data_length)).tolist()
        #     response[id]['metrics_SD'][key] = (val_replace_NaN * np.ones(data_length)).tolist()

        response[id]["metrics_overall_mean"] = {}
        if not id in list_demo_id:

            # reset value to -1 and update it
            for key in response[id]["metrics"].keys():
                response[id]["metrics"][key] = (
                    val_replace_NaN * np.ones(data_length)
                ).tolist()
                response[id]["metrics_SD"][key] = (
                    val_replace_NaN * np.ones(data_length)
                ).tolist()

            # TODO. Can we remove this?
            if resolution != "minutes":

                append_list_date(
                    response[id], startDateTime, utc_offset, resolution, data_length
                )


                response = get_trend_from_cache(
                    response.copy(),
                    event["params"]["querystring"]["start_datetime"],
                    event["params"]["querystring"]["stop_datetime"],options
                )
                
                append_overall_mean(response[id])
                
            """
            quick fix for spot trend
            if it is minutes trend query, overwrite the response with spot trend
            """
            if resolution == "minutes":
                response[id] = handle_spot_trend_query(
                    table,
                    id,
                    startDateTime,
                    stopDateTime,
                    desired_attr,
                    cond_attr,
                    True,
                    False,
                    True,
                    True,
                )

                """add health input data to minutes trend"""

                table_health_input = boto3.resource("dynamodb").Table(
                    table_health_input_name
                )

                # get health input data from the DynamoDB
                df_query_health_input = query_health_input(
                    table_health_input,
                    id,
                    str(startDateTime),
                    str(stopDateTime),
                    resolution,
                    "median",
                )
                df_query_health_input_sd = query_health_input(
                    table_health_input,
                    id,
                    str(startDateTime),
                    str(stopDateTime),
                    resolution,
                    "sd",
                )

                # get other input data from the DynamoDB

                db_table_device_readings = boto3.resource("dynamodb").Table(
                    table_device_readings
                )

                df_query_external_input = query_observations_data_input(
                    db_table_device_readings,
                    "bp-device",
                    id,
                    str(startDateTime),
                    str(stopDateTime),
                    resolution,
                    "median",
                )
                df_query_external_input['has_other_readings'] = 1
                
                df_query_external_input_sd = query_observations_data_input(
                    db_table_device_readings,
                    "bp-device",
                    id,
                    str(startDateTime),
                    str(stopDateTime),
                    resolution,
                    "sd",
                )

                df_query_emr_input = query_observations_data_input(
                    db_table_device_readings,
                    "emr",
                    id,
                    str(startDateTime),
                    str(stopDateTime),
                    resolution,
                    "median",
                )
                df_query_emr_input_sd = query_observations_data_input(
                    db_table_device_readings,
                    "emr",
                    id,
                    str(startDateTime),
                    str(stopDateTime),
                    resolution,
                    "sd",
                )

                def add_manual_health_input_indicator_to_df(df, val_nan):

                    col_timestamp_to_drop = []

                    if "listtime" in df.columns:
                        col_timestamp_to_drop = col_timestamp_to_drop + ["listtime"]

                    if "listdate" in df.columns:
                        col_timestamp_to_drop = col_timestamp_to_drop + ["listdate"]

                    df["has_manual_reading"] = np.where(
                        df.drop(col_timestamp_to_drop, axis=1).notna().any(axis=1),
                        1,
                        val_nan,
                    )
                    return df

                df_query_health_input = add_manual_health_input_indicator_to_df(
                    df_query_health_input, val_replace_NaN
                )
                df_query_health_input_sd = add_manual_health_input_indicator_to_df(
                    df_query_health_input_sd, val_replace_NaN
                )

                # convert list to df
                df_metrics = pd.DataFrame(response[id]["metrics"])
                df_metrics_sd = pd.DataFrame(response[id]["metrics_SD"])

                # remove health input columns in the sensor data df before merging (daily and hourly trends)
                columns_to_drop = ["BP_Sys", "BP_Dia"]
                df_metrics, df_metrics_sd = [
                    x_df.drop(
                        columns=[col for col in columns_to_drop if col in x_df.columns]
                    )
                    for x_df in [df_metrics, df_metrics_sd]
                ]

                # merge dataframes
                # TODO: consider standardize timestamp variable name
                merge_on = "listtime" if resolution in ["hourly", "minutes"] else "listdate"
                merge_df_metrics = merge_df_data_with_health_input(
                    df_metrics, df_query_health_input,df_query_external_input, df_query_emr_input, merge_on
                )

                merge_df_metrics['has_valid_other_reading'] = merge_df_metrics[['has_other_readings', 'has_manual_reading']].apply(lambda row: 1 if 1 in row.values else val_replace_NaN, axis=1)
                merge_df_metrics.drop(columns=["has_other_readings"], inplace=True)

                merge_df_metrics_sd = merge_df_data_with_health_input(
                    df_metrics_sd, df_query_health_input_sd,df_query_external_input_sd, df_query_emr_input_sd, merge_on
                )
                # print(merge_df_metrics_sd)

                if resolution == "minutes":
                    # assign signal_quality status if col is missing
                    if "signal_quality_status" not in merge_df_metrics.columns:
                        merge_df_metrics["signal_quality_status"] = val_replace_NaN

                    if "signal_quality_status" not in merge_df_metrics_sd.columns:
                        merge_df_metrics_sd["signal_quality_status"] = val_replace_NaN

                    # assign sd to minute resolution response
                    merge_df_metrics_sd["BP_Sys"] = val_replace_NaN
                    merge_df_metrics_sd["BP_Dia"] = val_replace_NaN
                    merge_df_metrics_sd["RR_manual"] = val_replace_NaN
                    merge_df_metrics_sd["HR_manual"] = val_replace_NaN
                    merge_df_metrics_sd["SpO2_manual"] = val_replace_NaN
                    merge_df_metrics_sd["body_temp_manual"] = val_replace_NaN
                    merge_df_metrics_sd["weight_manual"] = val_replace_NaN
                    merge_df_metrics_sd["blood_sugar_manual"] = val_replace_NaN
                    merge_df_metrics_sd["has_manual_reading"] = val_replace_NaN
                    merge_df_metrics_sd["has_valid_other_reading"] = val_replace_NaN

                    merge_df_metrics_sd["bp_dia_device"] = val_replace_NaN
                    merge_df_metrics_sd["bp_sys_device"] = val_replace_NaN

                # TODO standardize the timestmap variable
                if resolution == "daily":
                    merge_df_metrics = merge_df_metrics.drop(columns=["listtime"])
                    merge_df_metrics_sd = merge_df_metrics_sd.drop(columns=["listtime"])

                response[id]["metrics"] = merge_df_metrics.to_dict("list")
                response[id]["metrics_SD"] = merge_df_metrics_sd.to_dict("list")

            """
            quick fix
            if empty array, return one data point
            """
            if len(response[id]["metrics"]["RR"]) == 0:
                for key in response[id]["metrics"]:
                    response[id]["metrics"][key] = val_replace_NaN

                for key in response[id]["metrics_SD"]:
                    response[id]["metrics_SD"][key] = val_replace_NaN

                for key in response[id]["metrics_overall_mean"]:
                    response[id]["metrics_overall_mean"][key] = val_replace_NaN

                response[id]["metrics"]["listtime"] = str(stopDateTime)
                response[id]["metrics_SD"]["listtime"] = str(stopDateTime)

            # Fetch prediction score
            if resolution in ['hourly', 'minutes']:
                listtime = response[id]['metrics']['listtime']
                if isinstance(listtime, str):
                    date_times = [datetime.datetime.strptime(listtime, "%Y-%m-%d %H:%M:%S")]
                else:
                    date_times = [datetime.datetime.strptime(dt, "%Y-%m-%d %H:%M:%S") for dt in listtime]
                min_time_formatted = min(date_times).strftime("%Y-%m-%dT%H:%M:%S")
                max_time_formatted = max(date_times).strftime("%Y-%m-%dT%H:%M:%S")

                prediction_score = fetch_predictions(id, min_time_formatted, max_time_formatted, resolution, utc_offset_str)
                df = pd.DataFrame(prediction_score)
                if not df.empty:
                    df['datetime'] = pd.to_datetime(df['datetime'])
                    df['datetime'] = df['datetime'].dt.strftime('%Y-%m-%d %H:%M:%S')
                    df.drop(columns=['created_at', 'model_config'], inplace=True, errors='ignore')
                else:
                    df = pd.DataFrame(columns=['datetime', 'outcome_rr', 'outcome_rr_hr',
                        'outcome_rr_hr_spo2', 'outcome_rr_hr_spo2_bp_sys',
                        'outcome_dynamic_model', 'dynamic_model'])

                if isinstance(listtime, str):
                    expected_df = pd.DataFrame({'datetime': [listtime]})
                else:
                    expected_df = pd.DataFrame({'datetime': listtime})
                merged_df = expected_df.merge(df, on='datetime', how='left')
                for col in ['outcome_rr', 'outcome_rr_hr', 'outcome_rr_hr_spo2', 'outcome_rr_hr_spo2_bp_sys']:
                    merged_df[col] = merged_df[col].apply(lambda x: round(float(x) * 100, 1) if pd.notna(x) else -1)
                # Create dynamic model list of dicts
                merged_df['dynamic_predictions'] = merged_df.apply(
                    lambda row: (
                        {
                            "model": '' if pd.isna(row['dynamic_model']) else row['dynamic_model'], 
                            "outcome": (
                                    settings.val_replace_NaN if pd.isna(row['outcome_dynamic_model']) 
                                    else round(float(row['outcome_dynamic_model']) * 100, 1)
                                )
                            } if row['dynamic_model'] and row['outcome_dynamic_model'] not in [None, '', -1]
                        else []
                    ),
                    axis=1
                )

                prediction_dict = {}
                if isinstance(listtime, str):
                    prediction_dict['prediction_rr'] = merged_df['outcome_rr'].iloc[0]
                    prediction_dict['prediction_rr_hr'] = merged_df['outcome_rr_hr'].iloc[0]
                    prediction_dict['prediction_rr_hr_spo2'] = merged_df['outcome_rr_hr_spo2'].iloc[0]
                    prediction_dict['prediction_rr_hr_spo2_bp_sys'] = merged_df['outcome_rr_hr_spo2_bp_sys'].iloc[0]
                    prediction_dict['prediction_dynamic_model'] = merged_df['dynamic_predictions'].iloc[0]
                else:
                    prediction_dict['prediction_rr'] = merged_df['outcome_rr'].tolist()
                    prediction_dict['prediction_rr_hr'] = merged_df['outcome_rr_hr'].tolist()
                    prediction_dict['prediction_rr_hr_spo2'] = merged_df['outcome_rr_hr_spo2'].tolist()
                    prediction_dict['prediction_rr_hr_spo2_bp_sys'] = merged_df['outcome_rr_hr_spo2_bp_sys'].tolist()
                    prediction_dict['prediction_dynamic_model'] = merged_df['dynamic_predictions'].tolist()
                response[id]['metrics']['prediction'] = prediction_dict                

        # TODO:QH demo_id should be decoupled from the actual logic. Find a way to do this...
        else:
            response = {
                id: {"metrics": {}, "metrics_SD": {}, "metrics_overall_mean": {}}
            }
            response[id]["metrics"] = temp_metrics
            data_length = len(response[id]["metrics"]["RR"])

            response[id]["metrics_SD"] = {
                "RR": (np.random.randint(low=0, high=10, size=data_length)).tolist(),
                "HR": (np.random.randint(low=0, high=25, size=data_length)).tolist(),
                "SpO2": (np.random.randint(low=0, high=5, size=data_length)).tolist(),
                "RR_TD": (np.random.uniform(0.1, 0.2, size=data_length)).tolist(),
                "RR_DC": (np.random.randint(low=3, high=10, size=data_length)).tolist(),
                "BP_Sys": (np.random.randint(low=1, high=5, size=data_length)).tolist(),
                "BP_Dia": (np.random.randint(low=1, high=5, size=data_length)).tolist(),
                "temperature": (
                    np.random.randint(low=1, high=100, size=data_length) / 100.0
                ).tolist(),
                "EWS": (np.random.randint(low=1, high=5, size=data_length)).tolist(),
            }

            response[id]["metrics_overall_mean"] = {}
            for key in response[id]["metrics"].keys():
                if key in ["xaxis", "listdate"]:
                    continue
                if len(response[id]["metrics"][key]) > 0:
                    response[id]["metrics_overall_mean"][key] = int(
                        np.mean(np.array(response[id]["metrics"][key]))
                    )
                else:
                    response[id]["metrics_overall_mean"][key] = val_replace_NaN

            append_list_date(
                response[id], startDateTime, utc_offset, resolution, data_length
            )

            # # mgh demo data
            # # this will return a pre-defined dummy data with fixed date, regardless of the query
            if (
                hasattr(settings, "list_mgh_demo_id_02")
                | hasattr(settings, "list_mgh_demo_id_03")
                | hasattr(settings, "list_mgh_demo_id_10")
                | hasattr(settings, "list_mgh_demo_id_04")
                | hasattr(settings, "list_mgh_demo_id_13")
            ) & (resolution == "daily"):

                if id in settings.list_mgh_demo_id_02:
                    response[id] = generate_dummy_mgh_data(
                        response[id], utc_offset, "mgh_02"
                    )
                elif id in settings.list_mgh_demo_id_03:
                    response[id] = generate_dummy_mgh_data(
                        response[id], utc_offset, "mgh_03"
                    )
                elif id in settings.list_mgh_demo_id_10:
                    response[id] = generate_dummy_mgh_data(
                        response[id], utc_offset, "mgh_10"
                    )
                elif id in settings.list_mgh_demo_id_04:
                    response[id] = generate_dummy_mgh_data(
                        response[id], utc_offset, "mgh_04"
                    )
                elif id in settings.list_mgh_demo_id_13:
                    response[id] = generate_dummy_mgh_data(
                        response[id], utc_offset, "mgh_13"
                    )

            # other dummy data
            if (
                hasattr(settings, "list_dover_demo_IP234028")
                | hasattr(settings, "list_dover_demo_IP244467")
                | hasattr(settings, "list_dover_demo_IP234046")
            ):
                if userID in settings.list_dover_demo_IP234028:
                    if resolution == "daily":
                        response[id] = generate_demo_data(
                            response[id], "IP234028", "trends_daily", utc_offset
                        )
                    elif resolution == "hourly":
                        response[id] = generate_demo_data(
                            response[id], "IP234028", "trends_hourly"
                        )
                    elif resolution == "minutes":
                        response[id] = generate_demo_data(
                            response[id], "IP234028", "trends_minutes"
                        )
                elif userID in settings.list_dover_demo_IP244467:
                    if resolution == "daily":
                        response[id] = generate_demo_data(
                            response[id], "IP244467", "trends_daily", utc_offset
                        )
                    elif resolution == "hourly":
                        response[id] = generate_demo_data(
                            response[id], "IP244467", "trends_hourly"
                        )
                    elif resolution == "minutes":
                        response[id] = generate_demo_data(
                            response[id], "IP244467", "trends_minutes"
                        )
                elif userID in settings.list_dover_demo_IP234046:
                    if resolution == "daily":
                        response[id] = generate_demo_data(
                            response[id], "IP234046", "trends_daily", utc_offset
                        )
                    elif resolution == "hourly":
                        response[id] = generate_demo_data(
                            response[id], "IP234046", "trends_hourly"
                        )
                    elif resolution == "minutes":
                        response[id] = generate_demo_data(
                            response[id], "IP234046", "trends_minutes"
                        )

            # NUH demo data
            if (
                hasattr(settings, "list_nuh_demo_id")
                and userID in settings.list_nuh_demo_id
            ):
                response[id]["metrics"] = generate_dummy(
                    "trends-minutes-nuh-demo", data_length
                )
                append_list_date(
                    response[id], startDateTime, utc_offset, resolution, data_length
                )

            # demo ai prediction
            if (hasattr(settings, "list_demo_prediction") and userID in settings.list_demo_prediction):
                if resolution == "hourly":
                    response[id] = generate_demo_data(
                        response[id], "ai_pred", "trends_hourly", utc_offset
                    )

                    response[id]["metrics"]["EWS"] = [0,2,0,0,2,2,0,1,0,1,1,2,1,3,1,1,4,4,1,2,2,2,7,7]


                #TODO: Than. This is a quick fix to add prediction to demo data
                elif (resolution == "minutes") or (resolution == "daily"):
                    response[id]["metrics"]["prediction"] = (np.random.randint(low=30, high=80,size=len(response[id]["metrics"]["RR"]))).tolist()

                    if resolution == "daily":
                        response[id]["metrics_SD"]["prediction"] = (np.random.randint(low=3, high=10,size=len(response[id]["metrics"]["prediction"]))).tolist()


            response[id]["metrics"]["signal_quality_status"] = ["Good"] * len(
                response[id]["metrics_SD"]["RR"]
            )

            #TODO: Than. This is a quick fix to remove decompensation from demo data
            if "decompensation" in response[id]["metrics"].keys():
                del response[id]["metrics"]["decompensation"]

        excluded_temperature_keys = []
        if resolution == 'minutes':            
            excluded_temperature_keys.extend(['temperature','body_temperature','skin_temperature'])
            # rename_map = {
            #     "body_temp_emr": "emr_body_temperature",
            #     "body_temp_manual": "manual_body_temperature",
            # }

            # for metric_group in ("metrics", "metrics_SD", "metrics_overall_mean"):
            #     data_group = response[id][metric_group]
            #     for old_key, new_key in rename_map.items():
            #         if old_key in data_group:
            #             data_group[new_key] = data_group.pop(old_key)
        elif resolution in ('hourly', 'daily'):
            excluded_temperature_keys.extend(['temperature', 'skin_temperature'])

        for key in excluded_temperature_keys:
            for metric_group in ("metrics", "metrics_SD", "metrics_overall_mean"):
                response[id][metric_group].pop(key, None)

        response_copy = copy.deepcopy(response)  # Create a deep copy of the response
        response_dict.update(response_copy)  # Append the deep copy to the response_dict

    first_key, first_value = next(iter(response_dict.items()))
    return {first_key: first_value} if id_list_length == 1 else response_dict


def handle_spot_query_via_cache(event, dateTime):
    user_id = event["params"]["querystring"]["id"]
    auth_key = event["headers"]["Authorization"]

    stopDateTime = dateTime
    # startDateTime = stopDateTime - datetime.timedelta(minutes=spot_lookback_window)

    if user_id in settings.list_demo_id:
        response = generate_dummy("spot")
    elif user_id in settings.list_demo_id_data_from_db:
        response = handle_spot_query(event, dateTime)
    else:
        # response = get_spot_data_from_cache(user_id)
        response = get_spot_data_from_cache_v2(user_id)

    display_battery(response,'spot',None)

    # get health input data to latest spot
    val_nan = settings.val_replace_NaN

    response["latest"]["is_manual_submission_rr"] = 0
    response["latest"]["is_manual_submission_hr"] = 0
    response["latest"]["is_manual_submission_spo2"] = 0
    response["latest"]["is_manual_submission_body_temp"] = 0
    response["latest"]["is_manual_submission_bp_sys"] = 0
    response["latest"]["is_manual_submission_bp_dia"] = 0
    
    response["latest"]["BP_Sys"] = val_nan
    response["latest"]["BP_Dia"] = val_nan

    if "last_connection_chest" not in response["latest"]:
        response["latest"]["last_connection_chest"] = val_nan

    if "last_connection_finger" not in response["latest"]:
        response["latest"]["last_connection_finger"] = val_nan

    response["latest"]["timestamp_rr"] = response["latest"]["last_connection_chest"]
    response["latest"]["timestamp_hr"] = response["latest"]["last_connection_finger"]
    response["latest"]["timestamp_spo2"] = response["latest"]["last_connection_finger"]
    response["latest"]["timestamp_body_temperature"] = response["latest"][
        "last_connection_chest"
    ]
    response["latest"]["timestamp_bp_sys"] = val_nan
    response["latest"]["timestamp_bp_dia"] = val_nan

    latest_spot = response["latest"].copy()

    def search_latest_input(df, key):

        # filter the df where value is not -1 (nan)
        df_filtered = df[df[key] != -1]

        # sort by 'listtime' in descending order to get the latest entry
        df_filtered_sorted = df_filtered.sort_values(by="listtime", ascending=False)

        # select the first row (latest 'listtime' where value is not -1 (nan))
        if not(df_filtered_sorted.empty):
            latest_record = df_filtered_sorted.iloc[0]
        else:
            latest_record = df_filtered_sorted
        return latest_record

    def __compare_and_update_latest_spot_with_manual_health_input(
        df,
        df_key_vital,
        df_key_timestamp,
        latest_spot,
        latest_spot_key_vital,
        latest_spot_key_timestamp,
        latest_spot_key_is_manual_submission,
        latest_spot_key_timestamp_to_update,
    ):
        latest_record = search_latest_input(df, df_key_vital)
        if not(latest_record.empty):
            if (latest_spot[latest_spot_key_vital] == val_nan) or ( latest_spot[latest_spot_key_timestamp] != val_nan and
                latest_spot[latest_spot_key_timestamp] < latest_record[df_key_timestamp]
            ):  # no RR from sensor
                latest_spot[latest_spot_key_vital] = latest_record[df_key_vital]

                latest_spot[latest_spot_key_is_manual_submission] = 1
                latest_spot[latest_spot_key_timestamp_to_update] = latest_record[
                    df_key_timestamp
                ]

    def __update_latest_spot_with_latest_input(
        df,
        df_key_vital,
        df_key_timestamp,
        latest_spot,
        latest_spot_key_vital,
        latest_spot_key_is_manual_submission,
        latest_spot_key_timestamp_to_update,
    ):
        latest_record = search_latest_input(df, df_key_vital)
        if len(latest_record) > 0:
            latest_spot[latest_spot_key_vital] = latest_record[df_key_vital]#.item()
            latest_spot[latest_spot_key_timestamp_to_update] = latest_record[
                df_key_timestamp
            ]
            latest_spot[latest_spot_key_is_manual_submission] = latest_record['is_manual']

    # compare sensor and health input spot and update latest spot
    if user_id not in settings.list_demo_id:
        # get health input
        table_health_input = boto3.resource("dynamodb").Table(table_health_input_name)

        # get health input data from the DynamoDB
        df_query_health_input = query_health_input(
            table_health_input, user_id, None, None, "minutes", None
        )
        df_query_health_input.fillna(-1, inplace=True)


        #fetch bp device data
        table_device_readings = boto3.resource("dynamodb").Table(settings.table_device_readings)
        bp_device_inputs  = table_device_readings.query(
            KeyConditionExpression=Key("pk").eq(f'{user_id}#bp-device'),
            ScanIndexForward=False,
        )["Items"]

        map_bp_columns_rename = {
                    "datetime": "listtime",
                    "bp_sys": "BP_Sys",
                    "bp_dia": "BP_Dia"
                }

        if len(bp_device_inputs) > 0:
            df_bp_device_inputs = pd.DataFrame(bp_device_inputs)
            df_bp_device_inputs = df_bp_device_inputs.rename(
                columns = map_bp_columns_rename
            )
        else:
            df_bp_device_inputs = pd.DataFrame(columns=map_bp_columns_rename.values())

        df_bp_device_inputs.fillna(-1, inplace=True)

        combined_input_df = pd.concat(
            [
                df_query_health_input.assign(is_manual=1),
                df_bp_device_inputs.assign(is_manual=0)
            ],
            ignore_index=True
        )

        if len(df_query_health_input) > 0:

            metrics_config_compare_and_update_output = [
                {
                    "df_key_vital": "RR_manual",
                    "df_key_timestamp": "listtime",
                    "latest_spot_key_vital": "RR",
                    "latest_spot_key_timestamp": "last_connection_chest",
                    "latest_spot_key_is_manual_submission": "is_manual_submission_rr",
                    "latest_spot_key_timestamp_to_update": "timestamp_rr",
                },
                {
                    "df_key_vital": "HR_manual",
                    "df_key_timestamp": "listtime",
                    "latest_spot_key_vital": "HR",
                    "latest_spot_key_timestamp": "last_connection_finger",
                    "latest_spot_key_is_manual_submission": "is_manual_submission_hr",
                    "latest_spot_key_timestamp_to_update": "timestamp_hr",
                },
                {
                    "df_key_vital": "SpO2_manual",
                    "df_key_timestamp": "listtime",
                    "latest_spot_key_vital": "SpO2",
                    "latest_spot_key_timestamp": "last_connection_finger",
                    "latest_spot_key_is_manual_submission": "is_manual_submission_spo2",
                    "latest_spot_key_timestamp_to_update": "timestamp_spo2",
                },
                {
                    "df_key_vital": "body_temp_manual",
                    "df_key_timestamp": "listtime",
                    "latest_spot_key_vital": "body_temperature",
                    "latest_spot_key_timestamp": "last_connection_chest",
                    "latest_spot_key_is_manual_submission": "is_manual_submission_body_temp",
                    "latest_spot_key_timestamp_to_update": "timestamp_body_temperature",
                },
            ]

            for config in metrics_config_compare_and_update_output:
                __compare_and_update_latest_spot_with_manual_health_input(
                    df_query_health_input,
                    config["df_key_vital"],
                    config["df_key_timestamp"],
                    latest_spot,
                    config["latest_spot_key_vital"],
                    config["latest_spot_key_timestamp"],
                    config["latest_spot_key_is_manual_submission"],
                    config["latest_spot_key_timestamp_to_update"],
                )

        metrics_config_update_output = [
            {
                "df_key_vital": "BP_Sys",
                "df_key_timestamp": "listtime",
                "latest_spot_key_vital": "BP_Sys",
                "latest_spot_key_is_manual_submission": "is_manual_submission_bp_sys",
                "latest_spot_key_timestamp_to_update": "timestamp_bp_sys",
            },
            {
                "df_key_vital": "BP_Dia",
                "df_key_timestamp": "listtime",
                "latest_spot_key_vital": "BP_Dia",
                "latest_spot_key_is_manual_submission": "is_manual_submission_bp_dia",
                "latest_spot_key_timestamp_to_update": "timestamp_bp_dia",
            },
        ]


        for config in metrics_config_update_output:
            __update_latest_spot_with_latest_input(
                combined_input_df,
                config["df_key_vital"],
                config["df_key_timestamp"],
                latest_spot,
                config["latest_spot_key_vital"],
                config["latest_spot_key_is_manual_submission"],
                config["latest_spot_key_timestamp_to_update"],
            )

        for key in latest_spot.keys():
            if isinstance(latest_spot[key], (np.int8, np.int16, np.int32, np.int64)):
                latest_spot[key] = int(latest_spot[key])  # Convert to Python int

        response["latest"] = latest_spot

    return response


def handle_spot_query(event, dateTime):
    user_id = event['params']['querystring']['id']
    auth_key = event['headers']['Authorization']
    
    stopDateTime = dateTime
    startDateTime = stopDateTime - datetime.timedelta(minutes=settings.spot_lookback_window)
    
    table = boto3.resource('dynamodb').Table(settings.table_data)
    val_replace_NaN = settings.val_replace_NaN
    list_demo_id = settings.list_demo_id

    if user_id in list_demo_id:
        response =  generate_dummy('spot')
    else:
        response = get_spot_data(
            table, 
            user_id, 
            str(startDateTime), 
            str(stopDateTime), 
            val_replace_NaN,
            auth_key
        )

    response = convert_spot_table_to_string(response)

    return response


def handle_metrics_query(event, dateTime):
    user_id = event['params']['querystring']['id']

    startDateTime = dateTime - datetime.timedelta(minutes=settings.windowsize_metrics)
    stopDateTime = dateTime

    table = boto3.resource('dynamodb').Table(settings.table_data)
    val_replace_NaN = settings.val_replace_NaN
    list_demo_id = settings.list_demo_id

    response = {}
    
    if user_id in list_demo_id:
        response_metrics =  generate_dummy('list_of_patient')
        response['metrics'] = response_metrics
        response['metrics'].update(generate_dummy('metrics'))
        response['metrics']['gateway_status'] = 1
        response['metrics']['sensor_status'] = 1
        response['metrics']['sensor_contact'] = 1

    else:
        response_metrics =  get_user_metrics(table, user_id, startDateTime, stopDateTime, val_replace_NaN)
        response['metrics'] = response_metrics



    #TODO:QH decouple plot raw signal from the retrieval of last connection time
    temp_plot = plot_raw_signal(list_demo_id, table, user_id, startDateTime, stopDateTime, val_replace_NaN)

    response['metrics']['last_connection_chest'] = temp_plot['breathing_timestamp']
    response['metrics']['last_connection_finger'] = temp_plot['pulse_timestamp']
    response['metrics']['last_connection_temperature'] = response['metrics']['last_connection_chest'] 
    response['metrics']['last_connection_activity'] = response['metrics']['last_connection_chest'] 
    


    # GET gateway and sensor status
    url_GET_patient_and_devices_info = urljoin(settings.UI_URL_REST_API_BASE, settings.UI_URL_REST_API_getPatientDevicesInfo)
    temp_gateway_status, temp_gateway_last_connection, temp_sensor_status, temp_sensor_last_connection = get_gateway_and_sensor_status(user_id, url_GET_patient_and_devices_info, settings.UI_REST_API_HEADER)
    
    

    response['metrics']['gateway_status'] = temp_gateway_status
    response['metrics']['sensor_status'] = temp_sensor_status if temp_gateway_status == 1 else val_replace_NaN
    response['metrics']['gateway_last_connection'] = temp_gateway_last_connection
    response['metrics']['sensor_last_connection'] = temp_sensor_last_connection
    response['metrics']['sensor_contact'] = response['metrics']['sensor_contact'] if response['metrics']['sensor_status'] == 1 else val_replace_NaN

    # when HR is taken from chest and no timestamp assign, assign chest timestamp
    if (response['metrics']['last_connection_finger'] == val_replace_NaN) and (response['metrics']['HR'] != val_replace_NaN):
        response['metrics']['last_connection_finger'] = response['metrics']['last_connection_chest'] 
        
    # when HR is NaN, SpO2 will be "- -''
    if (response['metrics']['HR'] == val_replace_NaN):
        response['metrics']['SpO2'] = val_replace_NaN

    return response


def handle_query_monitoring_data(event, source):
    try:

        params = event.get("params", {}).get("querystring", {})
        user_id = params.get("user_id")

        val_nan = settings.val_replace_NaN

        if not user_id:
            return {
                "error": "Missing required parameters: user_id is required."
            }

        userId = f"{user_id}#{source}"
        query_kwargs = {
            "KeyConditionExpression": Key("userId").eq(userId),
            "ScanIndexForward": False,
        }

        if source == "bp-device":
            query_kwargs["ProjectionExpression"] = "#dt, bp_sys, bp_dia"
            query_kwargs["ExpressionAttributeNames"] = {"#dt": "dateTime"}
            field_type = {"bp_sys": int, "bp_dia": int}
        else:
            query_kwargs["ProjectionExpression"] = "#dt, bp_sys, bp_dia, hr, rr, spo2, weight, blood_sugar, body_temperature"
            query_kwargs["ExpressionAttributeNames"] = {"#dt": "dateTime"}
            field_type = {"bp_sys": int, "bp_dia": int, "hr": int, "rr": int, "spo2": int, "weight": int, "blood_sugar": float, "body_temperature": float}

        table = boto3.resource("dynamodb").Table(settings.table_spot_cache)
        queryItems = []

        while True:
            queryResponse = table.query(**query_kwargs)
            queryItems.extend(queryResponse.get("Items", []))

            last_key = queryResponse.get("LastEvaluatedKey")
            if not last_key:
                break
            query_kwargs["ExclusiveStartKey"] = last_key

        df = pd.DataFrame(queryItems)
        if df.empty:
            output_response = {}
        else:
            df['dateTime'] = pd.to_datetime(df['dateTime'], errors='coerce')
            df = df.sort_values(by='dateTime', ascending=False).reset_index(drop=True)
            df['dateTime'] = df['dateTime'].dt.strftime('%Y-%m-%dT%H:%M:%S')
            df = df.astype(field_type, errors="ignore")
            df = df.fillna(val_nan).replace({None: val_nan})
            output_response = df.to_dict(orient="list")
        return output_response


    except Exception as e:
        exc_type, exc_value, exc_traceback = sys.exc_info()
        err = "\n".join(traceback.format_exception(*sys.exc_info()))
        logging.error(
            "Error occurred during bp device data fetch. error message is {}".format(
                err
            )
        )


def handle_patient_list_query_via_cache(event, dateTime, val_nan=settings.val_replace_NaN):
    """
        Handle patient list queries using cached or dummy patient data.

        This function retrieves patient vital signs, device status, and risk scores
        for a list of patients. Data is loaded either from:
        - Cached patient data (if available), or
        - Generated dummy data (if the user is in demo mode).

        The function supports multiple resolutions (`minutes`, `hourly`, `daily`),
        and builds structured response blocks for each resolution. It ensures that
        invalid or missing values are replaced with a configured NaN placeholder.

        Args:
            event (dict): Event containing query parameters:
            dateTime (str): The datetime reference used for loading cached data.
            val_nan (Any, optional): Replacement value for invalid/NaN values
                (default: settings.val_replace_NaN).

        Returns:
            dict: A structured response containing patient data organized by resolution 
                (minutes, hourly, daily). Each resolution has a list of patient entries.    
    """
    
    def map_fields(mapping, source, resolution_cache=None, default=val_nan):
        """
            Maps source data fields to target fields using a mapping dictionary.

            Handles replacement of `None`, `null`, or NaN values with a default.
            For battery-related fields, optionally prioritizes resolution cache values.

            Returns:
                dict: A dictionary with mapped and sanitized field values.
        """
        battery_fields = {"battery", "batteryChest", "batteryFinger", 
                "skinContactGen", "skinContactChest", "skinContactFinger"
            }
        return {
            target: (lambda val: default if val is None or val == "null" or pd.isna(val) else val)(
                resolution_cache.get(field, default)
                if target in battery_fields and resolution_cache is not None
                else source.get(field, default) if field else default
            )
            for target, field in mapping.items()
        }

    def build_device_block(resolution_cache):
        return {
            "sensor": map_fields(device_sensor_mapping, device_data, resolution_cache, default=val_nan),
            "gateway": map_fields(device_gateway_mapping, device_data, default=val_nan),
        }
    
    def build_data_collection_block(cache_data):
        return {
            'daily' : cache_data.get('dataCollection', {})
        }

    def latest_vital_block(cache_data, resolution):
        """
            Determine the latest valid value for each vital sign based on timestamp fields.

            For each vital in `latest_vital_mapping`, compares all possible datetime fields
            (e.g., manual, emr, sensor) and selects the value corresponding to the latest
            valid timestamp. If no valid data is found, assigns `val_nan`.
        """

        latest_vital = {}
        for vital_name, mappings in latest_vital_mapping.items():
            valid_entries = []

            for value_key, datetime_key in mappings.items():
                if isinstance(datetime_key, dict):
                    datetime_key = datetime_key.get(resolution, None)
                    if not datetime_key:
                        continue
                value = cache_data.get(value_key)
                datetime_str = cache_data.get(datetime_key)

                if not value or value == val_nan or not datetime_str:
                    continue

                try:
                    dt = datetime.datetime.strptime(datetime_str, "%Y-%m-%d %H:%M:%S")
                except Exception:
                    continue

                valid_entries.append((dt, value))

            # Pick the most recent valid entry, else assign val_nan
            latest_vital[vital_name] = (
                max(valid_entries, key=lambda x: x[0])[1] if valid_entries else val_nan
            )

        return latest_vital


    def build_minutes_block(user_id):
        return {
            "userId": user_id,
            "readings": {
                "latestVitals": latest_vital_block(cache_data.get("minutes", {}), 'minutes'),
                "sensor": map_fields(minute_mapping["sensor"], cache_data.get("minutes", {})),
                "manual": map_fields(minute_mapping["manual"], cache_data.get("minutes", {})),
                "emr": map_fields(minute_mapping["emr"], cache_data.get("minutes", {})),
                "other": map_fields(minute_mapping["other"], cache_data.get("minutes", {})),
            },
            "risk": map_fields(news_mapping, cache_data.get("minutes", {})),
            "device": build_device_block(cache_data.get("minutes", {})),
            "dataCollection": build_data_collection_block(cache_data.get('minutes', {})),
        }

    def build_hourly_or_daily_block(user_id, key):
        return {
            "userId": user_id,
            "readings": {
                "latestVitals": latest_vital_block(cache_data.get(key, {}), 'other'),
                "aggregatedVitals": map_fields(sensor_reading_mapping_hourly_daily, cache_data.get(key, {})),
            },
            "risk": map_fields(news_mapping, cache_data.get(key, {})),
            "device": build_device_block(cache_data.get(key, {})),
            "dataCollection": build_data_collection_block(cache_data.get(key, {})),
        }

    organization_id = event["params"]["querystring"]["organizationId"]
    utc_offset = event['params']['querystring']['utcOffset']
    list_of_ids = event["params"]["querystring"]["userId"]
    list_of_ids = [str(item) for item in list_of_ids.split(",") if item.isdigit()]
    val_nan = settings.val_replace_NaN
    resolution_str = event.get("params", {}).get("querystring", {}).get("resolution", "")
    resolution_list = (
            [r.strip().lower() for r in resolution_str.split(",") if r.strip()]
            or ["minutes", "hourly", "daily"]
        )

    response = {}
    dict_devices = get_devices_data_multiple(list_of_ids)
    
    sensor_reading_mapping = {
        "rr": "rr",
        "hr": "hr",
        "spo2": "spo2",
        "skinTemp": "skin_temp",
        "bodyTemp": "body_temp",
        "activity": "activity"            
    }

    sensor_reading_mapping_hourly_daily = {
        "rr": "rr",
        "hr": "hr",
        "spo2": "spo2",
        "skinTemp": "skin_temp",
        "bodyTemp": "body_temp",
        "bpSys": "bp_sys",
        "bpDia": "bp_dia",
        "activity": "activity"
        }
        
    news_mapping = {
        "ews": "news"
    }

    device_sensor_mapping = {
        "battery": "battery",
        "batteryChest": "battery_chest",
        "batteryFinger": "battery_finger",
        "sensorStatusGen": "sensor_status",
        "sensorLastConnectionChest": "sensor_chest_last_connect_time",
        "sensorStatusChest": "sensor_status_chest",
        "sensorLastConnectionFinger": "sensor_finger_last_connect_time",
        "sensorStatusFinger": "sensor_status_finger",
        "skinContactGen": "skin_contact",
        "skinContactChest": "skin_contact_chest",
        "skinContactFinger": "skin_contact_finger"
    }

    device_gateway_mapping = {
        "gatewayStatus": "gateway_status",
        "lastConnection": "last_gateway_connect"
    }

    minute_mapping = {
        "sensor": sensor_reading_mapping,
        "manual": {
            "rr": "manual_data_rr",
            "hr": "manual_data_hr",
            "SpO2": "manual_data_spo2",
            "bodyTemp": "manual_data_body_temp",
            "bpSys": "manual_data_bp_sys",
            "bpDia": "manual_data_bp_dia"
        },
        "emr": {
            "rr": "emr_rr", "hr": "emr_hr", "spo2": "emr_spo2", 
            "bodyTemp": "emr_body_temperature", "bpSys": "emr_bp_sys", 
            "bpDia": "emr_bp_dia"
        },
        "other": {
            "bpSys": "other_bp_sys",
            "bpDia": "other_bp_dia"
        }
    }
    
    latest_vital_mapping = {
        "rr": {
            "rr": {"minutes": "datetime_latest_valid_chest", "other": "datetime_rr"},
            "manual_data_rr": "datetime_manual_data_rr",
            "emr_rr": "datetime_emr_rr"
        },
        "hr": {
            "hr": {"minutes": "datetime_latest_valid_finger", "other": "datetime_hr"},
            "manual_data_hr": "datetime_manual_data_hr",
            "emr_hr": "datetime_emr_hr"
        },
        "spo2": {
            "spo2": {"minutes": "datetime_latest_valid_finger", "other": "datetime_spo2"},
            "manual_data_spo2": "datetime_manual_data_spo2",
            "emr_spo2": "datetime_emr_spo2"
        },
        "skinTemp": {
            "skin_temp": {"minutes": "datetime_latest_valid_chest", "other": "datetime_skin_temp"},
        },
        "bodyTemp": {
            "body_temp": {"minutes": None, "other": "datetime_body_temp"},
            "manual_data_body_temp": "datetime_manual_data_body_temp",
            "emr_body_temperature": "datetime_emr_body_temperature"
        },
        "activity": {
            "activity": {"minutes": "datetime_latest_valid_chest", "other": "datetime_activity"},
        },
        "bpDia": {
            "bp_dia": {"minutes": None, "other": "datetime_bp_dia"},
            "manual_data_bp_dia": "datetime_manual_data_bp_dia",
            "emr_bp_dia": "datetime_emr_bp_dia",
            "other_bp_dia": "datetime_other_bp_dia"
        },
        "bpSys": {
            "bp_sys": {"minutes": None, "other": "datetime_bp_sys"},
            "manual_data_bp_sys": "datetime_manual_data_bp_sys",
            "emr_bp_sys": "datetime_emr_bp_sys",
            "other_bp_sys": "datetime_other_bp_sys"
        }
    }

    for user_id in list_of_ids:
        if user_id in settings.list_demo_id:
            cache_data = generate_dummy('patient-list-cache')
            org_resolution = common.fetch_patient_attributes(user_id, ['patient.patientResolution.resolution'])
            org_resolution_list = [org_resolution[user_id].get('resolution', "")]
        else:
            cache_data, org_resolution_list = load_from_patient_list_cache(user_id, organization_id, resolution_list, dateTime)
        cache_data = common.convert_decimals_to_floats(cache_data)
        device_data = dict_devices[user_id]
        device_data = {k: (val_nan if v is None else v) for k, v in device_data.items()}
        is_device_data_empty = all(v == val_nan for v in device_data.values())

        for resolution in org_resolution_list:
            try:
                if (resolution not in response) and (resolution in resolution_list):
                    response[resolution] = []    
                if resolution == 'minutes':
                    response_data = build_minutes_block(user_id)
                else:
                    response_data = build_hourly_or_daily_block(user_id, resolution)           

                all_values_minus_one = common.has_only_invalid_values(response_data.get("readings", {}), val_nan)
                if ((not is_device_data_empty) or (not all_values_minus_one)) or (user_id in settings.list_demo_id): 
                    if resolution in resolution_list:
                        response[resolution].append(response_data)
            except Exception as e:
                logging.error(f"Error occure while processing data for resolution {resolution} for patient {user_id}, {e}")

    return response
