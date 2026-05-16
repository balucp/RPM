import json
import numpy as np
import pandas as pd
import datetime
import pytz
import boto3
import requests
import operator
import sys
import traceback
import time
import lib_common as common
import lib_settings as settings
import lib_query
from urllib.parse import urljoin

from requests.adapters import HTTPAdapter, Retry
from boto3.dynamodb.conditions import Key, Attr
from boto3.dynamodb.types import TypeDeserializer
from decimal import Decimal
from lib_common import check_skin_status_sequence, convert_decimals_to_floats

import logging
if len(logging.getLogger().handlers) > 0:
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)

val_nan = settings.val_replace_NaN

def roundNumber(x):
    if x%1>=0.5:
        y = np.ceil(x)
    else:
        y = np.floor(x)
    return y

def handle_update_hourly_cache(user_id: str, stop_datetime: datetime.datetime, start_datetime: datetime.datetime = None, old_item: dict = None, new_item: dict = None):
    ## get latest existing item from DB
    # the sort key for metric cache (daily cache table) is beginning of day
    logging.info(
        f"[{user_id}#handle_update_hourly_cache] Parameters: stop_datetime: {stop_datetime} start_datetime: {start_datetime} old_item: {old_item} new_item: {new_item}"
    )

    metric_cache = boto3.resource('dynamodb').Table(settings.table_metric_hourly_cache)
    metric_cache_staging = boto3.resource('dynamodb').Table(settings.table_metric_hourly_cache_staging)
    query_items = common.query_dynamodb_table(
        table=metric_cache,
        key_condition_expression=Key('userId').eq(user_id) & Key('dateTimeUpdated').eq(start_datetime.strftime('%Y-%m-%d %H:%M:%S'))
    )
    if len(query_items) > 0:
        item = query_items[0]
    else:
        item = {
            "userId": user_id,
            "dateTimeUpdated": start_datetime.strftime('%Y-%m-%d %H:%M:%S')
        }

    attr_change_induce = {
        "dateTime_chest": ["RR", "body_temperature", "skin_temperature"],
        "dateTime_finger": ["HR", "SpO2"],
        "datetime_manual_data_hr": ["HR"],
        "datetime_manual_data_rr": ["RR"],
        "datetime_manual_data_spo2": ["SpO2"],
        "datetime_manual_data_bp_sys": ["BP_Sys"],
        "datetime_manual_data_bp_dia": ["BP_Dia"],
        "datetime_manual_data_blood_sugar": ["blood_sugar"],
        "datetime_manual_data_body_temp": ["body_temperature"],
        "datetime_manual_data_weight": ["weight"],
        "datetime_other_bp_sys": ["BP_Sys"],
        "datetime_other_bp_dia": ["BP_Dia"],
        "datetime_emr_hr": ["HR"],
        "datetime_emr_rr": ["RR"],
        "datetime_emr_spo2": ["SpO2"],
        "datetime_emr_bp_sys": ["BP_Sys"],
        "datetime_emr_bp_dia": ["BP_Dia"],
        "datetime_emr_blood_sugar": ["blood_sugar"],
        "datetime_emr_body_temperature": ["body_temperature"],
        "datetime_emr_weight": ["weight"],
    }

    if not new_item or not old_item:
        attributes_to_update = ["BP_Sys", "BP_Dia", "RR", "HR", "SpO2", "body_temperature", "skin_temperature", "weight", "blood_sugar"]
    else:
        attributes_to_update = []
        for key in new_item:
            if new_item[key] != old_item.get(key, "") and key in attr_change_induce:
                attributes_to_update = attributes_to_update + attr_change_induce[key]
        # de-duplicate
        attributes_to_update = list(set(attributes_to_update))

    attributes_to_update = attributes_to_update + ['RR_DC', 'RR_TD','activity']

    medians = get_hourly_medians(
        user_id=str(user_id),
        start_date_utc_str=start_datetime.strftime('%Y-%m-%d %H:%M:%S'),
        stop_date_utc_str=stop_datetime.strftime('%Y-%m-%d %H:%M:%S'),
        attributes=attributes_to_update
    )

    if len(medians):
        item.update(medians)
        item.update({ "dateTimeUpdated": start_datetime.strftime('%Y-%m-%d %H:%M:%S') })
      
        item = {k: (v if (type(v)==str) else Decimal("{:.2f}".format(v))) for k, v in item.items()}
        metric_cache.put_item(Item=item)
        item["ttl"] = int(time.time()) + int(settings.ttl_expiry_seconds)  
        metric_cache_staging.put_item(Item=item)

    return item

def get_hourly_medians(user_id: str, start_date_utc_str: str, stop_date_utc_str: str, attributes: list):
    ### Setup:
    ### - we define the possible attributes, where they can be taken from, what is their 'key' in the source table and their expected types
    ### - we also define the table names of these source
    attribute_sources = {
        "BP_Sys": {
            "health_input": "data_bp_sys",
            "other": "bp_sys",
            "emr": "bp_sys",
            "dtype": int
        },
        "BP_Dia": {
            "health_input": "data_bp_dia",
            "other": "bp_dia",
            "emr": "bp_dia",
            "dtype": int
        },
        "RR": {
            "health_input": "data_rr",
            "data_table": "RR",
            "emr": "rr",
            "dtype": int
        },
        "HR": {
            "health_input": "data_hr",
            "data_table": "HR",
            "emr": "hr",
            "dtype": int
        },
        "SpO2": {
            "health_input": "data_spo2",
            "data_table": "SpO2",
            "emr": "spo2",
            "dtype": int
        },
        "body_temperature": {
            "health_input": "data_body_temp",
            "emr": "body_temperature",
            "dtype": float
        },
        "skin_temperature": {
            "data_table": "skin_temperature",
            "dtype": float
        },
        "weight": {
            "health_input": "data_weight",
            "emr": "weight",
            "dtype": int
        },
        "blood_sugar": {
            "health_input": "data_blood_sugar",
            "emr": "blood_sugar",
            "dtype": float
        },
        "RR_TD": {
            "data_table": "RR_TD",
            "dtype": float
        },
        "RR_DC": {
            "data_table": "RR_DC",
            "dtype": float
        },
        "activity": {
            "data_table": "activity",
            "dtype": float
        },
    }

    source_tables = {
        "health_input": {
            "table_name": settings.table_health_input_name,
            "primary_key": "user_id",
            "sort_key": "datetime"
        },
        "data_table": {
            "table_name": settings.table_data,
            "primary_key": "userId",
            "sort_key": "dateTime",
            "extra_cols": [
                "dashboardMode", "accepted_frame_spo2_ratio", "accepted_frame_spo2", "val_sd_signal_w_sqa",
                "HR", "RR", "SpO2", "sensor_onskin_status", "debug_data_length_too_short", "display_label",
                "skin_temperature", "signal_quality_status", "battery"
            ]
        },
        "other": {
            "table_name": settings.table_device_readings,
            "primary_key": "pk",
            "sort_key": "datetime"
        },
        "emr": {
            "table_name": settings.table_device_readings,
            "primary_key": "pk",
            "sort_key": "datetime"
        },
    }

    ## check if we did Setup correctly
    # all sources accounted for
    assert set(source_tables.keys()) == {sources for targets in attribute_sources for sources in attribute_sources[targets] if sources != "dtype"}, "[get_hourly_medians] sources and attribute expected sources don't match"
    # all sources have types
    assert len(attribute_sources) == sum([1 for attribute in attribute_sources if "dtype" in attribute_sources[attribute]]), "[get_hourly_medians] not all sources have types defined"
    # all sources have the required attributes defined
    assert len(source_tables) \
            == sum([1 for source in source_tables if "table_name" in source_tables[source]]) \
            == sum([1 for source in source_tables if "primary_key" in source_tables[source]]) \
            == sum([1 for source in source_tables if "sort_key" in source_tables[source]]),\
            "[get_hourly_medians] sources were not defined correctly, missing properties"

    ### Init

    for source in source_tables:
        source_tables[source]["map"] = {attribute_sources[target_key][source]: target_key
                                        for target_key in attributes
                                        if (target_key in attribute_sources) and (source in attribute_sources[target_key])}

    if (type(start_date_utc_str) != str) or (type(stop_date_utc_str) != str):
        raise ValueError("Date is not in the string format")

    ### Get items

    has_valid_other_reading = val_nan

    df_final = pd.DataFrame()
    for source, props in source_tables.items():
        filter_items = ["#SK"] + list(set(list(props["map"].keys()) + props.get("extra_cols", [])))
        key_condition_expression = Key(props["primary_key"]).eq(user_id) & Key(props["sort_key"]).between(start_date_utc_str, stop_date_utc_str)
        filter_expression = ""
        projection_expression = ("{}," * len(filter_items))[:-1].format(*filter_items)
        expression_attribute_names = {"#SK": props["sort_key"]}

        if source in ["health_input", "data_table"]:
          table = boto3.resource('dynamodb').Table(props["table_name"])
          query_items = common.query_dynamodb_table(
              table=table,
              key_condition_expression=key_condition_expression,
              filter_expression=filter_expression,
              projection_expression=projection_expression,
              expression_attribute_names=expression_attribute_names,
          )

        if source in ["other", "emr"]:
            query_items = []
            table = boto3.resource('dynamodb').Table(props["table_name"])
            for device_type in settings.other_device_types:
                pk = f'{user_id}#{device_type}'
                key_condition_expression = Key(props["primary_key"]).eq(pk) & Key(props["sort_key"]).between(start_date_utc_str, stop_date_utc_str)
                source_items = common.query_dynamodb_table(
                    table=table,
                    key_condition_expression=key_condition_expression,
                    filter_expression=filter_expression,
                    projection_expression=projection_expression,
                    expression_attribute_names=expression_attribute_names,
                )
                query_items.extend(source_items)

            if len(query_items) > 0:
                has_valid_other_reading = 1
                
        if source == "health_input":
            if len(query_items) == 0:
                has_manual_reading  = val_nan
            else:
                has_manual_reading  = 1
                has_valid_other_reading = 1

        if len(query_items) == 0:
            continue

        if source == "data_table":
            # removing bad items --> hence the required extra fields
            query_items = common.remove_bad_data(query_items)
            # filter items by signal quality status
            query_items = common.filter_data_based_on_quality_status(query_items, settings.list_quality_to_keep)

            if len(query_items) == 0:
                continue



        # convert items to df
        df_query_items = pd.DataFrame(query_items)
        # keep only those columns that we want
        for col in list(props["map"].keys()):
            if col not in df_query_items.columns: # impute missing columns with NaN
                df_query_items[col] = np.nan
        df_query_items = df_query_items[list(props["map"].keys())]
        # rename columns
        df_query_items = df_query_items.rename(columns = props["map"])

        # Convert column types
        for col in props["map"].values(): #map_col_types.items():
            df_query_items[col] = pd.to_numeric(df_query_items[col], downcast='integer' if attribute_sources[col]["dtype"] == int else 'float', errors='coerce')

            # If dtype is float, round to 1 decimal place
            if attribute_sources[col]["dtype"] == float:
                df_query_items[col] = df_query_items[col].apply(lambda x: round(x, 1))

        df_final = pd.concat([df_final, df_query_items], ignore_index=True)


    # temperatures should be rounded to 0.1 if they are updated
    df_temp = pd.DataFrame()
    if "body_temperature" in df_final:
        df_temp["body_temperature"] = df_final["body_temperature"]
    if "skin_temperature" in df_final:
        df_temp["skin_temperature"] = df_final["skin_temperature"]

    float_fields = {"body_temperature", "blood_sugar"}

    # .5 always rounds up (DataFrame and Series round function follows banker's rounding - round to closest even number)
    ret = {
        col: (val if col in float_fields else int(val + 0.5))
        for col, val in df_final.median().dropna().items()
    }
    # round the same way to 0.1 precision
    ret.update({
        col: (val if col in float_fields else int(val * 10 + 0.5) / 10)
        for col, val in df_temp.median().dropna().items()
    })

    df_final_sd = df_final.std().dropna().apply(roundNumber)
    df_final_sd.index = df_final_sd.index + "_SD"
    final_sd_dict = df_final_sd.to_dict()
    ret.update(final_sd_dict)

    df_temp_sd = df_temp.std().dropna().apply(roundNumber)
    df_temp_sd.index = df_temp_sd.index + "_SD"
    df_temp_sd_dict = df_temp_sd.to_dict()
    ret.update(df_temp_sd_dict)
    ret.update({'has_manual_reading':has_manual_reading})
    ret.update({'has_valid_other_reading':has_valid_other_reading})

    return ret

def convert_dynamodb_item(dynamodb_item):
    def convert_value(value):
        if "N" in value:
            return float(value["N"])
        elif "S" in value:
            return value["S"]
        elif "L" in value:
            return [convert_value(item) for item in value["L"]]
        elif "M" in value:
            return convert_dynamodb_item(value["M"])  # Recursive for nested maps
        elif "BOOL" in value:
            return value["BOOL"]
        elif "NULL" in value:
            return None
        else:
            return value  # Return as-is if type is unhandled

    output = {}
    for key, value in dynamodb_item.items():
        output[key] = convert_value(value)
    return output

def hourly_start_stop_timeframe(user_id, time_utc_str):
    timezone = common.get_patient_timezone(user_id)
    timezone = pytz.timezone(timezone)

    ## If we didn't get start date, default is same day 00:00:00
    ## Set start date in the patient's timezone then convert both to UTC timezone
    # stop_date = datetime.datetime.now().astimezone(timezone)
    start_date = pytz.utc.localize(datetime.datetime.strptime(time_utc_str, "%Y-%m-%d %H:%M:%S")).astimezone(timezone).replace( minute=0, second=0).astimezone(pytz.utc)
    stop_date = pytz.utc.localize(datetime.datetime.strptime(time_utc_str, "%Y-%m-%d %H:%M:%S")).astimezone(timezone).replace(minute=59, second=59).astimezone(pytz.utc)

    if (stop_date - start_date).seconds/3600 > 24:
        raise ValueError(f"Start and end times are not on the same day.")
    
    return (start_date, stop_date)

def handle_update_daily_cache(user_id: str, stop_datetime: datetime.datetime, start_datetime: datetime.datetime = None, old_item: dict = None, new_item: dict = None):

    logging.info(
        f"[{user_id}#handle_update_daily_cache] Parameters : stop_datetime: {stop_datetime} start_datetime: {start_datetime} old_item: {old_item} new_item: {new_item}"
    )
    ## get latest existing item from DB
    # the sort key for metric cache (daily cache table) is beginning of day
    metric_cache = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)
    query_items = common.query_dynamodb_table(
        table=metric_cache,
        key_condition_expression=Key('userId').eq(user_id) & Key('dateTimeUpdated').eq(start_datetime.strftime('%Y-%m-%d %H:%M:%S'))
    )
    if len(query_items) > 0:
        item = query_items[0]
    else:
        item = {
            "userId": user_id,
            "dateTimeUpdated": start_datetime.strftime('%Y-%m-%d %H:%M:%S')
        }

    attr_change_induce = {
        "dateTime_chest": ["RR", "body_temperature", "skin_temperature"],
        "dateTime_finger": ["HR", "SpO2"],
        "datetime_manual_data_hr": ["HR"],
        "datetime_manual_data_rr": ["RR"],
        "datetime_manual_data_spo2": ["SpO2"],
        "datetime_manual_data_bp_sys": ["BP_Sys"],
        "datetime_manual_data_bp_dia": ["BP_Dia"],
        "datetime_manual_data_blood_sugar": ["blood_sugar"],
        "datetime_manual_data_body_temp": ["body_temperature"],
        "datetime_manual_data_weight": ["weight"],
        "datetime_other_bp_sys": ["BP_Sys"],
        "datetime_other_bp_dia": ["BP_Dia"],
        "datetime_emr_hr": ["HR"],
        "datetime_emr_rr": ["RR"],
        "datetime_emr_spo2": ["SpO2"],
        "datetime_emr_bp_sys": ["BP_Sys"],
        "datetime_emr_bp_dia": ["BP_Dia"],
        "datetime_emr_blood_sugar": ["blood_sugar"],
        "datetime_emr_body_temperature": ["body_temperature"],
        "datetime_emr_weight": ["weight"],
    }

    # Set the patient's current UTC offset based on their organization timezone
    org_timezone = common.get_patient_timezone(user_id)
    org_tz = pytz.timezone(org_timezone)
    org_time = datetime.datetime.now(org_tz)
    offset_str = f'{org_time.strftime("%z")[0:3]}:{org_time.strftime("%z")[3:]}'
    item['datetime_local'] = start_datetime.astimezone(org_tz).strftime('%Y-%m-%d %H:%M:%S')
    item["utc_offset"] = offset_str
    if (old_item is not None) and (old_item.get('utc_offset') != offset_str):
        old_item = None  # force recalc if timezone offset has changed

    if not new_item or not old_item:
        attributes_to_update = ["BP_Sys", "BP_Dia", "RR", "HR", "SpO2", "body_temperature", "skin_temperature", "weight", "blood_sugar"]
    else:
        attributes_to_update = []
        for key in new_item:
            if new_item[key] != old_item.get(key, "") and key in attr_change_induce:
                attributes_to_update = attributes_to_update + attr_change_induce[key]
        # de-duplicate
        attributes_to_update = list(set(attributes_to_update))

    attributes_to_update = attributes_to_update + ['RR_DC', 'RR_TD','activity']

    medians = get_daily_medians(
        user_id=str(user_id),
        start_date_utc_str=start_datetime.strftime('%Y-%m-%d %H:%M:%S'),
        stop_date_utc_str=stop_datetime.strftime('%Y-%m-%d %H:%M:%S'),
        attributes=attributes_to_update
    )

    if len(medians):
        item.update(medians)
        item.update({ "dateTimeUpdated": start_datetime.strftime('%Y-%m-%d %H:%M:%S') })

        # compute EWS score (NEWS)
        if any(key in ['RR','HR','SpO2','BP_Sys','body_temperature'] for key in item) :
            try:
                input_for_ews = {
                    "rr": item.get("RR", None),
                    "hr": item.get("HR", None),
                    "spo2": item.get("SpO2", None),
                    "bp_sys": item.get("BP_Sys", None),
                    "temp": item.get("body_temperature", None),
                }
                class_ews = lib_query.EarlyWarningScore(input_for_ews)
                item["NEWS"] = class_ews.get_score("NEWS")
            except Exception as e:
                logging.warning(f"error when computing ews. error message is {e}.")
                pass
        
        # Set the patient's current UTC offset based on their organization timezone
        org_timezone = common.get_patient_timezone(user_id)
        org_tz = pytz.timezone(org_timezone)
        org_time = datetime.datetime.now(org_tz)
        offset_str = f'{org_time.strftime("%z")[0:3]}:{org_time.strftime("%z")[3:]}'
        item["utc_offset"] = offset_str

        item = {k: (v if (type(v)==str) else Decimal("{:.2f}".format(v))) for k, v in item.items()}
        metric_cache.put_item(Item=item)
        logging.info(f"[{user_id}#{start_datetime.strftime('%Y-%m-%d %H:%M:%S')}] Daily Metric Cache updated. {item}")

        if "NEWS" in item:
            try:
                # LOGIC : if a NEWS score exists updates in patient list cache for daily and minute resolutions.
                organization_data = common.fetch_patient_attributes(user_id, ['patient.organization.id'])
                organization_id = organization_data.get(user_id, {}).get('id', "")
                table_patient_list_cache = boto3.resource("dynamodb").Table(settings.table_patient_list_cache)
                table_patient_list_cache.update_item(
                        Key={"organization_id": organization_id, "sk": f'daily#{user_id}'},
                        UpdateExpression="SET news = :news",
                        ExpressionAttributeValues={":news": item.get("NEWS")},
                    )
                logging.info(f"[{organization_id}#{user_id}#daily] NEWS score updated in patient list cache")

                table_patient_list_cache.update_item(
                    Key={"organization_id": organization_id, "sk": f'minutes#{user_id}'},
                    UpdateExpression="SET news = :news",
                    ExpressionAttributeValues={":news": item.get("NEWS")},
                )
                logging.info(f"[{organization_id}#{user_id}#minutes] NEWS score updated in patient list cache")

            except Exception as e:
                logging.error(f"[{user_id}] NEWS score update in patient list cache failed for daily and minutes, {e}")

            try:
                news_value = int(item.get("NEWS"))
                datasource_to_payload_mapping = settings.datasource_to_payload_mapping
                datasource = (new_item.get("source") or "").lower()
                source = datasource_to_payload_mapping.get(datasource, "")
                payload = {
                    "data": [
                        {
                            "userId": int(user_id),
                            "source": source,
                            "latestVitals": {
                                "minutes": {"news": news_value},
                                "daily": {"news": news_value},
                            },
                        }
                    ]
                }
                mastercache_post_url = urljoin(
                    settings.UI_URL_REST_API_BASE, settings.UI_URL_REST_API_MASTER_CACHE
                )
                status_code, message = common.backend_service_post_request(mastercache_post_url, payload)
                if status_code in range(200, 300):
                    logging.info(f"[NEWS] Master Cache updated successfully for user {user_id}. {message}")
                else:
                    logging.warning(f"[NEWS] Failed to update Master Cache for user {user_id}. {message}")

            except Exception as e:
                logging.error(f"[{user_id}] NEWS score update in Master Cache failed for daily and minutes, {e}")

    return item

def get_daily_medians(user_id: str, start_date_utc_str: str, stop_date_utc_str: str, attributes: list):
    ### Setup:
    ### - we define the possible attributes, where they can be taken from, what is their 'key' in the source table and their expected types
    ### - we also define the table names of these source
    attribute_sources = {
        "BP_Sys": {
            "health_input": "data_bp_sys",
            "other": "bp_sys",
            "emr": "bp_sys",
            "dtype": int
        },
        "BP_Dia": {
            "health_input": "data_bp_dia",
            "other": "bp_dia",
            "emr": "bp_dia",
            "dtype": int
        },
        "RR": {
            "health_input": "data_rr",
            "data_table": "RR",
            "emr": "rr",
            "dtype": int
        },
        "HR": {
            "health_input": "data_hr",
            "data_table": "HR",
            "emr": "hr",
            "dtype": int
        },
        "SpO2": {
            "health_input": "data_spo2",
            "data_table": "SpO2",
            "emr": "spo2",
            "dtype": int
        },
        "body_temperature": {
            "health_input": "data_body_temp",
            "emr": "body_temperature",
            "dtype": float
        },
        "skin_temperature": {
            "data_table": "skin_temperature",
            "dtype": float
        },
        "weight": {
            "health_input": "data_weight",
            "emr": "weight",
            "dtype": int
        },
        "blood_sugar": {
            "health_input": "data_blood_sugar",
            "emr": "blood_sugar",
            "dtype": float
        },
        "RR_TD": {
            "data_table": "RR_TD",
            "dtype": float
        },
        "RR_DC": {
            "data_table": "RR_DC",
            "dtype": float
        },
        "activity": {
            "data_table": "activity",
            "dtype": float
        },
    }

    source_tables = {
        "health_input": {
            "table_name": settings.table_health_input_name,
            "primary_key": "user_id",
            "sort_key": "datetime"
        },
        "data_table": {
            "table_name": settings.table_data,
            "primary_key": "userId",
            "sort_key": "dateTime",
            "extra_cols": [
                "dashboardMode", "accepted_frame_spo2_ratio", "accepted_frame_spo2", "val_sd_signal_w_sqa",
                "HR", "RR", "SpO2", "sensor_onskin_status", "debug_data_length_too_short", "display_label",
                "skin_temperature", "signal_quality_status", "battery"
            ]
        },
        "other": {
            "table_name": settings.table_device_readings,
            "primary_key": "pk",
            "sort_key": "datetime"
        },
        "emr": {
            "table_name": settings.table_device_readings,
            "primary_key": "pk",
            "sort_key": "datetime"
        },
    }

    ## check if we did Setup correctly
    # all sources accounted for
    assert set(source_tables.keys()) == {sources for targets in attribute_sources for sources in attribute_sources[targets] if sources != "dtype"}, "[get_daily_medians] sources and attribute expected sources don't match"
    # all sources have types
    assert len(attribute_sources) == sum([1 for attribute in attribute_sources if "dtype" in attribute_sources[attribute]]), "[get_daily_medians] not all sources have types defined"
    # all sources have the required attributes defined
    assert len(source_tables) \
            == sum([1 for source in source_tables if "table_name" in source_tables[source]]) \
            == sum([1 for source in source_tables if "primary_key" in source_tables[source]]) \
            == sum([1 for source in source_tables if "sort_key" in source_tables[source]]),\
            "[get_daily_medians] sources were not defined correctly, missing properties"

    ### Init

    for source in source_tables:
        source_tables[source]["map"] = {attribute_sources[target_key][source]: target_key
                                        for target_key in attributes
                                        if (target_key in attribute_sources) and (source in attribute_sources[target_key])}

    if (type(start_date_utc_str) != str) or (type(stop_date_utc_str) != str):
        raise ValueError("Date is not in the string format")

    has_valid_other_reading  = val_nan

    ### Get items
    df_final = pd.DataFrame()
    for source, props in source_tables.items():
        filter_items = ["#SK"] + list(set(list(props["map"].keys()) + props.get("extra_cols", [])))
        key_condition_expression = Key(props["primary_key"]).eq(user_id) & Key(props["sort_key"]).between(start_date_utc_str, stop_date_utc_str)
        filter_expression = ""
        projection_expression = ("{}," * len(filter_items))[:-1].format(*filter_items)
        expression_attribute_names = {"#SK": props["sort_key"]}

        if source in ["health_input", "data_table"]:
            table = boto3.resource('dynamodb').Table(props["table_name"])
            query_items = common.query_dynamodb_table(
                  table=table,
                  key_condition_expression=key_condition_expression,
                  filter_expression=filter_expression,
                  projection_expression=projection_expression,
                  expression_attribute_names=expression_attribute_names,
            )

        if source in ["other", "emr"]:
            query_items = []
            table = boto3.resource('dynamodb').Table(props["table_name"])
            for device_type in settings.other_device_types:
                pk = f'{user_id}#{device_type}'
                key_condition_expression = Key(props["primary_key"]).eq(pk) & Key(props["sort_key"]).between(start_date_utc_str, stop_date_utc_str)
                source_items = common.query_dynamodb_table(
                    table=table,
                    key_condition_expression=key_condition_expression,
                    filter_expression=filter_expression,
                    projection_expression=projection_expression,
                    expression_attribute_names=expression_attribute_names,
                )
                query_items.extend(source_items)

            if len(query_items) > 0:
                has_valid_other_reading = 1

        if source == "health_input":
            if len(query_items) == 0:
                has_manual_reading  = val_nan
            else:
                has_manual_reading  = 1
                has_valid_other_reading = 1

        if len(query_items) == 0:
            continue

        if source == "data_table":
            # removing bad items --> hence the required extra fields
            query_items = common.remove_bad_data(query_items)
            # filter items by signal quality status
            query_items = common.filter_data_based_on_quality_status(query_items, settings.list_quality_to_keep)

            if len(query_items) == 0:
                continue

        # convert items to df
        df_query_items = pd.DataFrame(query_items)
        # keep only those columns that we want
        for col in list(props["map"].keys()):
            if col not in df_query_items.columns: # impute missing columns with NaN
                df_query_items[col] = np.nan
        df_query_items = df_query_items[list(props["map"].keys())]
        # rename columns
        df_query_items = df_query_items.rename(columns = props["map"])

        # Convert column types
        for col in props["map"].values(): #map_col_types.items():
            df_query_items[col] = pd.to_numeric(df_query_items[col], downcast='integer' if attribute_sources[col]["dtype"] == int else 'float', errors='coerce')

            # If dtype is float, round to 1 decimal place
            if attribute_sources[col]["dtype"] == float:
                df_query_items[col] = df_query_items[col].apply(lambda x: round(x, 1))

        df_final = pd.concat([df_final, df_query_items], ignore_index=True)

    # temperatures should be rounded to 0.1 if they are updated
    df_temp = pd.DataFrame()
    if "body_temperature" in df_final:
        df_temp["body_temperature"] = df_final["body_temperature"]
    if "skin_temperature" in df_final:
        df_temp["skin_temperature"] = df_final["skin_temperature"]

    float_fields = {"body_temperature", "blood_sugar"}
    # .5 always rounds up (DataFrame and Series round function follows banker's rounding - round to closest even number)
    ret = {
        col: (val if col in float_fields else int(val + 0.5))
        for col, val in df_final.median().dropna().items()
    }
    # round the same way to 0.1 precision
    ret.update({
        col: (val if col in float_fields else int(val * 10 + 0.5) / 10)
        for col, val in df_temp.median().dropna().items()
    })

    df_final_sd = df_final.std().dropna().apply(roundNumber)
    df_final_sd.index = df_final_sd.index + "_SD"
    final_sd_dict = df_final_sd.to_dict()
    ret.update(final_sd_dict)

    df_temp_sd = df_temp.std().dropna().apply(roundNumber)
    df_temp_sd.index = df_temp_sd.index + "_SD"
    df_temp_sd_dict = df_temp_sd.to_dict()
    ret.update(df_temp_sd_dict)

    ret.update({'has_manual_reading':has_manual_reading})
    ret.update({'has_valid_other_reading':has_valid_other_reading})


    return ret

def daily_start_stop_timeframe(user_id, time_utc_str):
    timezone = common.get_patient_timezone(user_id)
    timezone = pytz.timezone(timezone)

    ## If we didn't get start date, default is same day 00:00:00
    ## Set start date in the patient's timezone then convert both to UTC timezone
    # stop_date = datetime.datetime.now().astimezone(timezone)
    start_date = pytz.utc.localize(datetime.datetime.strptime(time_utc_str, "%Y-%m-%d %H:%M:%S")).astimezone(timezone).replace(hour=0, minute=0, second=0).astimezone(pytz.utc)
    stop_date = pytz.utc.localize(datetime.datetime.strptime(time_utc_str, "%Y-%m-%d %H:%M:%S")).astimezone(timezone).replace(hour=23, minute=59, second=59).astimezone(pytz.utc)

    if (stop_date - start_date).seconds/3600 > 24:
        raise ValueError(f"Start and end times are not on the same day.")
    
    return (start_date, stop_date)


def dynamodb_json_to_normal(dynamo_json):
    deserializer = TypeDeserializer()
    return {k: deserializer.deserialize(v) for k, v in dynamo_json.items()}


def update_patient_list_cache(item,minute_cache_record,resolution):

    try:
        if resolution == 'minutes':
            item = dynamodb_json_to_normal(item)

        PATIENT_DETAILS_GET_URL = urljoin(
            settings.UI_URL_REST_API_BASE, settings.UI_URL_REST_API_getPatientDetails
        )
        HEADERS = {
            "accept": "*/*",
            "server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"],
            "Content-Type": "application/json",
        }
        user_id = item['userId']
        url = f"{PATIENT_DETAILS_GET_URL}?patientIds={user_id}"

        # Initialize a reusable HTTP session with retry capability.
        # Retry up to `settings.max_retry` times with exponential backoff (`settings.retry_delay_seconds`)
        # for transient server errors defined in `settings.status_forcelist` (e.g., 502, 503, 504, 429)
        # on safe GET requests. Each request will timeout after `settings.max_timeout` seconds.
        session = requests.Session()
        retries = Retry(
            total=settings.max_retry,
            backoff_factor=settings.retry_delay_seconds,
            status_forcelist=settings.status_forcelist,
            allowed_methods=["GET"],
            raise_on_status=False
        )

        adapter = HTTPAdapter(max_retries=retries)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        response = session.get(url, headers=HEADERS, timeout=settings.max_timeout)

        if response.status_code == 200:

            table_patient_list_cache = boto3.resource("dynamodb").Table(settings.table_patient_list_cache)

            patient_details = response.json()
            organization_id = patient_details[0]["patient"]["organization"]["id"]
            organization_resolution = patient_details[0].get("patient", {}).get("patientResolution", {}).get("resolution")

            cache_dict = {}

            key_dict = {"organization_id": organization_id, "sk": f'{resolution}#{user_id}'}

            if resolution == 'minutes':

                caching_fields_mappin_dict = {
                'HR' : 'hr',
                'RR' : 'rr',
                'SpO2' : 'spo2',
                'skinTemp' : 'skin_temp',
                'dateTime_latest_valid_chest' : 'datetime_latest_valid_chest',
                'dateTime_latest_valid_finger' : 'datetime_latest_valid_finger',
                'manual_data_hr' : 'manual_data_hr',
                'manual_data_rr' : 'manual_data_rr',
                'manual_data_spo2' : 'manual_data_spo2',
                'manual_data_weight' : 'manual_data_weight',
                'manual_data_blood_sugar' : 'manual_data_blood_sugar',
                'manual_data_body_temp' : 'manual_data_body_temp',
                'manual_data_bp_dia' : 'manual_data_bp_dia',
                'manual_data_bp_sys' : 'manual_data_bp_sys',
                'datetime_manual_data_blood_sugar' : 'datetime_manual_data_blood_sugar',
                'datetime_manual_data_body_temp' : 'datetime_manual_data_body_temp',
                'datetime_manual_data_bp_dia' : 'datetime_manual_data_bp_dia',
                'datetime_manual_data_bp_sys' : 'datetime_manual_data_bp_sys',
                'datetime_manual_data_hr' : 'datetime_manual_data_hr',
                'datetime_manual_data_rr' : 'datetime_manual_data_rr',
                'datetime_manual_data_spo2' : 'datetime_manual_data_spo2',
                'datetime_manual_data_weight' : 'datetime_manual_data_weight',
                'datetime_manual_data_bp_dia' : 'datetime_manual_data_bp_dia',
                'datetime_manual_data_bp_sys' : 'datetime_manual_data_bp_sys',
                'other_bp_dia' : 'other_bp_dia',
                'other_bp_sys' : 'other_bp_sys',
                'datetime_other_bp_dia' : 'datetime_other_bp_dia',
                'datetime_other_bp_sys' : 'datetime_other_bp_sys',
                'activity' : 'activity',
                'emr_blood_sugar' : 'emr_blood_sugar',
                'emr_body_temperature' : 'emr_body_temperature',
                'emr_weight' : 'emr_weight',
                'emr_hr' : 'emr_hr',
                'emr_rr' : 'emr_rr',
                'emr_spo2' : 'emr_spo2',
                'emr_bp_dia' : 'emr_bp_dia',
                'emr_bp_sys' : 'emr_bp_sys',
                'datetime_emr_blood_sugar' : 'datetime_emr_blood_sugar',
                'datetime_emr_body_temperature' : 'datetime_emr_body_temperature',
                'datetime_emr_bp_dia' : 'datetime_emr_bp_dia',
                'datetime_emr_bp_sys' : 'datetime_emr_bp_sys',
                'datetime_emr_hr' : 'datetime_emr_hr',
                'datetime_emr_rr' : 'datetime_emr_rr',
                'datetime_emr_spo2' : 'datetime_emr_spo2',
                'datetime_emr_weight' : 'datetime_emr_weight'
                }

                for key,val in caching_fields_mappin_dict.items():
                    if key in item:
                        cache_dict[val] = item[key]
                    else:
                        cache_dict[val] = None

            if resolution in  ['daily', 'hourly']:

                caching_fields_mappin_dict = {
                'HR' : 'hr',
                'RR' : 'rr',
                'SpO2' : 'spo2',
                'skin_temperature' : 'skin_temp',
                'body_temperature' : 'body_temp',
                'BP_Dia' : 'bp_dia',
                'BP_Sys' : 'bp_sys',
                'activity' : 'activity'
                }  

                for key,val in caching_fields_mappin_dict.items():
                    if key in item:
                        cache_dict[val] = item[key]

                        if key not in ['listdate']:
                            cache_dict[f'datetime_{val}'] = item['dateTimeUpdated']
                            
            cache_dict["user_id"] = user_id
            cache_dict["resolution"] = resolution
            cache_dict["organization_resolution"] = organization_resolution

            if 'battery' in minute_cache_record:
                cache_dict['battery'] = Decimal(minute_cache_record['battery'])
            if 'battery_chest' in minute_cache_record:
                cache_dict['battery_chest'] = Decimal(minute_cache_record['battery_chest'])
            if 'battery_finger' in minute_cache_record:
                cache_dict['battery_finger'] = Decimal(minute_cache_record['battery_finger'])
            if 'skin_contact_data' in minute_cache_record:
                skin_contact_data = common.convert_floats_to_decimals(minute_cache_record['skin_contact_data'])
                cache_dict['skin_contact_data'] = skin_contact_data
            if 'latest_skin_contact' in minute_cache_record:
                latest_skin_contact = common.convert_floats_to_decimals(minute_cache_record['latest_skin_contact'])
                cache_dict['latest_skin_contact'] = latest_skin_contact
            if 'display_label' in minute_cache_record:
                cache_dict['display_label'] = Decimal(minute_cache_record['display_label'])

            response = table_patient_list_cache.get_item(Key=key_dict)
            
            data_sync = []
            if 'Item' in response:  # Entry exists, update it
                update_expressions = []
                expression_values = {}
                primary_keys = set(key_dict.keys())
                response_item = response.get("Item", {})
                data_sync = response_item.get("data_sync", [])
                
                for attr, value in cache_dict.items():
                    if value is not None and attr not in primary_keys:
                        update_expressions.append(f"{attr} = :{attr}")
                        expression_values[f":{attr}"] = value
                
                if not update_expressions:
                    return
                
                update_expression = "SET " + ", ".join(update_expressions)
                table_patient_list_cache.update_item(
                    Key=key_dict,
                    UpdateExpression=update_expression,
                    ExpressionAttributeValues=expression_values
                )
            else:  # Entry does not exist, create it
                new_item = {**key_dict, **cache_dict}
                table_patient_list_cache.put_item(Item=new_item)
            
            # Update Backend Server using endpoint
            manual_data_mapping = {
                'manual_data_hr' : 'hr',
                'manual_data_rr' : 'rr',
                'manual_data_spo2' : 'spo2',
                'manual_data_bp_dia' : 'bp_dia',
                'manual_data_bp_sys' : 'bp_sys',
                'manual_data_body_temp' : 'body_temp',
                'manual_data_weight' : 'weight',
                'manual_data_blood_sugar' : 'blood_sugar',
                'datetime_manual_data_hr' : 'datetime_hr',
                'datetime_manual_data_rr' : 'datetime_rr',
                'datetime_manual_data_spo2' : 'datetime_spo2',
                'datetime_manual_data_bp_dia' : 'datetime_bp_dia',
                'datetime_manual_data_bp_sys' : 'datetime_bp_sys',
                'datetime_manual_data_body_temp' : 'datetime_body_temp',
                'datetime_manual_data_weight' : 'datetime_weight',
                'datetime_manual_data_blood_sugar' : 'datetime_blood_sugar',
            }

            emr_data_mapping = {
                'emr_hr' : 'hr',
                'emr_rr' : 'rr',
                'emr_spo2' : 'spo2',
                'emr_bp_dia' : 'bp_dia',
                'emr_bp_sys' : 'bp_sys',
                'emr_body_temperature' : 'body_temp',
                'emr_weight' : 'weight',
                'emr_blood_sugar' : 'blood_sugar',
                'datetime_emr_hr' : 'datetime_hr',
                'datetime_emr_rr' : 'datetime_rr',
                'datetime_emr_spo2' : 'datetime_spo2',
                'datetime_emr_bp_dia' : 'datetime_bp_dia',
                'datetime_emr_bp_sys' : 'datetime_bp_sys',
                'datetime_emr_body_temperature' : 'datetime_body_temp',
                'datetime_emr_weight' : 'datetime_weight',
                'datetime_emr_blood_sugar' : 'datetime_blood_sugar',
            }

            other_data_mapping = {
                'other_bp_dia' : 'bp_dia',
                'other_bp_sys' : 'bp_sys',
                'datetime_other_bp_dia' : 'datetime_bp_dia',
                'datetime_other_bp_sys' : 'datetime_bp_sys',
            }

            sensor_data_mapping_minute = {
                'HR' : 'hr',
                'RR' : 'rr',
                'SpO2' : 'spo2',
                'skinTemp' : 'skin_temp',
                'dateTime_latest_valid_chest' : 'datetime_latest_valid_chest',
                'dateTime_latest_valid_finger' : 'datetime_latest_valid_finger',
                'activity' : 'activity',
            }

            sensor_data_mapping = {
                'HR' : 'hr',
                'RR' : 'rr',
                'SpO2' : 'spo2',
                'skin_temperature' : 'skin_temp',
                'body_temperature' : 'body_temp',
                'BP_Dia' : 'bp_dia',
                'BP_Sys' : 'bp_sys',
                'activity' : 'activity',
            }  

            datasource_mapping = {
                "sensor" : sensor_data_mapping_minute,
                "mhi" : manual_data_mapping,
                "emr" : emr_data_mapping,
                "other" : other_data_mapping,
            }

            datasource_to_payload_mapping = {
                "sensor" : "device",
                "mhi" : "manual",
                "emr" : "emr",
                "other" : "bp",
            }

            is_minute = (resolution == "minutes")
            is_hourly_daily = resolution in ("daily", "hourly")
            master_cache_dict = {}
            user_id = item['userId']
            if is_minute:
                datasource = (item.get("source") or "").lower()
            else:
                datasource = (minute_cache_record.get("source") or "").lower()
            if is_minute:
                caching_fields_mapping_dict = datasource_mapping.get(datasource, {})
            else:
                caching_fields_mapping_dict = sensor_data_mapping

            for key, val in caching_fields_mapping_dict.items():
                if key in item:
                    master_cache_dict[val] = item[key]
                    if is_hourly_daily and key != "listdate":
                        master_cache_dict[f"datetime_{val}"] = item.get("dateTimeUpdated")
                else:
                    if is_minute:
                        master_cache_dict[val] = None

            request_data = {}
            request_data["userId"] = int(user_id)
            request_data["source"] = datasource_to_payload_mapping.get(datasource, "")
            request_data.setdefault("latestVitals", {})
            if "NEWS" in item:
                master_cache_dict["news"] = item["NEWS"]
            request_data["latestVitals"][resolution] = master_cache_dict
            sensor_data = {}
            if 'battery' in minute_cache_record:
                sensor_data['battery'] = minute_cache_record['battery']
            if 'battery_chest' in minute_cache_record:
                sensor_data['batteryChest'] = minute_cache_record['battery_chest']
            if 'battery_finger' in minute_cache_record:
                sensor_data['batteryFinger'] = minute_cache_record['battery_finger']
            if 'skin_contact_data' in minute_cache_record:
                skin_contact_data = common.convert_floats_to_decimals(minute_cache_record['skin_contact_data'])
                skin_contact_dict = {}
                try:
                    if skin_contact_data:
                        skin_contact_data.sort(key=lambda x: datetime.datetime.strptime(x['dateTime'], "%Y-%m-%d %H:%M:%S"), reverse=False)
                        latest_entries = skin_contact_data[-4:]
                        on_skin = check_skin_status_sequence(latest_entries, 4)

                        # inclusive of minute and daily calculation
                        skin_contact_dict["skin_contact"] = (
                            "Bad" if on_skin == 0 or on_skin == None else "Good"
                        )

                        hr_list = [d for d in skin_contact_data if d.get("dashboardMode") == "HR"]
                        rr_list = [d for d in skin_contact_data if d.get("dashboardMode") == "RR"]

                        if rr_list:
                            on_skin_rr = check_skin_status_sequence(rr_list, len(rr_list))
                            skin_contact_dict["skin_contact_chest"] = (
                                None
                                if on_skin_rr == val_nan
                                else "Bad" if on_skin_rr == 0 else "Good"
                            )
                        else:
                            skin_contact_dict["skin_contact_chest"] = None

                        if hr_list:
                            on_skin_hr = check_skin_status_sequence(hr_list, len(hr_list))
                            skin_contact_dict["skin_contact_finger"] = (
                                None
                                if on_skin_hr == val_nan
                                else "Bad" if on_skin_hr == 0 else "Good"
                            )
                        else:
                            skin_contact_dict["skin_contact_finger"] = None
                    else:
                        skin_contact_dict["skin_contact"] = None
                        skin_contact_dict["skin_contact_chest"] = None
                        skin_contact_dict["skin_contact_finger"] = None
                except Exception as e:
                    logging.error(f"Error while processing skin_contact_data for entry, Error {e}")
                    skin_contact_dict["skin_contact"] = None
                    skin_contact_dict["skin_contact_chest"] = None
                    skin_contact_dict["skin_contact_finger"] = None
                sensor_data.update(skin_contact_dict)
            if data_sync:
                data_collection = {
                    "timestamp": [d.get("timestamp") for d in data_sync],
                    "amountDataInHrsChest": [float(d.get("amount_data_in_hrs_chest", 0)) for d in data_sync],
                    "amountDataInHrsFinger": [float(d.get("amount_data_in_hrs_finger", 0)) for d in data_sync],
                }
                request_data['data_collection'] = data_collection

            mastercache_post_url = urljoin(
                settings.UI_URL_REST_API_BASE, settings.UI_URL_REST_API_MASTER_CACHE
            )
            HEADERS = {
                "accept": "*/*",
                "server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"],
                "Content-Type": "application/json",
            }
            output = convert_decimals_to_floats(request_data)
            payload = {"data":[output]}
            # Initialize a reusable HTTP session with retry capability.
            # Retry up to `settings.max_retry` times with exponential backoff (`settings.retry_delay_seconds`)
            # for transient server errors defined in `settings.status_forcelist` (e.g., 502, 503, 504, 429)
            # on safe GET requests. Each request will timeout after `settings.max_timeout` seconds.
            session = requests.Session()
            retries = Retry(
                total = settings.max_retry,
                backoff_factor = settings.retry_delay_seconds,
                status_forcelist = settings.status_forcelist,
                allowed_methods = ["POST"],
                raise_on_status = False
            )

            adapter = HTTPAdapter(max_retries=retries)
            session.mount("http://", adapter)
            session.mount("https://", adapter)
            mastercache_response = session.post(mastercache_post_url, headers=HEADERS, json=payload, timeout=settings.max_timeout)
            logging.info(f"Sending payload to Master Cache API {mastercache_post_url} for patient {user_id} at resolution {resolution}. Payload: {payload}")
            if mastercache_response.status_code == 201:
                logging.info(
                    f"Master cache post success API {mastercache_post_url} for patient {user_id} at resolution {resolution}."
                )
            else:
                logging.error(
                    f"Master cache post FAILED API {mastercache_post_url} for patient {user_id} at resolution {resolution}."
                    f"Status: {mastercache_response.status_code}, Response: {mastercache_response.text}"
                )
        else:
            logging.error(f"Backend API {url} failed. Status code is {response.status_code}")

    except Exception as e:
        exc_type, exc_value, exc_traceback = sys.exc_info()
        err = "\n".join(traceback.format_exception(*sys.exc_info()))
        logging.error(f"Error in update_patient_list_cache(). error message is {err}")


def update_master_cache(minute_response, hourly_response, daily_response, minute_cache_record):
    """
        Update the Master Cache with the latest vitals for a user
        at three resolutions: minutes, hourly, and daily.
    """

    def has_good_skin(skin_contact_list, key='sensor_onskin_status'):
        return any(int(item.get(key, -1)) == 1 for item in skin_contact_list)

    logging.info(
        "update_master_cache() called with payloads "
        f"minute_response : {minute_response}"
        f"hourly_response : {hourly_response}"
        f"daily_response : {daily_response}"
        f"minute_cache_record : {minute_cache_record}"
    )

    manual_data_mapping = {
        'manual_data_hr' : 'hr',
        'manual_data_rr' : 'rr',
        'manual_data_spo2' : 'spo2',
        'manual_data_bp_dia' : 'bp_dia',
        'manual_data_bp_sys' : 'bp_sys',
        'manual_data_body_temp' : 'body_temp',
        'manual_data_weight' : 'weight',
        'manual_data_blood_sugar' : 'blood_sugar',
        'datetime_manual_data_hr' : 'datetime_hr',
        'datetime_manual_data_rr' : 'datetime_rr',
        'datetime_manual_data_spo2' : 'datetime_spo2',
        'datetime_manual_data_bp_dia' : 'datetime_bp_dia',
        'datetime_manual_data_bp_sys' : 'datetime_bp_sys',
        'datetime_manual_data_body_temp' : 'datetime_body_temp',
        'datetime_manual_data_weight' : 'datetime_weight',
        'datetime_manual_data_blood_sugar' : 'datetime_blood_sugar',
    }

    emr_data_mapping = {
        'emr_hr' : 'hr',
        'emr_rr' : 'rr',
        'emr_spo2' : 'spo2',
        'emr_bp_dia' : 'bp_dia',
        'emr_bp_sys' : 'bp_sys',
        'emr_body_temperature' : 'body_temp',
        'emr_weight' : 'weight',
        'emr_blood_sugar' : 'blood_sugar',
        'datetime_emr_hr' : 'datetime_hr',
        'datetime_emr_rr' : 'datetime_rr',
        'datetime_emr_spo2' : 'datetime_spo2',
        'datetime_emr_bp_dia' : 'datetime_bp_dia',
        'datetime_emr_bp_sys' : 'datetime_bp_sys',
        'datetime_emr_body_temperature' : 'datetime_body_temp',
        'datetime_emr_weight' : 'datetime_weight',
        'datetime_emr_blood_sugar' : 'datetime_blood_sugar',
    }

    other_data_mapping = {
        'other_bp_dia' : 'bp_dia',
        'other_bp_sys' : 'bp_sys',
        'datetime_other_bp_dia' : 'datetime_bp_dia',
        'datetime_other_bp_sys' : 'datetime_bp_sys',
    }

    sensor_data_mapping_minute = {
        'HR' : 'hr',
        'RR' : 'rr',
        'SpO2' : 'spo2',
        'skinTemp' : 'skin_temp',
        'dateTime_latest_valid_chest' : 'datetime_latest_valid_chest',
        'dateTime_latest_valid_finger' : 'datetime_latest_valid_finger',
        'activity' : 'activity',
    }

    sensor_data_mapping = {
        'HR' : 'hr',
        'RR' : 'rr',
        'SpO2' : 'spo2',
        'skin_temperature' : 'skin_temp',
        'body_temperature' : 'body_temp',
        'BP_Dia' : 'bp_dia',
        'BP_Sys' : 'bp_sys',
        'activity' : 'activity',
    }  

    vital_fields_to_convert = ['hr', 'rr', 'spo2', 'skin_temp', 'body_temp', 'bp_dia', 'bp_sys', 'activity', 'weight', 'blood_sugar']
    datasource_mapping = {
        "sensor" : sensor_data_mapping_minute,
        "mhi" : manual_data_mapping,
        "emr" : emr_data_mapping,
        "other" : other_data_mapping,
    }

    datasource_to_payload_mapping = settings.datasource_to_payload_mapping
    resolution_list = ['minutes','hourly','daily']
    minute_vital_keys = ['HR', 'RR', 'SpO2', 'skinTemp', 'activity']
    responses = [minute_response, hourly_response, daily_response]
    latestvital_dict = {
        "userId": None,
        "source": None,
        "latestVitals": {}
    }
    for resolution, item in zip(resolution_list, responses):
        try:
            is_minute = (resolution == "minutes")
            is_hourly_daily = resolution in ("daily", "hourly")

            if is_minute:
                item = dynamodb_json_to_normal(item)

            user_id = int(item['userId'])
            if latestvital_dict["userId"] is None:
                latestvital_dict["userId"] = user_id

            if is_minute:
                datasource = (item.get("source") or "").lower()
                latestvital_dict["source"] = datasource_to_payload_mapping.get(datasource, "")
                caching_fields_mapping_dict = datasource_mapping.get(datasource, {})
            else:
                datasource = (minute_cache_record.get("source") or "").lower()
                caching_fields_mapping_dict = sensor_data_mapping

            master_cache_dict = {}
            for key, val in caching_fields_mapping_dict.items():
                if key in item:
                    master_cache_dict[val] = float(item[key]) if val in vital_fields_to_convert else item[key]
                    if is_hourly_daily and key != "listdate":
                        master_cache_dict[f"datetime_{val}"] = item.get("dateTimeUpdated")
                else:
                    if is_minute:
                        master_cache_dict[val] = None
                if is_minute and key in minute_vital_keys:
                    if key in ['RR', 'skinTemp', 'activity']:
                        master_cache_dict[f"datetime_{val}"] = item.get("dateTime_latest_valid_chest")
                    if key in ['HR', 'SpO2']:
                        master_cache_dict[f"datetime_{val}"] = item.get("dateTime_latest_valid_finger")
            latestvital_dict["latestVitals"][resolution] = master_cache_dict
        except Exception as e:
            logging.error(f"Error while processing latestvital_dict for user {user_id}, source {datasource}, resolution {resolution}, Error: {e}")

    sensor_data = {}
    if 'battery' in minute_cache_record:
        sensor_data['battery'] = minute_cache_record['battery']
    if 'battery_chest' in minute_cache_record:
        sensor_data['batteryChest'] = minute_cache_record['battery_chest']
    if 'battery_finger' in minute_cache_record:
        sensor_data['batteryFinger'] = minute_cache_record['battery_finger']

    skin_contact_dict = {}     
    if 'latest_skin_contact' in minute_cache_record:
        skin_contact_data = common.convert_floats_to_decimals(minute_cache_record['latest_skin_contact'])
        hr_list = [d for d in skin_contact_data if d.get("dashboardMode") == "HR"]
        rr_list = [d for d in skin_contact_data if d.get("dashboardMode") == "RR"]
        has_hr_on_skin = has_good_skin(hr_list)
        has_rr_on_skin = has_good_skin(rr_list)
        skin_contact_dict["skinContactFinger"] = "Good" if has_hr_on_skin else "Bad"
        skin_contact_dict["skinContactChest"] = "Good" if has_rr_on_skin else "Bad"
        skin_contact_dict["skinContactGen"] = ("Good" if (has_hr_on_skin or has_rr_on_skin) else "Bad")
    else:
        skin_contact_dict["skinContactGen"] = "Unknown"
        skin_contact_dict["skinContactChest"] = "Unknown"
        skin_contact_dict["skinContactFinger"] = "Unknown"
    if skin_contact_dict:
        sensor_data.update(skin_contact_dict)
    latestvital_dict.setdefault("sensorData", {})
    latestvital_dict["sensorData"] = sensor_data

    mastercache_post_url = urljoin(
        settings.UI_URL_REST_API_BASE, settings.UI_URL_REST_API_MASTER_CACHE
    )
    output = convert_decimals_to_floats(latestvital_dict)
    payload = {"data":[output]}
    status_code, message = common.backend_service_post_request(mastercache_post_url, payload)
    logging.info(f"Sending payload to Master Cache API {mastercache_post_url} for patient {user_id}. Payload: {payload}")
    if status_code in range(200, 300):
        logging.info(f"Master cache post success API {mastercache_post_url} for patient {user_id}.")
    else:
        logging.error(
            f"Master cache post FAILED API {mastercache_post_url} for patient {user_id}."
            f"Status: {status_code}, Response: {message}"
        )
