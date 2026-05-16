import boto3
import requests
from datetime import datetime, timedelta, timezone
import pandas as pd
import math
import numpy as np
import logging
import json
from urllib.parse import unquote
from boto3.dynamodb.conditions import Key
import os

import lib_settings as settings
import lib_common as common

import lib_query
from urllib.parse import urljoin
import sys
import traceback

""" Logging """
logger = logging.getLogger()
# # logger.setLevel(logging.INFO)

if len(logging.getLogger().handlers) > 0:
    # The Lambda environment pre-configures a handler logging to stderr. If a handler is already configured,
    # `.basicConfig` does not execute. Thus we set the level directly.
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)

HEADERS = {
    "accept": "*/*",
    "server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"],
    "Content-Type": "application/json",
}

fe_2_be_map = {
    'RR': 'RR',
    'HR': 'HR',
    'Spo2': 'SpO2',
    'tidal depth': 'RR_TD',
    'dutyCycle': 'RR_DC',
    'bodyTemp': 'body_temperature',
    'skinTemp': 'skin_temperature',
    'activity': 'activity',
    'skinContact': 'sensor_onskin_status',
    'ews': 'ews',
    'flag': 'flag',
    'wellness_stress': 'wellness_stress',
    'sleep_duration_seconds': 'sleep_duration_seconds',
    'sensor_onskin_status': 'sensor_onskin_status',
    'signal_quality_status': 'signal_quality_status',
}

desired_2_cond_attr_map = {
    'RR': 'RR', 
    'HR': 'HR', 
    'SpO2': 'HR', 
    'RR_TD': 'RR', 
    'RR_DC': 'RR', 
    'body_temperature': 'RR', 
    'skin_temperature': 'RR', 
    'activity': None, 
    'sensor_onskin_status': None, 
    'ews': None,
    'flag': None,
    'wellness_stress': None,
    'sleep_duration_seconds': None,
    'sensor_onskin_status': 'sensor_onskin_status',
    'signal_quality_status': 'signal_quality_status'
}

mhi_fe_2_be_field_mapping = {
    'HR_manual': 'data_hr',
    'RR_manual': 'data_rr',
    'Spo2_manual': 'data_spo2',
    'body_temperature_manual': 'data_body_temp',
    'blood_sugar': 'data_blood_sugar',
    'BP_diastolic_manual': 'data_bp_dia',
    'BP_systolic_manual': 'data_bp_sys',
    'weight': 'data_weight',
  
}

mhi_be_to_fe_mapping = {
    'datetime': 'dateTime',
    'data_hr': 'HR (Manual)',
    'data_rr': 'RR (Manual)',
    'data_spo2': 'SpO2 (Manual)',
    'data_body_temp': 'Body Temperature (Manual)',
    'data_blood_sugar': 'Blood Sugar',
    'data_bp_dia': 'BP Diastolic (Manual)',
    'data_bp_sys': 'BP Systolic (Manual)',
    'data_weight': 'Weight',
}

bp_fe_2_be_field_mapping = {
    'BP_diastolic': 'bp_dia',
    'BP_systolic': 'bp_sys',
  
}

bp_be_to_fe_mapping = {
    'datetime': 'dateTime',
    'bp_dia': 'BP Diastolic',
    'bp_sys': 'BP Systolic',
}

cache_be_to_fe_mapping = {
    'dateTimeUpdated': 'dateTime',
    'listdate': 'dateTime',
    'listtime': 'dateTime',
    'RR': 'RR',
    'HR': 'HR',
    'SpO2': 'SpO2',
    'skin_temperature': 'skin_temperature',
    'EWS': 'ews',
    'activity': 'activity',
    'RR_TD': 'RR_TD',
    'RR_DC': 'RR_DC',
    'BP_Dia': 'BP Diastolic',
    'BP_Sys': 'BP Systolic'
        }

cache_columns = {
    'RR': 'RR',
    'HR': 'HR',
    'Spo2': 'SpO2',
    'tidal depth': 'RR_TD',
    'dutyCycle': 'RR_DC',
    'bodyTemp': 'body_temperature',
    'skinTemp': 'skin_temperature',
    'activity': 'activity',
    'ews': 'ews',
    'BP_diastolic': 'BP Diastolic',
    'BP_systolic': 'BP Systolic'
}

sensor_columns = {
    'flag': 'flag',
    'wellness_stress': 'wellness_stress',
    'sleep_duration_seconds': 'sleep_duration_seconds',
    'sensor_onskin_status': 'sensor_onskin_status',
    'signal_quality_status': 'signal_quality_status', 
}

fe_2_ai_map = {
    'predictionScoreRr' : 'Prediction Score: Respiratory Rate Only Model',
    'predictionScoreRrHr' : 'Prediction Score: Respiratory Rate, Heart Rate Model',
    'predictionScoreRrHrSpo2' : 'Prediction Score: Respiratory Rate, Heart Rate, SPO2 Model',
    'predictionScoreRrHrSpo2Bpsys' : 'Prediction Score: Respiratory Rate, Heart Rate, SPO2, Blood Pressure Model',
    'predictionScoreDynamic' : 'Prediction Score: Dynamic Model',
}

excel_table_field_mapping = {
    'outcome_rr': 'Prediction Score: Respiratory Rate Only Model',
    'outcome_rr_hr': 'Prediction Score: Respiratory Rate, Heart Rate Model',
    'outcome_rr_hr_spo2': 'Prediction Score: Respiratory Rate, Heart Rate, SPO2 Model',
    'outcome_rr_hr_spo2_bp_sys': 'Prediction Score: Respiratory Rate, Heart Rate, SPO2, Blood Pressure Model',
    'outcome_dynamic_model': 'Prediction Score: Dynamic Model',
}



def fetch_predictions(user_id, start_datetime_str, end_datetime_str, resolution, utc_offset):

    PATIENT_PREDICTION_SCORE_URL = urljoin(
        settings.AI_BACKEND_URL, settings.UI_URL_REST_API_getPredictionScore
    )

    start_datetime = datetime.strptime(start_datetime_str, '%Y-%m-%d %H:%M:%S')
    end_datetime = datetime.strptime(end_datetime_str, '%Y-%m-%d %H:%M:%S')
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
    try:
        response = requests.get(PATIENT_PREDICTION_SCORE_URL, params=params, headers=HEADERS)
        response.raise_for_status()
        data = response.json().get('data', [])
        return data
    except Exception as e:
        logging.error(f"Error fetching predictions: {e}")
        return []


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

def get_trends(
    queryItems,
    startDateTime, 
    stopDateTime,
    desired_attr,
    cond_attr, 
    options
):

    def collect_same_key_from_list_of_dict_into_array(Xlist, cond_key, cond_value, attr_key):
        y = []

        if attr_key not in ['sensor_onskin_status', 'ews', 'flag']:
            for i in range(len(Xlist)):
                temp = Xlist[i]
                if (cond_key == None) and (cond_value == None):
                    try:
                        y.append(float(temp[attr_key]))
                    except Exception as e:
                        pass
                    continue

                if temp[cond_key] == cond_value:
                    try:
                        y.append(float(temp[attr_key]))
                    except Exception as e:
                        pass
                        
            return np.array(y)
        else:
            for i in range(len(Xlist)):
                temp = Xlist[i]
                y.append(temp[attr_key] if attr_key in temp else None)
            return y

    def calculate_stat_np1Darray(X, val_replace_NaN, round_number, method='median'):
        def roundNumber(x):
            if x%1>=0.5:
                y = np.ceil(x)
            else:
                y = np.floor(x)
            return y

        try:
            X = X[~np.isnan(X)]
        except:
            pass


        if len(X)==0:
            y_val = val_replace_NaN
            y_sd = val_replace_NaN
        else:
            if method=='mean':
                y_val = np.mean(X)
            elif method=='sum':
                y_val = np.sum(X)
            elif method=='median':
                y_val = np.median(X)

            y_sd = np.std(X)
        
        if round_number and y_val and y_sd:
            y_val = roundNumber(y_val)
            y_sd = roundNumber(y_sd)
        return y_val, y_sd

    def extract_items_in_range_and_remove_from_original(X, startdate, stopdate, datetime_format='%Y-%m-%d %H:%M:%S'):
        y = []
        index_deleted = []
        for i in range(len(X)):
            tempX_datetime = datetime.strptime(X[i]['dateTime'], datetime_format)
            
            if (startdate <= tempX_datetime) and  (tempX_datetime <= stopdate):
                y.append(X[i])
                index_deleted.append(i)
        
        if len(index_deleted) > 0:
            Xnew = []
            for j in range(len(X)):
                if j not in index_deleted:
                    Xnew.append(X[j])
        else:
            Xnew = X

        return Xnew, y


    assert len(desired_attr) == len(cond_attr)

    data_length = options['data_length'] 
    resolution = options['resolution'] 
    valReplaceNaN = None
    min_hr_finger_required_within_hour = options['min_hr_finger_required_within_hour']
    min_hr_finger_required_within_day = options['min_hr_finger_required_within_day']
    trends_vital_sign_minutes_resolution = options['trends_vital_sign_minutes_resolution']
    utc_offset = options['utc_offset']

    listTimeOutput = []
    for i in range(data_length, 0, -1):
        if resolution == 'hourly':
            min_hr_finger_required = min_hr_finger_required_within_hour
            # tempDateTime = stopDateTime - timedelta(hours=i)
            tempDateTime = startDateTime + timedelta(hours=data_length - i)
            
        elif resolution == 'daily':
            # min_hr_finger_required = min_hr_finger_required_within_day
            
            offset = timedelta(hours=utc_offset['hours'], minutes=utc_offset['minutes'])
            min_hr_finger_required = min_hr_finger_required_within_day
            tempDateTime = (stopDateTime + offset).replace(hour=0, minute=0, second=0) - timedelta(days=i - 1)
            tempDateTime = tempDateTime - offset
            
        elif resolution == 'minutes':
            min_hr_finger_required = 1
            tempDateTime = stopDateTime - timedelta(minutes=i * trends_vital_sign_minutes_resolution)

        listTimeOutput.append(tempDateTime)
    
    if not(len(listTimeOutput) > 0 and listTimeOutput[-1] == stopDateTime):
        listTimeOutput = listTimeOutput + [stopDateTime]

    output = {}
    items = queryItems.copy()
    

    mean_val = {}
    for i, attr in enumerate(desired_attr):
        mean_val[attr] = []

    for i in range(1, len(listTimeOutput)):

        timeLower = listTimeOutput[i - 1]
        if i != len(listTimeOutput) - 1:
            timeUpper = listTimeOutput[i] - timedelta(seconds=1)
        else:
            timeUpper = listTimeOutput[i]
        
        items, tempItem = extract_items_in_range_and_remove_from_original(items, timeLower, timeUpper)
        
        tempItem = common.remove_bad_data(tempItem)
        for i, attr in enumerate(desired_attr):
            
            # Step 1 - Extract from Sensor information
            attr_val = collect_same_key_from_list_of_dict_into_array(tempItem, 'dashboardMode', cond_attr[i], attr)
            
            if attr not in ['sensor_onskin_status', 'ews', 'flag']:
                # combine HR from finger with chest if number of HR from finger is lesser than threshold
                if attr == 'HR' and len(attr_val) < min_hr_finger_required:
                    tempValHR_from_chest = collect_same_key_from_list_of_dict_into_array(tempItem, 'dashboardMode', 'RR', 'HR')
                    attr_val = np.append(attr_val, tempValHR_from_chest)

                    logging.warning('not enough HR from finger({}) less than {}. combine it with HR from chest ({})'.format(len(attr_val), min_hr_finger_required, len(tempValHR_from_chest)))

                # Step 2 - Calculate the statistics
                temp_median, _ = calculate_stat_np1Darray(attr_val, valReplaceNaN, True)
            else:
                # If it is not a variable that can be aggregated, take the latest value
                temp_median = attr_val[-1] if len(attr_val) != 0 else valReplaceNaN
            
            # Step 3 - Add it into the list
            mean_val[attr] = np.append(mean_val[attr], temp_median)
            output[attr] = mean_val[attr].tolist()

        output['dateTime'] = listTimeOutput

    return output


def get_manual_health_input(user_id, start_datetime, stop_datetime, utc_offsets, attrbute_list):
    try:

        table_health_input_name = boto3.resource('dynamodb').Table(settings.table_health_input_name)

        mhi_items = common.query_dynamo_db(user_id, start_datetime, stop_datetime, table_health_input_name, 'user_id', 'datetime')

        if len(mhi_items) <= 0:
            # Create empty DataFrame
            df = pd.DataFrame(columns= ['datetime'] + attrbute_list)
        else:
            df = pd.DataFrame(mhi_items)

            # Add missing columns with NaN values
            for col in  ['datetime'] + attrbute_list:
                if col not in df.columns:
                    df[col] = np.nan  # or None, depending on your logic


        if not df.empty:
            # filter row having values in desired column
            valid_rows = df[attrbute_list].apply(
                lambda row: any(pd.notna(val) and val != '' for val in row),
                axis=1
            )
            filtered_df = df[valid_rows]
        else:
            # Create empty DataFrame but keep columns
            filtered_df = pd.DataFrame(columns=df.columns)


        temp_utc_offset = utc_offsets
        filtered_df['datetime'] = pd.to_datetime(filtered_df['datetime']) + timedelta(hours=int(temp_utc_offset['hours'])) + timedelta(minutes=int(temp_utc_offset['minutes']))

        filtered_df = filtered_df.fillna(np.nan)

        return filtered_df

    except Exception as e:
        logging.error(e)
 


def get_bp_device_data(user_id, start_datetime, stop_datetime, utc_offsets, attrbute_list):
    try:

        table_health_input_name = boto3.resource('dynamodb').Table(settings.table_device_readings)

        user_id_source = f'{user_id}#bp-device'
        query_items = common.query_dynamo_db(user_id_source, start_datetime, stop_datetime, table_health_input_name, 'pk', 'datetime')

        if len(query_items) <= 0:
            # Create empty DataFrame
            df = pd.DataFrame(columns= ['datetime'] + attrbute_list)
        else:
            df = pd.DataFrame(query_items)

            # Add missing columns with NaN values
            for col in  ['datetime'] + attrbute_list:
                if col not in df.columns:
                    df[col] = np.nan  # or None, depending on your logic


        if not df.empty:
            # filter row having values in desired column
            valid_rows = df[attrbute_list].apply(
                lambda row: any(pd.notna(val) and val != '' for val in row),
                axis=1
            )
            filtered_df = df[valid_rows]
        else:
            # Create empty DataFrame but keep columns
            filtered_df = pd.DataFrame(columns=df.columns)


        temp_utc_offset = utc_offsets
        filtered_df['datetime'] = pd.to_datetime(filtered_df['datetime']) + timedelta(hours=int(temp_utc_offset['hours'])) + timedelta(minutes=int(temp_utc_offset['minutes']))

        filtered_df = filtered_df.fillna(np.nan)

        return filtered_df

    except Exception as e:
        logging.error(e)


@common.check_valid_bearer
def lambda_handler(event, context):

    # *** Note ***
    # 1) Skin on/off (applicable for minute resolution only)
    # 2) export EXCEL sheet - one patient per sheet
    # 3) convert patient ID to patient username/name
    # 4) filename is Respiree_{{datetime}}.xlsx
    # *** List of data columns ***
    # 'Respiration Rate', 
    # 'Respiratory Duty Cycle', 
    # 'Respiratory Tidal Depth', 
    # 'Heart Rate', 
    # 'Skin Temperature',
    # 'Body Temperature', 
    # 'SPO2', 
    # 'Skin Contact', 
    # 'Activity Level', 
    # 'EWS', 
    # 'Flag'
    # 'Prediction Score: Respiratory Rate Only Model'
    # 'Prediction Score: Respiratory Rate, Heart Rate Model'
    # 'Prediction Score: Respiratory Rate, Heart Rate, SPO2 Model'
    # 'Prediction Score: Respiratory Rate, Heart Rate, SPO2, Blood Pressure Model'
    # 'Prediction Score: Dynamic Model'

    def append_list_date(response, startDateTime, utc_offset, resolution, data_length):
        info = []
        ret_key = 'dateTime'
        trends_vital_sign_minutes_resolution = settings.trends_vital_sign_minutes_resolution

        for i in range(0, data_length):
            offset = timedelta(hours=utc_offset['hours'], minutes=utc_offset['minutes'])
            if resolution == 'daily':
                
                if not (i == data_length and (startDateTime + offset).hour == 0 and (startDateTime + offset).minute == 0):
                    if not (i == data_length - 1):
                        tmp_date = str(startDateTime + offset + timedelta(days=i))
                        info.append(tmp_date)

            elif resolution == 'hourly':
                tmp_date = str((startDateTime + offset + timedelta(hours=i)).replace(minute=0, second=0, microsecond=0))[0: -3]
                info.append(tmp_date)
            elif resolution == 'minutes':
                tmp_date = str(startDateTime + offset + timedelta(minutes=i*trends_vital_sign_minutes_resolution))
                info.append(tmp_date)
        
        response[ret_key] = info

    logging.info(event)

    try:
        # modify input for AWS SAM
        event['params'] = {}
        event['context'] = {}
        event['params']['querystring'] = event['queryStringParameters']
        event['context']['resource-path'] = event['path']

        queryParams = event['params']['querystring']
        
        dataColumn = queryParams['data']
        startDateTime = queryParams['startTime']
        stopDateTime = queryParams['endTime']
        resolution = queryParams['resolution']
        OrganisationName = queryParams.get('organisationName', '').strip()
        resolution = 'minutes' if resolution == 'minute' else resolution
        users = json.loads(unquote(queryParams['users']))
        userIDs = [str(x['id']) for x in users]
        userNames = [str(x['username']) for x in users]
        utc_offsets = [get_utc_offset(str(x['utc_offset'])) for x in users]

        # file name generation
        utc_startDateTime = datetime.fromisoformat(startDateTime).replace(tzinfo=timezone.utc)
        utc_stopDateTime = datetime.fromisoformat(stopDateTime).replace(tzinfo=timezone.utc)
        offset = timezone(timedelta(hours=utc_offsets[0]['hours'], minutes=utc_offsets[0]['minutes']))
        local_startDateTime = utc_startDateTime.astimezone(offset)
        local_stopDateTime = utc_stopDateTime.astimezone(offset)
        date_range = f"{local_startDateTime.strftime('%d%m%Y %H_%M_%S')} to {local_stopDateTime.strftime('%d%m%Y %H_%M_%S')}"

        if OrganisationName:
            fileName = f"Respiree_PatientVitals_{OrganisationName}_{date_range}.xlsx"
        else:
            fileName = f"Respiree_PatientVitals_{date_range}.xlsx"

        startDateTime = datetime.strptime(startDateTime, '%Y-%m-%dT%H:%M:%S')
        stopDateTime = datetime.strptime(stopDateTime, '%Y-%m-%dT%H:%M:%S')
        startDateTime = startDateTime.strftime('%Y-%m-%d %H:%M:%S')
        stopDateTime = stopDateTime.strftime('%Y-%m-%d %H:%M:%S')


        lambdaPath = '/tmp/' + fileName
        filePath = 'tmp_download/' + fileName

        data_fields = [x.strip() for x in dataColumn.split(',')]
        desired_attr = [fe_2_be_map[x] for x in data_fields if x in fe_2_be_map]
        cond_attr = [desired_2_cond_attr_map[x] for x in desired_attr]

        if resolution in ['minutes']:
            mhi_attr = [mhi_fe_2_be_field_mapping[x] for x in data_fields if x in mhi_fe_2_be_field_mapping]
            bp_attr = [bp_fe_2_be_field_mapping[x] for x in data_fields if x in bp_fe_2_be_field_mapping]

            excel_col_order = [
                fe_2_be_map[f]
                if f in fe_2_be_map else
                mhi_be_to_fe_mapping[mhi_fe_2_be_field_mapping[f]]
                if f in mhi_fe_2_be_field_mapping else
                bp_be_to_fe_mapping[bp_fe_2_be_field_mapping[f]]
                for f in data_fields
                if f in fe_2_be_map or f in mhi_fe_2_be_field_mapping or f in bp_fe_2_be_field_mapping
            ]


        if resolution in ['daily', 'hourly']:
            cache_fields =  [cache_columns[key] for key in data_fields if key in cache_columns]
            sensor_fields = [sensor_columns[key] for key in data_fields if key in sensor_columns]
            excel_col_order = [
                d[f]
                for f in data_fields
                for d in (cache_columns, sensor_columns)
                if f in d
            ]

        if resolution in ['minutes', 'hourly']:
            ai_response = fetch_predictions(userIDs, startDateTime, stopDateTime, resolution, users[0]['utc_offset'])
            prediction_lookup = {item["user_id"]: item["prediction_data"] for item in ai_response}

        tableName = settings.table_data
        s3_bucket = settings.bucket_name
        dbPrimaryKey = 'userId'
        dbSortKey = 'dateTime'

        table = boto3.resource('dynamodb').Table(tableName)

        all_dfs = []
        for index, userID in enumerate(userIDs):
            # Filter 1, 2 - Filter by userID and dateTime
            queryResponse = table.query(
                KeyConditionExpression=Key(dbPrimaryKey).eq(userID) & Key(dbSortKey).between(str(startDateTime), str(stopDateTime))
            )
            queryItems = queryResponse['Items']
            while queryResponse.get('LastEvaluatedKey'):
                queryResponse = table.query(
                    ExclusiveStartKey=queryResponse['LastEvaluatedKey'], 
                    KeyConditionExpression=Key(dbPrimaryKey).eq(userID) & Key(dbSortKey).between(str(startDateTime), str(stopDateTime))
                )
                queryItems.extend(queryResponse['Items'])
            
            # Filter 3 - Filter by resolution
            # data_length = len(queryItems)
            trends_vital_sign_minutes_resolution = settings.trends_vital_sign_minutes_resolution
            if resolution == 'hourly':
                data_length = math.ceil((datetime.strptime(stopDateTime, '%Y-%m-%d %H:%M:%S') - datetime.strptime(startDateTime, '%Y-%m-%d %H:%M:%S')).total_seconds()/3600)
            elif resolution == 'daily':
                data_length = (datetime.strptime(stopDateTime, '%Y-%m-%d %H:%M:%S') - datetime.strptime(startDateTime, '%Y-%m-%d %H:%M:%S')).days + 1
            elif resolution == 'minutes':
                data_length = math.ceil((datetime.strptime(stopDateTime, '%Y-%m-%d %H:%M:%S') - datetime.strptime(startDateTime, '%Y-%m-%d %H:%M:%S')).total_seconds()/60)
                data_length = math.ceil(data_length/trends_vital_sign_minutes_resolution)

            if resolution in ['daily', 'hourly']:
                # Step 4: Calculate the metrics and std dev information
                options = {
                    'data_length' : data_length,
                    'resolution' : resolution,
                    'valReplaceNaN' : settings.val_replace_NaN, 
                    'min_hr_finger_required_within_hour' : settings.min_hr_finger_required_within_hour,
                    'min_hr_finger_required_within_day' : settings.min_hr_finger_required_within_day,
                    'trends_vital_sign_minutes_resolution' : settings.trends_vital_sign_minutes_resolution,
                    'utc_offset' : utc_offsets[index]
                }
                filtered_query_item = get_trends(
                    queryItems,
                    datetime.strptime(startDateTime, '%Y-%m-%d %H:%M:%S'), 
                    datetime.strptime(stopDateTime, '%Y-%m-%d %H:%M:%S'),
                    desired_attr,
                    cond_attr, 
                    options
                )

                user_dict = {str(userID): {'metrics':{},'metrics_SD':{}}}
                cache_dict = lib_query.get_trend_from_cache(user_dict, queryParams['startTime'], queryParams['endTime'], options)
                cache_df = pd.DataFrame(cache_dict[userID]['metrics'])
                cache_df.rename(columns=cache_be_to_fe_mapping, inplace=True)
                cache_df = cache_df.fillna(np.nan).head(data_length)
                cache_df = cache_df[['dateTime'] + cache_fields]

                append_list_date(
                    filtered_query_item, 
                    datetime.strptime(startDateTime, '%Y-%m-%d %H:%M:%S'),
                    utc_offsets[index], 
                    resolution, 
                    data_length,
                )

                filtered_query_item = {
                    k: v for k, v in filtered_query_item.items() if k not in cache_fields
                }
                sensor_df = pd.DataFrame({k: pd.Series(v) for k, v in filtered_query_item.items()})

                if 'dateTime' in cache_df.columns:
                    cache_df['dateTime'] = pd.to_datetime(cache_df['dateTime'], errors='coerce')
                if 'dateTime' in sensor_df.columns:
                    sensor_df['dateTime'] = pd.to_datetime(sensor_df['dateTime'], errors='coerce')

                is_cache_empty = cache_df.empty or cache_df['dateTime'].dropna().empty
                is_sensor_empty = sensor_df.empty or sensor_df['dateTime'].dropna().empty

                if is_cache_empty and is_sensor_empty:
                    tmp_df = pd.DataFrame()
                elif is_cache_empty:
                    tmp_df = sensor_df.dropna(subset=['dateTime']).copy()
                elif is_sensor_empty:
                    tmp_df = cache_df.dropna(subset=['dateTime']).copy()
                else:
                    if resolution == 'hourly':
                        tmp_df = pd.merge(cache_df, sensor_df, on='dateTime', how='left')
                    else:
                        tmp_df = pd.merge(cache_df, sensor_df, on='dateTime', how='left')

                tmp_df = tmp_df.set_index('dateTime')

                # Convert  datetime to local timezone and format to yyyy-mm-dd in daily and format to yyyy-mm-dd hh:mm:ss in hourly
                tmp_df.index = pd.to_datetime(tmp_df.index)
                if resolution == 'daily':
                    tmp_df.index = (tmp_df.index.tz_localize('UTC')  + pd.Timedelta(
                        hours=utc_offsets[index]['hours'],
                        minutes=utc_offsets[index]['minutes']
                    )).strftime('%Y-%m-%d')

                if resolution == 'hourly':
                    tmp_df.index = (tmp_df.index.tz_localize('UTC')  + pd.Timedelta(
                        hours=utc_offsets[index]['hours'],
                        minutes=utc_offsets[index]['minutes']
                    )).strftime('%Y-%m-%d %H:%M:%S')

                # We want the rows to be empty instead of -1 for invalid values
                tmp_df = tmp_df.replace(settings.val_replace_NaN, np.nan)

                # Arrange columns based on selected order
                for col in excel_col_order:
                    if col not in tmp_df.columns:
                        tmp_df[col] = None
                merged_df = tmp_df[excel_col_order]

            """
            quick fix for spot trend
            if it is minutes trend query, overwrite the response with spot trend
            """

            if resolution == 'minutes':

                mhi_readings_df = get_manual_health_input(userID, startDateTime, stopDateTime,utc_offsets[index],mhi_attr)
                bp_readings_df = get_bp_device_data(userID, startDateTime, stopDateTime,utc_offsets[index],bp_attr)
                mhi_readings_df.rename(columns=mhi_be_to_fe_mapping, inplace=True)
                bp_readings_df.rename(columns=bp_be_to_fe_mapping, inplace=True)

                response = lib_query.handle_spot_trend_query(
                    table, 
                    userID, 
                    startDateTime, 
                    stopDateTime,
                    desired_attr,
                    cond_attr, 
                    True,
                    True,
                    False,
                    True if 'signal_quality_status' in cond_attr else False,
                    True if 'sensor_onskin_status' in cond_attr else False
                )

                temp_metrics = response['metrics']

                # convert to local time
                temp_df = pd.DataFrame(temp_metrics)
                temp_df.rename(columns={'listtime': 'dateTime'}, inplace=True)
                clean_cols = ['sensor_onskin_status', 'signal_quality_status']
                for col in clean_cols:
                    if col in temp_df.columns:
                        temp_df[col] = temp_df[col].replace(['nan', 'NaN', 'NAN'], None).fillna('')

                temp_utc_offset = utc_offsets[index]
                temp_df['dateTime'] = pd.to_datetime(temp_df['dateTime']) + timedelta(hours=int(temp_utc_offset['hours'])) + timedelta(minutes=int(temp_utc_offset['minutes']))

                # convert format 
                temp_output = temp_df.to_dict('list')

                # convert timestamp to str
                temp_datetime = temp_output['dateTime']
                temp_datetime = [str(p) for p in temp_datetime]

                temp_output['dateTime'] = temp_datetime


                # overwrite filtered_query_item
                filtered_query_item = temp_output


                # Finally put the filtered queryItems to the output
                tmp_df = pd.DataFrame(filtered_query_item)

                # Convert to datetime type
                tmp_df['dateTime'] = pd.to_datetime(tmp_df['dateTime'])
                mhi_readings_df['dateTime'] = pd.to_datetime(mhi_readings_df['dateTime'])
                bp_readings_df['dateTime'] = pd.to_datetime(bp_readings_df['dateTime'])

                # Merge on datetime (outer join to keep all data points)
                merged_sensor_mhi_df = pd.merge(tmp_df, mhi_readings_df, on='dateTime', how='outer')
                merged_df = pd.merge(merged_sensor_mhi_df, bp_readings_df, on='dateTime', how='outer')

                merged_df = merged_df.set_index('dateTime')

                # Sort by datetime
                merged_df = merged_df.sort_values('dateTime')

                # Arrange columns based on selected order
                merged_df = merged_df[excel_col_order]

                # We want the rows to be empty instead of -1 for invalid values
                merged_df = merged_df.replace(settings.val_replace_NaN, np.nan)

            if resolution in ['minutes', 'hourly']:
                prediction_data = prediction_lookup.get(int(userID), [])
                merged_df = merged_df.reset_index()
                if prediction_data:
                    pred_df = pd.DataFrame(prediction_data)
                    outcome_cols = [c for c in excel_table_field_mapping if c in pred_df]
                    pred_df[outcome_cols] = pred_df[outcome_cols].apply(pd.to_numeric, errors='coerce') * 100
                    feature_columns = ["datetime"] + list(excel_table_field_mapping.keys())
                    pred_df = pred_df[feature_columns]
                    pred_df = pred_df.rename(columns=excel_table_field_mapping)
                    merged_df["dateTime"] = pd.to_datetime(merged_df["dateTime"]).dt.tz_localize(None)
                    pred_df["datetime"] = (
                            pd.to_datetime(pred_df["datetime"], utc=True)
                            .dt.tz_convert(offset)
                            .dt.tz_localize(None)
                        )  
                    merged_df = merged_df.merge(
                        pred_df,
                        left_on="dateTime",
                        right_on="datetime",
                        how="left"
                    ).drop(columns=["datetime"])

                    if "dateTime" in merged_df.columns:
                        merged_df["dateTime"] = merged_df["dateTime"].dt.tz_localize(None)

                ai_columns = [
                    fe_2_ai_map[field] for field in data_fields if field in fe_2_ai_map
                ]
                ordered_columns = ["dateTime"] + excel_col_order + ai_columns
                seen = set()
                columns_to_select = []
                for col in ordered_columns:
                    if col in seen:
                        continue
                    seen.add(col)
                    columns_to_select.append(col)
                merged_df = merged_df[
                    [col for col in columns_to_select if col in merged_df.columns]
                ]

                all_dfs.append(merged_df)
            
            if resolution == 'daily':
                merged_df = merged_df.reset_index()
                all_dfs.append(merged_df)

        writer = pd.ExcelWriter(lambdaPath, engine='openpyxl')
        for i, df in enumerate(all_dfs):
            df.to_excel(writer, sheet_name='{}'.format(userNames[i]), index=False)

        writer.close()

        s3_resource = boto3.resource('s3')
        s3_client = boto3.client('s3')

        s3_resource.meta.client.upload_file(lambdaPath, s3_bucket, filePath)
        presigned_file_url = s3_client.generate_presigned_url('get_object',Params={ 'Bucket': s3_bucket,'Key': filePath}, ExpiresIn=60)

        # return presigned_file_url
        return {
            'statusCode': 200,
            'headers': {
                'Access-Control-Allow-Headers': 'Content-Type',
                'Access-Control-Allow-Origin': '*', 
                'Access-Control-Allow-Methods': 'GET' 
            },
            'body': presigned_file_url                                             
        }

    except Exception as e:
        err = traceback.format_exc()
        logging.error("Unhandled exception: %s", err)

        return {
            'statusCode': 400,
            'headers': {
                'Access-Control-Allow-Headers': 'Content-Type',
                'Access-Control-Allow-Origin': '*', 
                'Access-Control-Allow-Methods': 'GET' 
            },
            'body': json.dumps({
                'statusCode': 400,
                'response': 'No records matches the specified filters',
            })
        }