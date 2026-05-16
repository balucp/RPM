from dateutil import tz
# import datetime
import numpy as np
import os
import requests
import boto3
import json
from boto3.dynamodb.conditions import Key, Attr
from urllib.parse import urljoin
import lib_settings as settings
import pandas as pd
import logging
import math
import pytz
import sys
import traceback
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from requests.adapters import HTTPAdapter, Retry

""" Logging """
logger = logging.getLogger()
# # logger.setLevel(logging.INFO)

if len(logging.getLogger().handlers) > 0:
    # The Lambda environment pre-configures a handler logging to stderr. If a handler is already configured,
    # `.basicConfig` does not execute. Thus we set the level directly.
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)

    
val_replace_NaN = settings.val_replace_NaN

def convert_utc_to_local(datetimeInput, timezone):
    from_zone = tz.gettz('UTC')
    to_zone = tz.gettz(timezone)
    
    utc = datetime.strptime(datetimeInput, '%Y-%m-%d %H:%M:%S')
    utc = utc.replace(tzinfo=from_zone)
    
    # Convert time zone
    output = utc.astimezone(to_zone)
    outputStr = output.strftime('%Y-%m-%d %H:%M:%S') # convert to string
    return output, outputStr
    

def convert_str_to_datetime(datetimeInput, formatdatetime='%Y-%m-%d %H:%M:%S'):
    output = datetime.strptime(datetimeInput, formatdatetime)
    outputStr = output.strftime(formatdatetime)
    return output, outputStr

def convert_datetime_to_str(datetimeInput, formatdatetime='%Y-%m-%d %H:%M:%S'):
    return datetimeInput.strftime(formatdatetime)

def writeToS3(arrayData, bucketName, filePath, fileName):

    lambdaPath = "/tmp/"+fileName
    
    np.savetxt(lambdaPath, arrayData, delimiter=',', fmt='%.0f')
    
    boto3.resource('s3').meta.client.upload_file(lambdaPath, bucketName, filePath)
    logging.info({
        "message": f"Uploaded data to {filePath}",
    })

    os.remove(lambdaPath)
    
    return


def stringToArray(X):       
    split_data = X.split('\n')
    row = len(split_data)-1
    col = len(split_data[0].split(','))
    output = np.zeros((row, col))
    for i in range(row):
        output[i,:] = split_data[i].split(',')
    return output


def download_data_from_bucket(bucket_name, filepath):
    obj = boto3.resource('s3').Object(bucket_name, filepath)
    load_data = obj.get()['Body'].read().decode('utf-8')
    
    output = stringToArray(load_data)
    return output



def alert_user_by_sms(username, message, user_pool_id, search_for='phone_number'):
    
    items_userInfo = boto3.client('cognito-idp').list_users(
        UserPoolId=user_pool_id,
        Filter='username='+'"'+username+'"',
        AttributesToGet=[search_for],
    )
    
    try:
        send_to = items_userInfo['Users'][0]['Attributes'][0]['Value']
        response = 'Send notification to {}: {}'.format(send_to, message)
    
        # Publish a simple message to the specified SNS topic
        response = boto3.client('sns').publish(
            PhoneNumber=send_to,
            Message=message,
        )
        print('Send SMS to {}'.format(send_to))

    except Exception as e:
        print('cannot find {} info: {}'.format(username, e))
        
    return



def search_username_from_id(table, userid):
    queryResponse = table.scan()
    queryItems = queryResponse['Items']
    while queryResponse.get('LastEvaluatedKey'):
        queryResponse = table.scan(ExclusiveStartKey=queryResponse['LastEvaluatedKey'])
        queryItems.extend(queryResponse['Items'])

    username = []
    for iUser in range(len(queryItems)):
        if queryItems[iUser]['userID']==int(userid):
            username = queryItems[iUser]['cognitoUsername']

    return username

def check_skin_status_sequence(items, sequence_length, key='sensor_onskin_status'):
    items = list(reversed(items))
    #filter out all skin_contact -1 and keep order as is
    items = [item for item in items if key not in item or item.get(key) not in [-1]]
    
    # 1- on, off, off, off, 2 - off, off, off, off 
    expression_to_match = ([0, 0, 0, 1.0], [0, 0, 0, 0])
    expression = []
    # get the latest 4, need to reverse list to get latest
    if(sequence_length == 4 and len(items)>= sequence_length):
        for index in range(sequence_length):
            if key in items[index]:
                expression.append(float((items[index])[key]))
            else:
                expression.append(None)
        expression = [0 if item is None or math.isnan(item) else item for item in expression]
        for expr in expression_to_match:
            if expression == expr:
                return 0
        else:
            #other combinations would have to include 1 so return 1 if there is matching to expression_to_match
            return 1
        
    elif len(items) == 0:
        return -1
    
    else:
        #for other sequences - ie - 1, 2, 3
        for item in items:
            if key in item and item[key] == 1:
                return 1
        else:
            return 0
 

def query_dynamodb_table( table, key_condition_expression = None, filter_expression = None,  projection_expression = None, expression_attribute_names = {}):

    items= []

    if filter_expression and projection_expression:
        query = table.query(
            KeyConditionExpression=key_condition_expression,
            FilterExpression=filter_expression,
            ProjectionExpression=projection_expression,
            ExpressionAttributeNames=expression_attribute_names
        )
        if len(query['Items']) > 0:
            items.extend(query['Items'])    

        while query.get('LastEvaluatedKey'):        
            query = table.query(
            ExclusiveStartKey=query['LastEvaluatedKey'],             
            KeyConditionExpression=key_condition_expression,
            FilterExpression=filter_expression,
            ProjectionExpression=projection_expression,
            ExpressionAttributeNames=expression_attribute_names)        
            items.extend(query['Items'])            
    elif projection_expression:
        query = table.query(
            KeyConditionExpression=key_condition_expression,
            ProjectionExpression=projection_expression,
            ExpressionAttributeNames=expression_attribute_names
        )
        if len(query['Items']) > 0:
            items.extend(query['Items'])    

        while query.get('LastEvaluatedKey'):        
            query = table.query(
            ExclusiveStartKey=query['LastEvaluatedKey'],             
            KeyConditionExpression=key_condition_expression,
            ProjectionExpression=projection_expression,
            ExpressionAttributeNames=expression_attribute_names)        
            items.extend(query['Items'])
    else:
        query = table.query(
            KeyConditionExpression=key_condition_expression,
            ExpressionAttributeNames=expression_attribute_names
        )
        if len(query['Items']) > 0:
            items.extend(query['Items'])    

        while query.get('LastEvaluatedKey'):        
            query = table.query(
            ExclusiveStartKey=query['LastEvaluatedKey'],             
            KeyConditionExpression=key_condition_expression,
            ExpressionAttributeNames=expression_attribute_names)        
            items.extend(query['Items'])
    
    return items


def get_last_index_with_key_value(objects, key, value):
    try:
        obj_idx_pairs = ((obj, len(objects) - i - 1) for i, obj in enumerate(reversed(objects)))
        obj_idx_pairs_with_value = ((obj, idx) for obj, idx in obj_idx_pairs if obj.get(key) == value)
        last_4_pairs_with_value = list(obj_idx_pairs_with_value)[:4]
        last_4_indexes_with_value = [idx for obj, idx in last_4_pairs_with_value]
        return last_4_indexes_with_value if last_4_indexes_with_value else None

    except:
        return None 
    


def remove_bad_data(items, bool_keep_bad_data_as_NaN=False, finger_method=2):
    """
    if bool_keep_bad_data_as_NaN==True ; replace bad data row with NaN
    if False ; remove the entire row

    finger_method 1: using accepted_frame_spo2_ratio
    finger_method 2: using accepted_frame_spo2
    """
    df = pd.DataFrame(items)
    # remove bad skin contact from finger data
    try:
        if finger_method == 1:
            signal_validity = (df['dashboardMode'] == 'RR') | (
                        (df['dashboardMode'] == 'HR') & 
                        (df['accepted_frame_spo2_ratio'] >= settings.threshold_accepted_frame_spo2_ratio) &
                        (df['val_sd_signal_w_sqa'] >= settings.threshold_signal_sd) &
                        (df['HR'].notnull()) &
                        (df['HR'] != 'nan') &
                        (df['SpO2'].notnull()) &
                        (df['SpO2'] != 'nan') &
                        (df['sensor_onskin_status'] == 1)
                        )
        elif finger_method == 2:
            signal_validity = (df['dashboardMode'] == 'RR') | (
                    (df['dashboardMode'] == 'HR') & 
                    (df['accepted_frame_spo2'] >= settings.threshold_accepted_frame_spo2_frame_number) &
                    (df['val_sd_signal_w_sqa'] >= settings.threshold_signal_sd) &
                    (df['HR'].notnull()) &
                    (df['HR'] != 'nan') &
                    (df['SpO2'].notnull()) &
                    (df['SpO2'] != 'nan') &
                    (df['sensor_onskin_status'] == 1)
                    )
            
        if bool_keep_bad_data_as_NaN:  # replace bad data with NaN
            
            temp_dateTime = df['dateTime'].copy()
            temp_dashboardMode = df['dashboardMode'].copy()
            temp_battery = df['battery'].copy()
            temp_sensor_onskin_status = df['sensor_onskin_status'].copy()
            temp_display_label = df['display_label'].copy()
            
            df.loc[~signal_validity, df.columns.difference(['debug_data_length_too_short', 'display_label'])] = np.nan


            df['dateTime'] = temp_dateTime
            df['dashboardMode'] = temp_dashboardMode
            df['battery'] = temp_battery
            df['display_label'] = temp_display_label
            df["sensor_onskin_status"] = temp_sensor_onskin_status

            is_data_shorter_than_threshold = df['debug_data_length_too_short'].apply(lambda x: x.get('is_shorter_than_threshold'))
            
            # Update 'sensor_onskin_status' based on conditions
            # df['sensor_onskin_status'] = np.where((is_data_shorter_than_threshold == 1) & (df['display_label'] == 0), -1,
            #                               np.where((is_data_shorter_than_threshold == 0) & (df['display_label'] == 0), 0,
            #                                        temp_sensor_onskin_status))
            df['sensor_onskin_status'] = np.where(is_data_shorter_than_threshold == 1, -1, temp_sensor_onskin_status)

        else:  # remove bad data
            df = df[signal_validity]


    except Exception as e:
        # logging.error("ERROR (remove bad data - finger): {}".format(e))
        pass

    # remove bad skin contact from chest data
    try:

        signal_validity = (df['dashboardMode'] == 'HR') | (
                    (df['dashboardMode'] == 'RR') & 
                    (df['RR'].notnull()) &
                    (df['RR'] != 'nan') &
                    (df['sensor_onskin_status'] == 1)
                    )

        if bool_keep_bad_data_as_NaN: # replace bad data with NaN
            temp_dateTime = df['dateTime'].copy()
            temp_dashboardMode = df['dashboardMode'].copy()
            temp_battery = df['battery'].copy()
            temp_signal_quality_status = df['signal_quality_status'].copy()
            temp_sensor_onskin_status = df['sensor_onskin_status'].copy()
            temp_display_label = df['display_label'].copy()

            df.loc[~signal_validity, df.columns.difference(['debug_data_length_too_short'])] = np.nan

            df['dateTime'] = temp_dateTime
            df['dashboardMode'] = temp_dashboardMode
            df['battery'] = temp_battery
            df['signal_quality_status'] = temp_signal_quality_status
            df['display_label'] = temp_display_label

            is_data_shorter_than_threshold = df['debug_data_length_too_short'].apply(lambda x: x.get('is_shorter_than_threshold'))
            df['sensor_onskin_status'] = np.where(is_data_shorter_than_threshold, -1, temp_sensor_onskin_status)
        else: # remove bad data
            df = df[signal_validity]          

    except Exception as e:
        # logging.error("ERROR (remove bad data - chest): {}".format(e))
        pass


    output = df.to_dict('records')

    #TODO: Need to implement a similar logic to logic_display_latest_spot_data() as used inside spot query for the filters to be fully complete
    #items = logic_display_latest_spot_data(output_response['history'], items, 3)
    
    return output


### Decorator for authentication purposes
### Usage:
###
### @check_valid_bearer
### def lambda_handler(event, context):
###     return event
###
### event = {
###     'params' : {
###         'header' : {
###             'Authorization': 'Bearer eyabcasjhciqhn'
###         }
###     }
### }
### res = lambda_handler(event, None)
###
def check_valid_bearer(func):
    
    def is_valid_bearer(auth_key, user_ids):
        backend_url = urljoin(settings.UI_URL_REST_API_BASE, 'api/data-server/verify/user')
        params = {"patientId": ",".join(map(str, user_ids))} if user_ids else {}
        res = requests.get(backend_url, headers=auth_key, params=params)
        return res.status_code == requests.codes.ok

    def extract_user_ids(event):
        """Extract user IDs from query parameters."""
        query_params = event.get("queryStringParameters", {}) or {}
        if not query_params:
            body = event.get("body", "{}")
            query_params = json.loads(body)
        for key in ("list_of_ids", "id", "list_of_id", "user_id"):
            if key in query_params:
                values = query_params[key]
                return values if isinstance(values, list) else values.split(",")
        return []

    def wrapper(*args, **kwargs):
        try:
            event = args[0]
            auth_key = {
                'Authorization': event['headers']['Authorization']
            }
            user_ids = extract_user_ids(event)
        except Exception as e:
            message = 'Unable to obtain bearer token'
            logging.error(message)
            return {
                'statusCode': requests.codes.internal_server_error,
                'body': json.dumps({
                    'response': message,
                })
            }

        if is_valid_bearer(auth_key, user_ids):
            return func(*args, **kwargs)
        else:
            message = 'Client is not authorized to perform this function'
            logging.error(message)
            return {
                'statusCode': requests.codes.unauthorized,
                'body': json.dumps({
                    'response': message,
                })
            }
    
    return wrapper


def check_valid_server_server_auth(func):
    
    def is_valid_server_server_auth(auth_key):
        return auth_key == settings.UI_REST_API_HEADER
    
    def wrapper(*args, **kwargs):
        try:
            event = args[0]
            auth_key = {
                'server-auth-key': event['headers']['server-auth-key']
            }
        except Exception as e:
            message = 'Unable to obtain bearer token'
            logging.error(message)
            return {
                'statusCode': requests.codes.internal_server_error,
                'body': json.dumps({
                    'response': message,
                })
            }

        if is_valid_server_server_auth(auth_key):
            return func(*args, **kwargs)
        else:
            message = 'Client is not authorized to perform this function'
            logging.error(message)
            return {
                'statusCode': requests.codes.unauthorized,
                'body': json.dumps({
                    'response': message,
                })
            }
    
    return wrapper


def check_valid_referer(func):
    
    def is_valid_referer(auth_key):
        return auth_key in settings.VALID_REFERER
    
    def wrapper(*args, **kwargs):
        try:
            event = args[0]
            
            try:
                # when using mapping template in the API gateway
                header = event["params"]["header"]
            except:
                # when using Lambda Proxy integration in the API gateway
                header = event["headers"]

            auth_key = header.get("Referer") or header.get("referer")
        except Exception as e:
            message = 'Something went wrong'
            logging.error(message)
            return {
                'statusCode': requests.codes.internal_server_error,
                'body': json.dumps({
                    'statusCode': requests.codes.internal_server_error,
                    'response': message,
                })
            }

        if is_valid_referer(auth_key):
            return func(*args, **kwargs)
        else:
            if ("Referer" not in header) and ("referer" not in header):
                message = 'Unable to obtain Referer token'
                logging.error(message)
                return {
                    'statusCode': requests.codes.internal_server_error,
                    'body': json.dumps({
                        'statusCode': requests.codes.internal_server_error,
                        'response': message,
                    })
                }
            else:
                message = 'Client is not authorized to perform this function'
                logging.error(message)
                return {
                    'statusCode': requests.codes.unauthorized,
                    'body': json.dumps({
                        'statusCode': requests.codes.unauthorized,
                        'response': message,
                    })
                }
    
    return wrapper

#TODO: this is to authenticate either bearer token or referer. remove this in the future
def check_valid_bearer_or_referer(func):

    # def is_valid_referer(auth_key):
    #     return auth_key in settings.VALID_REFERER

    def is_valid_token(auth_key, user_ids):
        if auth_key.get('Authorization'):
            backend_url = urljoin(settings.UI_URL_REST_API_BASE, 'api/data-server/verify/user')
            params = {"patientId": ",".join(map(str, user_ids))} if user_ids else {}
            res = requests.get(backend_url, headers=auth_key, params=params)
            return res.status_code == requests.codes.ok
        elif auth_key.get('Referer'):
            return auth_key.get('Referer') in settings.VALID_REFERER

    def extract_user_ids(event):
        """Extract user IDs from query parameters."""
        query_params = event.get("queryStringParameters", {}) or {}
        if not query_params:
            body = event.get("body", "{}")
            query_params = json.loads(body)
        for key in ("list_of_ids", "id", "list_of_id", "user_id"):
            if key in query_params:
                values = query_params[key]
                return values if isinstance(values, list) else values.split(",")
        return []

    def get_auth_key_from_event(event):
        """
        Extracts the Authorization or Referer key from event headers.
        Prioritizes 'Authorization', falls back to 'Referer' if not present.
        """
        headers = event.get('headers', {})
        auth_key = headers.get('Authorization')
        if auth_key:
            return {'Authorization': auth_key}
        referer_key = headers.get('Referer') or headers.get('referer') #TODO: remove referer in the future
        if referer_key:
            return {'Referer': referer_key}
        return None

    def wrapper(*args, **kwargs):
        try:
            event = args[0]
            auth_key = get_auth_key_from_event(event)
            if auth_key.get('Authorization'):
                user_ids = extract_user_ids(event)
            elif auth_key.get('Referer'):
                user_ids = []
        except Exception as e:
            message = 'Unable to obtain bearer token'
            logging.error(message)
            return {
                'statusCode': requests.codes.internal_server_error,
                'body': json.dumps({
                    'response': message,
                })
            }

        if auth_key and is_valid_token(auth_key, user_ids):
            return func(*args, **kwargs)
        else:
            message = 'Client is not authorized to perform this function'
            logging.error(message)
            return {
                'statusCode': requests.codes.unauthorized,
                'body': json.dumps({
                    'response': message,
                })
            }
    return wrapper


### Query the DB
### Usage:
###
### items = query_db('35', '2021-12-16 09:27:49', '2022-03-18T05:59:57', 'respiree-data-processing-mj7rfl8r0p', 'userId', 'dateTime')
###
def query_dynamo_db(userID, startDateTime, stopDateTime, table, PK, SK):
    
    # table = boto3.dynamodb.Table(table)

    items = []
    queryResponse = table.query(
        KeyConditionExpression=Key(PK).eq(userID) & Key(SK).between(str(startDateTime), str(stopDateTime))
    )
    items.extend(queryResponse['Items'])
    while 'LastEvaluatedKey' in queryResponse:
        queryResponse = table.query(
            KeyConditionExpression=Key(PK).eq(userID) & Key(SK).between(str(startDateTime), str(stopDateTime)),
            ExclusiveStartKey=queryResponse['LastEvaluatedKey'],
        )
        items.extend(queryResponse['Items'])
    return items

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



def convert_decimals_to_floats(obj):
    if isinstance(obj, Decimal):
        return float(str(obj))
    elif isinstance(obj, dict):
        return {k: convert_decimals_to_floats(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [convert_decimals_to_floats(elem) for elem in obj]
    else:
        return obj



def filter_data_based_on_quality_status(items, list_status_to_keep, accept_signal_quality_status_nan=True, return_input_if_error=True):
    
    if accept_signal_quality_status_nan:
        list_status_to_keep = list_status_to_keep + [np.nan]

    output = []
    
    if len(items)>0:
        # convert dict to dataframe
        df = pd.DataFrame(items)

        try:
            # filter data from signal quality
            df = df[df['signal_quality_status'].isin(list_status_to_keep)]
            output = df.to_dict('records')
        except Exception as e:
            logging.error(f"error when filter data quality in dataframe. error message is {e}. return input as output")

            if return_input_if_error:
                output = df.to_dict('records') # if no signal_quality_status, return input as output

    return output


def remove_hr_from_chest(items):
    """
    remove HR data if sensor is in chest mode
    """
    output = [] 
    if len(items)>0:
        df = pd.DataFrame(items) # convert dict to dataframe
        try:
            # check chest row and set HR as NaN
            df.loc[df['dashboardMode'] == 'RR', 'HR'] = np.nan
            output = df.to_dict('records')
        except Exception as e:
            logging.error(f"error when removing HR from chest data. error message is {e}. return input as output")
            output = df.to_dict('records') # handle error. if HR is not available in chest data
    return output


def get_utc_timenow():
    """get UTC time now

    Returns:
        tuple[datetime, str]: dateand time in datetime format and string
    """
    # Get the current UTC datetime
    utc_now = datetime.utcnow().replace(tzinfo=timezone.utc)

    # Format the UTC datetime as a string
    utc_now_str = convert_datetime_to_str(utc_now)
    return utc_now, utc_now_str


def is_valid_datetime_format(input_str, expected_format='%Y-%m-%dT%H:%M:%S'):
    try:
        # Parse the input string with the expected format
        datetime_obj = datetime.strptime(input_str, expected_format)
        return True
    except ValueError:
        return False


def convert_floats_to_decimals(obj):
    """convert float

    Args:
        obj (Any): input dict data

    Returns:
        Any: convert float to Decimal
    """
    if isinstance(obj, float):
        return Decimal(str(obj))
    elif isinstance(obj, dict):
        return {k: convert_floats_to_decimals(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [convert_floats_to_decimals(elem) for elem in obj]
    else:
        return obj


def impute_missing_times(patient_data, start_datetime, end_datetime, resolution, df, datetime_col, fmt='%Y-%m-%d %H:%M:%S'):
    """
    Imputes missing time values based on the specified resolution (daily or hourly).
    
    Parameters:
      start_datetime (str): Start datetime in 'yyyy-mm-dd hh:mm:ss' format.
      end_datetime (str): End datetime in 'yyyy-mm-dd hh:mm:ss' format.
      resolution (str): "daily" or "hourly".
      df (pd.DataFrame): DataFrame with a datetime column (as string).
      datetime_col (str): Name of the datetime column (default "datetime").
    
    Returns:
      pd.DataFrame: DataFrame with missing dates/hours imputed (NaNs for missing values).
    """
    def apply_utc_offset(row):
        offset = str(row['utc_offset']).strip()
        offset = offset if offset[0] in "+-" else "+" + offset
        sign = -1 if offset[0] == "-" else 1
        hours, minutes = map(int, offset[1:].split(":"))
        delta = timedelta(hours=sign * hours, minutes=sign * minutes)
        local_dt = row['dateTimeUpdated'] + delta
        return local_dt.replace(tzinfo=None)

    def offset_to_timedelta(offset_str: str) -> pd.Timedelta:
        import re

        s = offset_str.strip()
        m = re.match(r'^([+-]?)(\d{1,2})(?::?(\d{2}))?(?::?(\d{2}))?$', s)
        if not m:
            raise ValueError(f"Bad offset format: {offset_str}")
        sign = -1 if m.group(1) == '-' else 1
        h = int(m.group(2))
        m_ = int(m.group(3) or 0)
        sec = int(m.group(4) or 0)
        return pd.Timedelta(hours=sign*h, minutes=sign*m_, seconds=sign*sec)
    

    # Convert datetime column to pandas datetime type
    df[datetime_col] = pd.to_datetime(df[datetime_col])
    df = df.sort_values(datetime_col)

    # Define frequency based on resolution
    if resolution == "daily":
        freq = 'D'
    elif resolution == "hourly":
        freq = 'H'
    else:
        raise ValueError("Resolution must be 'daily' or 'hourly'")

    # Generate full date range
    full_range = pd.date_range(start=start_datetime, end=end_datetime, freq=freq)

    if resolution == "daily":
        try:
            org_timezone = get_patient_timezone(patient_data)
            org_tz = pytz.timezone(org_timezone)
            org_time = datetime.now(org_tz)
            # offset_str = f'{org_time.strftime("%z")[1:3]}:{org_time.strftime("%z")[3:]}'
            tz = org_time.strftime("%z")  # e.g. "+0700"
            offset_str = f"{tz[:3]}:{tz[3:]}"  # -> "+07:00"

            if not all(df['utc_offset'] == offset_str):
                df['localtime'] = df.apply(apply_utc_offset, axis=1)
                # df['utc_time'] = df['localtime'].apply(
                #     lambda x: org_tz.localize(x).astimezone(pytz.UTC).replace(tzinfo=None)
                # )

                offset = offset_to_timedelta(offset_str)
                df["localtime"] = pd.to_datetime(df["localtime"])
                df["utc_time"] = df["localtime"] - offset  # local = utc + offset => utc = local - offset

                df['dateTimeUpdated'] = df['utc_time']
                df.drop(columns=['localtime', 'utc_time'], inplace=True)
        except Exception as e:
            logging.error(f"Error converting datetimes for daily resolution: {e}", exc_info=True)

    # # Create a DataFrame of the full range and left-join to avoid index juggling
    # full_range_df = pd.DataFrame({datetime_col: full_range})

    # if df[datetime_col].duplicated().any():
    #     df = df.drop_duplicates(subset=[datetime_col], keep='last').reset_index(drop=True)

    # df = full_range_df.merge(df, on=datetime_col, how="left")

    if df['dateTimeUpdated'].duplicated().any():
        df = df.drop_duplicates(subset=['dateTimeUpdated'], keep='last')
        df = df.reset_index(drop=True)
    df = df.set_index(datetime_col)
    df = df.reindex(full_range)

    # Reset index and rename datetime column
    df = df.reset_index().rename(columns={'index': datetime_col})


    df[datetime_col] = df[datetime_col].dt.strftime(fmt)
    
    # df.drop(columns=[new_col], inplace=True)
    return df


def convert_datetime_to_start_or_end_of_the_day(input_datetime, offset_hour, offset_minute, convert_to, fmt="%Y-%m-%dT%H:%M:%S"):
    """Convert the input datetime string to either start (00:00:00) or end (23:59:59) in the UTC

    Args:
        input_datetime (str): input datetime
        offset_hour (int): utc offset (hour)
        offset_minute (init): utc offset (minute)
        convert_to (str): "start" or "end"
        fmt (str, optional): datetime format. Defaults to "%Y-%m-%dT%H:%M:%S".

    Returns:
        dateime.datetime: datetime output
    """
    output_datetime = (datetime.strptime(input_datetime, fmt)) + timedelta(hours=offset_hour, minutes=offset_minute)

    if convert_to == "start":
        output_datetime = output_datetime.replace(hour=0, minute=0, second=0)
    elif convert_to == "end":
        output_datetime = output_datetime.replace(hour=23, minute=59, second=59)

    output_datetime = output_datetime - timedelta(hours=offset_hour, minutes=offset_minute)
    return output_datetime


def get_patient_timezone(user_id):
    """
    Retrieves the timezone of a patient based on their user ID.

    Args:
        user_id (str or int): The unique identifier of the patient.
    Returns:
        str: The timezone of the patient's organization or "UTC" if not found.
    """

    url_GET_patient_utc_offset = urljoin(
        settings.UI_URL_REST_API_BASE,
        settings.UI_URL_REST_API_getPatientDetails
    )

    headers = {
        "accept": "*/*",
        "server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"],
        "Content-Type": "application/json",
    }
    url_resp = requests.get(url_GET_patient_utc_offset, params={"patientIds": user_id}, headers=headers)

    try:
        timezone = url_resp.json()[0]["patient"]["organization"]["timezone"]
        return timezone

    except Exception as e:
        logging.error(e)
        logging.info("Using UTC timezone")
        timezone = "UTC"
        return timezone


def insert_to_process_cache(item, source, aws_request_id):

    '''insert record to process-in-progress table when new sensor data  or health input comes
    item -> new sensor data  or health input data
    source -> source of data (sensor or health_input or other)
    aws_request_id ->aws request id
    '''
    try:
        logging.info(f'Sensor data received. Data : {item}')
        table_processing_in_progress = boto3.resource("dynamodb").Table(
            settings.table_processing_in_progress
        )

        source_configs = {
            "sensor": {
                "user_id": "userId",
                "timestamp_server_received": "dateTimeServerReceived",
                "data_source": "sensor",
                "cache_timestamp": "dateTime",
            },
            "health_input": {
                "user_id": "user_id",
                "timestamp_server_received": "datetime_server_received",
                "data_source": "health_input",
                "cache_timestamp": "datetime",
            },
            "other": {
                "user_id": "user_id",
                "timestamp_server_received": "datetime",
                "data_source": "other",
                "cache_timestamp": "datetime",
            },
            "emr": {
                "user_id": "user_id",
                "timestamp_server_received": "datetime",
                "data_source": "emr",
                "cache_timestamp": "datetime",
            },
        }

        current_timestamp = datetime.now()

        config = source_configs[source]
        process_item = {}
        process_item["user_id"] = item[config["user_id"]]
        process_item["data_source"] = config["data_source"]
        process_item["userid_datasource"] = f"{process_item['user_id']}#{process_item['data_source']}"
        process_item["timestamp_server_received"] = item[
            config["timestamp_server_received"]
        ]
        process_item["datetime"] = current_timestamp.strftime("%Y-%m-%d %H:%M:%S")
        process_item["aws_request_id "] = aws_request_id
        timezone = get_patient_timezone(process_item["user_id"])

        timezone_obj = pytz.timezone(timezone)

        # Get current time in this timezone
        now = datetime.now(timezone_obj)

        # Get UTC offset
        utc_offset = now.utcoffset()

        # Format the offset as ±HH:MM
        hours = utc_offset.total_seconds() // 3600
        minutes = (abs(utc_offset.seconds) // 60) % 60

        # Format the offset string as ±HH:MM
        formatted_offset = f"{int(hours):+03}:{int(minutes):02}"

        process_item["utc_offset"] = formatted_offset

        timestamp_daily = (
            pytz.utc.localize(
                datetime.strptime(
                    item[config["cache_timestamp"]], "%Y-%m-%d %H:%M:%S"
                )
            )
            .astimezone(timezone_obj)
            .replace(hour=0, minute=0, second=0)
            .astimezone(pytz.utc)
        )
        timestamp_hourly = (
            pytz.utc.localize(
                datetime.strptime(
                    item[config["cache_timestamp"]], "%Y-%m-%d %H:%M:%S"
                )
            )
            .astimezone(timezone_obj)
            .replace(minute=0, second=0)
            .astimezone(pytz.utc)
        )

        process_item["timestamp_daily"] = timestamp_daily.strftime("%Y-%m-%d %H:%M:%S")
        process_item["timestamp_hourly"] = timestamp_hourly.strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        table_processing_in_progress.put_item(Item=process_item)
        logging.info(f'Record created in process-in-progress. Content {process_item}')
        logging.info(f'record inserted to progress table  for patient {process_item["user_id"]} on {str(datetime.now())}')
    except Exception as e:
        exc_type, exc_value, exc_traceback = sys.exc_info()
        err = "\n".join(traceback.format_exception(*sys.exc_info()))
        logging.error("Error in insert_to_process_cache : {}".format(err))


def remove_processing_records(user_id: str, data_source: str, timestamp_field:str = None, timestamp: str = None) -> None:
    """
    Removes entries from the DynamoDB processing_in_progress_table for a specific user and data source
    where the 'timestamp' matches the given value.
    Args:
        user_id (str): The user ID whose data needs to be cleaned.
        data_source (str): The type of data (e.g., 'sensor', 'health_input').
        timestamp (str): The timestamp value to match against.
    Returns:
        None
    """

    table_processing_in_progress = boto3.resource("dynamodb").Table(settings.table_processing_in_progress)
    partition_key = f"{user_id}#{data_source}"
    logging.info(f"Attempting to delete records from table for user '{user_id}', type '{data_source}', timestamp '{timestamp}'")

    try:
        query_params = {
            "KeyConditionExpression": Key("userid_datasource").eq(partition_key)
        }
        if timestamp_field and timestamp:
            query_params["FilterExpression"] = Attr(timestamp_field).eq(timestamp)
        else:
            logging.info(f"No timestamp filter applied. All records for the {user_id} will be removed.")
        
        response = table_processing_in_progress.query(**query_params)
        items = response.get('Items', [])

        if not items:
            logging.info(f"No matching items found for '{partition_key}' with timestamp '{timestamp}'.")
            return

        for item in items:
            key_to_delete = {
                'userid_datasource': item['userid_datasource'],
                'datetime': item['datetime']
            }
            table_processing_in_progress.delete_item(Key=key_to_delete)
            logging.info(f"Deleted item: {key_to_delete}")

    except Exception as e:
        logging.error(f"Error while deleting records for '{partition_key}' with timestamp '{timestamp}': {e}", exc_info=True)



def update_device_last_connection(device_id, url_endpoint, auth_key, request_id=None):
    """
    Update device last connection time with App backend.

    Args:
        device_id (str): Device MAC ID.
        url_endpoint (str): API endpoint URL.
        auth_key (dict): Authorization headers.
        request_id (str, optional): Request ID for logging.

    Returns:
        dict: JSON response from the server, or error info.
    """
    payload = {
        "macId": device_id,
        "lastConnectionTime": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.000Z")
    }
    try:
        response = requests.post(url_endpoint, json=payload, headers=auth_key, timeout=10)
        # response.raise_for_status()
        result = response.json()
        logging.info({
            "request_id": request_id,
            "message": "Updated sensor last connection time in the App server",
            "payload": payload,
            "level": "info",
            "status_code": response.status_code,
        })
        return result
    except Exception as e:
        logging.error({
            "request_id": request_id,
            "message": f"Failed to update device last connection: {e}",
            "payload": payload,
            "level": "error",
        })
        return {"error": str(e)}


def fetch_patient_attributes(user_id, fields=None):

    """
        Fetch patient details from the API and optionally extract specific fields.

        Args:
            user_id (list): The patient userId(s). Can be a single ID or a list of IDs.
            fields (list of str, optional): List of fields to extract from each patient record.
                - If None, the function returns full records.
                - Supports nested keys using dot notation, e.g., "patient.firstName" or "aiSolutionSetting.probabilityThreshold".
                - If a nested field is missing, the value will be set to an empty string "".
                - The result dictionary will use only the **last key** of the dot notation as the key.

        Returns:
            dict: A dictionary keyed by `patientId` (as string), where each value is:
                - A dict of extracted fields if `fields` is provided.
                - The full patient record if `fields` is None.
    """

    def extract_fields(record, fields):
        result = {}
        for field in fields:

            if not isinstance(field, str):
                continue

            keys = field.split(".")
            value = record
            for key in keys:
                if isinstance(value, dict) and key in value:
                    value = value[key]
                else:
                    value = ""
                    break
            last_key = keys[-1] if keys[-1] else field
            result[last_key] = value
        return result

    PATIENT_DETAILS_GET_URL = urljoin(settings.UI_URL_REST_API_BASE, settings.UI_URL_REST_API_getPatientDetails)
    HEADERS = { 
            "accept": "*/*",
            "server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"],
            "Content-Type": "application/json",
        }

    url = f"{PATIENT_DETAILS_GET_URL}?patientIds={user_id}" 
    try:
        response = requests.get(url, headers=HEADERS, timeout=10)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        logging.error(f"Failed to fetch patient details: {e}")
        return {}
    
    if not fields:
        return data

    result_dict = {}
    for i in range(len(data)):
        user_key = str(data[i].get("patientId", ""))
        if fields:
            result_dict[user_key] = extract_fields(data[i], fields)
        else:
            result_dict[user_key] = data[i]

    return result_dict


def has_only_invalid_values(data, val_nan=settings.val_replace_NaN):

    """
    Recursively check if all values in a nested dict/list structure are -1 or the structure is empty.

    Args:
        data (dict | list | any): Nested structure to check.

    Returns:
        bool: True if all values are -1 or structure is empty, False if any value is not -1.
    """
    if data is None:
        return True
    if isinstance(data, dict):
        if not data:
            return True
        for value in data.values():
            if not has_only_invalid_values(value):
                return False
        return True
    elif isinstance(data, list):
        if not data:
            return True
        for item in data:
            if not has_only_invalid_values(item):
                return False
        return True
    else:
        return data == val_nan


def update_skin_contact_data(latest_item, new_item, latest_datetime):
    """
    Update or initialize the 'latest_skin_contact' field in a data record.

    This function merges the latest skin contact data with previously cached data,
    keeping only recent and valid entries within the defined cache window.
    It also ensures that HR and RR mode data are separately capped to the latest 4 entries each.

    Args:
        new_item (dict): The existing data record to be updated.
        latest_datetime (str): The latest datetime string in "%Y-%m-%d %H:%M:%S" format.
    """

    logging.info(f"Updating skin contact data {new_item} at {latest_datetime}. Incoming data {latest_item}")

    if 'latest_skin_contact' in new_item:
        skin_contact_data = new_item['latest_skin_contact']
        if latest_item:
            skin_contact_data.extend(latest_item)
        current_datetime_str = latest_datetime
        current_datetime = datetime.strptime(current_datetime_str, "%Y-%m-%d %H:%M:%S")
        cutoff_time = current_datetime - timedelta(minutes=settings.skin_contact_cache_window_minutes)

        latest_skin_contact_data = []
        for skin_contact in skin_contact_data:
            try:
                skin_contact_status = int(skin_contact.get("sensor_onskin_status", -1))
                skin_contact_datetime = datetime.strptime(
                    skin_contact.get("dateTime"), "%Y-%m-%d %H:%M:%S"
                )
                if skin_contact_status in (0, 1) and skin_contact_datetime >= cutoff_time:
                    latest_skin_contact_data.append(skin_contact)
            except Exception:
                continue

        new_item['latest_skin_contact'] = latest_skin_contact_data
    else:
        new_item['latest_skin_contact'] = latest_item

    return new_item


def backend_service_post_request(url: str, payload: dict,):
    """
    Generic POST request wrapper with optional retry support.
    """

    try:
        HEADERS = {
            "accept": "*/*",
            "server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"],
            "Content-Type": "application/json",
        }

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

        logging.info(f"[POST] URL: {url}, Payload: {payload}")
        response = session.post(
            url,
            headers=HEADERS,
            json=payload,
            timeout=settings.max_timeout
        )
        return response.status_code, response.text

    except Exception as e:
        logging.exception(f"[POST] Exception while calling URL: {url}")
        return 500, str(e)
