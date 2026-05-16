
import json
import numpy as np
import datetime
import boto3

import lib_common as common
import lib_settings as settings
import lib_query
from urllib.parse import urljoin

from boto3.dynamodb.conditions import Key
from decimal import Decimal

import logging
if len(logging.getLogger().handlers) > 0:
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)


def handle_update_cache_query(event, dateTime):
    
    def get_only_valid_medians(medians, metric_cache_table, user_id):
        # Logic is to retrieve the previous set of cache first
        previous = []
        metric_cache_query = metric_cache_table.query(
            KeyConditionExpression=Key('userId').eq(str(user_id)),
            ScanIndexForward=False,
            Limit=1
        )
        if len(metric_cache_query['Items']) > 0:
            previous.extend(metric_cache_query['Items'])
        
        # If there is no previous medians, then no choice but to update it as it is, regardless of validity
        if len(previous) == 0:
            return medians
        previous = previous[0]

        # If any of the current medians are invalid, we use the previous set of cache instead (assuming the previous set will always contain all valid medians)
        for k, v in medians.items():
            if not v or v == settings.val_replace_NaN:
                medians[k] = previous[k]

        return medians


    body = json.loads(event['body'])
    for user_id in body['ids']:

        # Need check if user is in demo_id
        if str(user_id) in settings.list_demo_id:
            msg = 'Specified id {} is not actual user. Cache is not updated.'.format(str(user_id))
            logging.info(msg)
            continue
        stop_date = dateTime
        utc_offset = common.get_utc_offset(body['utc_offset'])
        
        # Check vital signs table if within the last day are there any updates
        offset = datetime.timedelta(hours=utc_offset['hours'], minutes=utc_offset['minutes'])
        if (stop_date + offset).hour == 0 and (stop_date + offset).minute == 0:
            start_date = (stop_date + offset) - datetime.timedelta(days=1)
        else:
            start_date = (stop_date + offset).replace(hour=0, minute=0, second=0)
        start_date = start_date - offset

        stop_date_str = datetime.datetime.strftime(stop_date, '%Y-%m-%d %H:%M:%S')
        start_date_str = datetime.datetime.strftime(start_date, '%Y-%m-%d %H:%M:%S')
        
        vital_signs_table = boto3.resource('dynamodb').Table(settings.table_data)
        # vital_signs_items = vital_signs_table.query(
        #     KeyConditionExpression=Key('userId').eq(user_id) & Key('dateTime').between(start_date_str, stop_date_str)
        # )['Items']

        vital_signs_items = []
        vital_signs_query = vital_signs_table.query(
            KeyConditionExpression=Key('userId').eq(str(user_id)) & Key('dateTime').between(start_date_str, stop_date_str)
        )
        if len(vital_signs_query['Items']) > 0:
            vital_signs_items.extend(vital_signs_query['Items'])

        while vital_signs_query.get('LastEvaluatedKey'):
            vital_signs_query = vital_signs_table.query(
                ExclusiveStartKey=vital_signs_query['LastEvaluatedKey'], 
                KeyConditionExpression=Key('userId').eq(str(user_id))
            )
            vital_signs_items.extend(vital_signs_query['Items'])

        # If there is:
        if len(vital_signs_items) > 0:
            cache = {}
            metric_cache_table = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)

        #   - calculate daily median
            medians = get_daily_medians(str(user_id), start_date, stop_date, utc_offset, vital_signs_table)
            medians = get_only_valid_medians(medians, metric_cache_table, user_id)
            cache.update(medians)
        
        #   - additionally cache these data:
            #TODO:QH: last_sync should come from the spot table ordered by last_sync
            # For now we iterate through all the records (for the past 1 day) to find the newest dateTimeGatewaySent value
            # THIS IS VERY INEFFICIENT
            cache['last_sync'] = lib_query.get_latest_datetime(vital_signs_items, 'dateTimeGatewaySent')
            
        
            # These values are not found in the raw sensor data and are dummy cached for future use
            cache['BP_Sys'] = settings.val_replace_NaN
            cache['BP_Dia'] = settings.val_replace_NaN
            cache['flag'] = settings.val_replace_NaN
            cache['flag_notification'] = '--'

        
        #   - if len(cache table) > MAX_CACHE_LEN, delete the oldest value in the cache table
            queryItems = []
            metric_cache_query = metric_cache_table.query(
                KeyConditionExpression=Key('userId').eq(str(user_id))
            )
            if len(metric_cache_query['Items']) > 0:
                queryItems.extend(metric_cache_query['Items'])

            while metric_cache_query.get('LastEvaluatedKey'):
                metric_cache_query = metric_cache_table.query(
                    ExclusiveStartKey=metric_cache_query['LastEvaluatedKey'], 
                    KeyConditionExpression=Key('userId').eq(str(user_id))
                )
                queryItems.extend(metric_cache_query['Items'])
            
            if len(queryItems) > 0 and len(queryItems) > settings.METRIC_CACHE_MAX_LEN:
                oldest_entry = queryItems[0]
                metric_cache_table.delete_item(
                    Key={
                        'userId': str(user_id),
                        'dateTimeUpdated': oldest_entry['dateTimeUpdated']
                    }
                )

        #   - update the cache table
            cache['userId'] = str(user_id)
            cache['dateTimeUpdated'] = str(stop_date_str)
            metric_cache_table.put_item(Item=cache)
            
    return event


def get_daily_medians(userID, start_date, stop_date, utc_offset, vital_signs_table):

    data_length = (stop_date - start_date).days + 1
    
    desired_attr = ['RR', 'HR', 'SpO2', 'RR_TD', 'RR_DC', 'body_temperature', 'skin_temperature']
    cond_attr = ['RR', 'HR', 'HR', 'RR', 'RR', 'RR', 'RR']

    assert len(desired_attr) == len(cond_attr)


    queryItems = []
    queryResponse = vital_signs_table.query(
        KeyConditionExpression=Key('userId').eq(userID) & Key('dateTime').between(str(start_date), str(stop_date))
    )
    
    if len(queryResponse['Items']) > 0:
        queryItems.extend(queryResponse['Items'])
    
    while queryResponse.get('LastEvaluatedKey'):
        queryResponse = vital_signs_table.query(
            ExclusiveStartKey=queryResponse['LastEvaluatedKey'], 
            KeyConditionExpression=Key('userId').eq(userID) & Key('dateTime').between(str(start_date), str(stop_date))
        )
        queryItems.extend(queryResponse['Items'])

   
    listTimeOutput = []
    for i in range(data_length, 0, -1):
        offset = datetime.timedelta(hours=utc_offset['hours'], minutes=utc_offset['minutes'])
        min_hr_finger_required = settings.min_hr_finger_required_within_day
        tempDateTime = (stop_date + offset).replace(hour=0, minute=0, second=0) - datetime.timedelta(days=i - 1)
        tempDateTime = tempDateTime - offset
        listTimeOutput.append(tempDateTime)

    if not(len(listTimeOutput) > 0 and listTimeOutput[-1] == stop_date):
        listTimeOutput = listTimeOutput + [stop_date]
    # listTimeOutput = listTimeOutput + [stop_date]

    

    items = queryItems.copy()

    medians = {}
    median_val = {}

    for i, attr in enumerate(desired_attr):
        median_val[attr] = []

        
    timeLower = listTimeOutput[0]
    timeUpper = listTimeOutput[1]

    items, tempItem = lib_query.extract_items_in_range_and_remove_from_original(items, timeLower, timeUpper)
    tempItem = common.remove_bad_data(tempItem)
    tempItem = common.filter_data_based_on_quality_status(tempItem, settings.list_quality_to_keep)

    rr_idx_latest = common.get_last_index_with_key_value(tempItem, 'dashboardMode', 'RR')
    hr_idx_latest = common.get_last_index_with_key_value(tempItem, 'dashboardMode', 'HR')

    if rr_idx_latest is not None:
        rr_idx_latest = rr_idx_latest[-1]    
        medians['dateTime_latest_valid_chest'] = tempItem[rr_idx_latest]["dateTime"]
    
    if hr_idx_latest is not None:
        hr_idx_latest = hr_idx_latest[-1]    
        medians['dateTime_latest_valid_finger'] = tempItem[hr_idx_latest]["dateTime"]
            
    for i, attr in enumerate(desired_attr):

        # Step 1 - Extract from Sensor information
        attr_val = lib_query.collect_same_key_from_list_of_dict_into_array(tempItem, 'dashboardMode', cond_attr[i], attr)

        # combine HR from finger with chest if number of HR from finger is lesser than threshold
        if attr == 'HR' and len(attr_val) < min_hr_finger_required:
            tempValHR_from_chest = lib_query.collect_same_key_from_list_of_dict_into_array(tempItem, 'dashboardMode', 'RR', 'HR')
            attr_val = np.append(attr_val, tempValHR_from_chest)

        # Step 2 - Calculate the statistics
        tmp_median, _ = lib_query.calculate_stat_np1Darray(attr_val, settings.val_replace_NaN, True, 'median')

        # Step 3 - Add it into the list
        if isinstance(tmp_median, float):
            tmp_median = Decimal(str(tmp_median))

        # median_val[attr] = np.append(median_val[attr], tmp_median)
        # medians[attr] = median_val[attr].tolist()

        medians[attr] = tmp_median

    return medians



@common.check_valid_server_server_auth
def lambda_handler(event, context):
    logging.info(event)
    
    successful = False

    try:
        # modify input for AWS SAM
        resource_path_end = event['path'].replace("/", "")
        body = json.loads(event['body'])        
        date_time = body['date_time']
        dateTime = datetime.datetime.strptime(date_time, '%Y-%m-%dT%H:%M:%S.%fZ') # to datetime formatto datetime format
        if resource_path_end == 'update_cache':
            response = handle_update_cache_query(event, dateTime)
            successful = True
        else:
            response = 'Invalid endpoint'
    
    except Exception as e:
        logging.error('Exception: {}'.format(e))
        response = 'Exception has occurred'

    finally:
        return {
            'statusCode': 200 if successful else 400,
            'headers': {
                'Access-Control-Allow-Headers' : 'Content-Type',
                'Access-Control-Allow-Origin': '*', # Allow from anywhere 
                'Access-Control-Allow-Methods': 'GET' # Allow only GET request 
            },
            'body': json.dumps({
                'statusCode': 200 if successful else 400,
                'response': response,
            })
        }


