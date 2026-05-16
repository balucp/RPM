import json
import numpy as np
import boto3
import math

import lib_settings as settings
from boto3.dynamodb.conditions import Key

import logging
if len(logging.getLogger().handlers) > 0:
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)


def good_skin_contact(item):
    if item['sensor_onskin_status'] != 1:
        return False
    
    if item['dashboardMode'] == 'RR' and hasattr(item, 'skin_temperature') and item['skin_temperature'] < settings.threshold_skin_temperature_on_skin:
        return False

    if item['dashboardMode'] == 'RR' and hasattr(item, 'RR') and (item['RR'] == settings.val_replace_NaN or np.isnan(item['RR']) ):
        return False

    if item['dashboardMode'] == 'HR':
        if hasattr(item, 'HR') and (item['HR'] == settings.val_replace_NaN or np.isnan(item['HR']) ):
            return False
        if hasattr(item, 'SpO2') and (item['SpO2'] == settings.val_replace_NaN or np.isnan(item['SpO2']) ):
            return False

    if hasattr(item, 'accepted_frame_spo2_ratio') and item['accepted_frame_spo2_ratio'] < settings.threshold_accepted_frame_spo2_ratio:
        return False

    if hasattr(item, 'val_sd_signal_w_sqa') and item['val_sd_signal_w_sqa'] < settings.threshold_signal_sd:
        return False

    

    return True


def update(item):
    spot_cache_table = boto3.resource('dynamodb').Table(settings.table_spot_cache)
    user_id = item['userId']
    
    # Update the cache regardless of whether it is good data or not
    # Check to see if the cache is over the limit, if so remove the oldest entry (FIFO)
    queryItems = []
    spot_cache_query = spot_cache_table.query(
        KeyConditionExpression=Key('userId').eq(user_id)
    )
    if len(spot_cache_query['Items']) > 0:
        queryItems.extend(spot_cache_query['Items'])

    while spot_cache_query.get('LastEvaluatedKey'):
        spot_cache_query = spot_cache_table.query(
            ExclusiveStartKey=spot_cache_query['LastEvaluatedKey'], 
            KeyConditionExpression=Key('userId').eq(user_id)
        )
        queryItems.extend(spot_cache_query['Items'])

    if len(queryItems) > 0 and len(queryItems) >= settings.SPOT_CACHE_MAX_LEN:
        oldest_entry = queryItems[0]
        spot_cache_table.delete_item(
            Key={
                'userId': user_id,
                'dateTimeServerReceived': oldest_entry['dateTimeServerReceived']
            }
        )

    # Get additional fields to cache
    if 'sensorID' in item:
        item['sensor_id'] = item['sensorID']

    # Finally cache the item
    spot_cache_table.put_item(Item=item)
