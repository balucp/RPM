import numpy as np
import datetime
import json
import pandas as pd
import boto3
from boto3.dynamodb.conditions import Key, Attr
import lib_settings as settings
import lib_common as comm
import logging
from decimal import Decimal
import lib_common as common
import math
import pytz
import sys
import traceback
import requests
from datetime import timedelta
from urllib.parse import urljoin

import lib_query_data_syncing as lib_data_syncing

import logging
if len(logging.getLogger().handlers) > 0:
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)

dbPrimaryKey = settings.db_primary_key
dbSortKey = settings.db_sort_key
table = boto3.resource("dynamodb").Table(settings.table_data)
table_gateway_ping = boto3.resource("dynamodb").Table(settings.table_gateway_ping)


def cache_table_update(user_id, timestamp, key_data_sync):
    try:
        # Parse timestamp
        if 'T' in timestamp:
            startDateTime = datetime.datetime.strptime(timestamp.split('.')[0], "%Y-%m-%dT%H:%M:%S")
        else:
            startDateTime = datetime.datetime.strptime(timestamp, '%Y-%m-%d %H:%M:%S')

        # Get timezone offset
        timezone = common.get_patient_timezone(user_id)
        offset = datetime.datetime.now(pytz.timezone(timezone)).utcoffset()
        org_time = datetime.datetime.now(pytz.timezone(timezone))
        offset_str = f'{org_time.strftime("%z")[0:3]}:{org_time.strftime("%z")[3:]}'
        sign = 1 if offset_str[0] == '+' else -1
        hours = int(offset_str[1:3])
        minutes = int(offset_str[4:6])
        utc_offset = [sign * hours, sign * minutes]

        # Daily time range
        target_datetime = startDateTime + timedelta(hours=utc_offset[0], minutes=utc_offset[1])
        start_of_day = target_datetime.replace(hour=0, minute=0, second=0)
        end_of_day = target_datetime.replace(hour=23, minute=59, second=59)
        dailystartDateTime = start_of_day - timedelta(hours=utc_offset[0], minutes=utc_offset[1])
        dailystopDateTime = end_of_day - timedelta(hours=utc_offset[0], minutes=utc_offset[1])

        # Align time to start of the hour
        startDateTime = startDateTime.replace(minute=0, second=0)
        stopDateTime = (startDateTime + datetime.timedelta(hours=1)).replace(minute=0, second=0)
        
        # Compute data lengths
        hourly_data_length = math.ceil((stopDateTime - startDateTime).total_seconds() / 3600)
        daily_data_length = (dailystopDateTime - dailystartDateTime).days + 1
        
        # Update sync compliance
        update_sync_compliance(user_id, startDateTime, stopDateTime, hourly_data_length, "hourly", key_data_sync, utc_offset, offset_str)
        update_sync_compliance(user_id, dailystartDateTime, dailystopDateTime, daily_data_length, "daily", key_data_sync, utc_offset, offset_str)
    
    except Exception as e:
        logging.error(f'Error updating cache table: {str(e)}')

def update_sync_compliance(userID, startDateTime, stopDateTime, data_length, resolution, key_dataSync, utc_offset, offset_str):

    key_recordReceivedByGateway = 'recordReceivedByGateway'
    key_dashboardMode = 'dashboardMode'
    key_dateTimeServerReceived='dateTimeServerReceived'
    """
    need to sort by gateway datetime
    """
    df_selected = []
    queryResponse = table.query(
        KeyConditionExpression=Key(dbPrimaryKey).eq(userID),
        FilterExpression=Attr(key_dataSync).between(str(startDateTime), str(stopDateTime))
    )
    
    queryItems = queryResponse['Items']
    while queryResponse.get('LastEvaluatedKey'):
        queryResponse = table.query(
            ExclusiveStartKey=queryResponse['LastEvaluatedKey'], 
            KeyConditionExpression=Key(dbPrimaryKey).eq(userID),
            FilterExpression=Attr(key_dataSync).between(str(startDateTime), str(stopDateTime)),
        )
        queryItems.extend(queryResponse['Items'])
    
    queryResponseSensorDuration = table.query(
        KeyConditionExpression=Key(dbPrimaryKey).eq(userID),
        FilterExpression=Attr(key_dateTimeServerReceived).between(str(startDateTime), str(stopDateTime))
    )
    
    queryItemsSensorDuration = queryResponseSensorDuration['Items']
    while queryResponseSensorDuration.get('LastEvaluatedKey'):
        queryResponseSensorDuration = table.query(
            ExclusiveStartKey=queryResponseSensorDuration['LastEvaluatedKey'], 
            KeyConditionExpression=Key(dbPrimaryKey).eq(userID),
            FilterExpression=Attr(key_dateTimeServerReceived).between(str(startDateTime), str(stopDateTime)),
        )
        queryItemsSensorDuration.extend(queryResponseSensorDuration['Items'])

   
    queryResponseGateway = table_gateway_ping.query(
            IndexName='userId-ping_timestamp-index',
            KeyConditionExpression=Key('userId').eq(int(userID)) & Key('ping_timestamp').between(startDateTime.isoformat(), stopDateTime.isoformat()),
            # FilterExpression=Attr('ping_timestamp').between(str(startDateTime), str(stopDateTime))
    )
    
    queryItemsGateway = queryResponseGateway['Items']
    while queryResponseGateway.get('LastEvaluatedKey'):
        queryResponseGateway = table_gateway_ping.query(
            IndexName='userId-ping_timestamp-index',
            ExclusiveStartKey=queryResponseGateway['LastEvaluatedKey'], 
            KeyConditionExpression=Key('userId').eq(int(userID)) & Key('ping_timestamp').between(startDateTime.isoformat(), stopDateTime.isoformat()),
        )
        queryItemsGateway.extend(queryResponseGateway['Items'])
   
    output = {}
   
 
    #online duration of gateway
    if len(queryItemsGateway) > 0:
        ## Convert item to DataFrame
        df = pd.DataFrame(queryItemsGateway)

        df_selected = df.sort_values('ping_timestamp', ascending=True).drop_duplicates(subset=['ping_timestamp'],keep='last') # remove duplicates
        listTimeOutput = []

        #hourly
        if resolution=='hourly':
            for i in range(0, data_length):
                tempDateTime = startDateTime + datetime.timedelta(hours=i)
                listTimeOutput.append(tempDateTime)
        #daily
        if resolution=='daily':
            for i in range(data_length, 0, -1):
                offset = datetime.timedelta(hours=utc_offset[0], minutes=utc_offset[1])
                tempDateTime = (stopDateTime + offset).replace(hour=0, minute=0, second=0) - datetime.timedelta(days=i - 1)
                tempDateTime = tempDateTime - offset
                listTimeOutput.append(tempDateTime)
        
        listTimeOutput = listTimeOutput+[stopDateTime]
        list_datetime = np.array([])
        list_recordReceivedByGateway_to_duration_hrs = np.array([])
        list_recordReceivedByGateway_to_duration_hrs_rr = np.array([])
        list_recordReceivedByGateway_to_duration_hrs_hr = np.array([])       
        list_minutesGatewayReceived = np.array([])
        
        for i in range(1, len(listTimeOutput)):
            timeLowerDateTime = listTimeOutput[i-1]
            timeUpperDateTime = listTimeOutput[i]
            timeLower = str(timeLowerDateTime)
            timeUpper = str(timeUpperDateTime)
            
            df_selected_filtered = df_selected[(df_selected['ping_timestamp'] >= timeLowerDateTime.isoformat()[:-3]+'Z') & (df_selected['ping_timestamp'] < timeUpperDateTime.isoformat()[:-3]+'Z')]
         
            dateTimeGatewayDateObjList=np.array([])
            gateway_online = 0
            dateTimeGatewayReceivedList = df_selected_filtered['ping_timestamp'].tolist()
          
            for j in range(0, len(dateTimeGatewayReceivedList)):
                date_object = datetime.datetime.strptime(dateTimeGatewayReceivedList[j], "%Y-%m-%dT%H:%M:%S.%fZ")
                dateTimeGatewayDateObjList = np.append(dateTimeGatewayDateObjList, date_object)
          
            for m in range(len(dateTimeGatewayDateObjList)-1, -1, -1):
                if(len(dateTimeGatewayDateObjList)!=0):
                    diff = dateTimeGatewayDateObjList[m] - dateTimeGatewayDateObjList[m-1]
                    diff_min = (abs(diff).total_seconds())/60
            
                    if(diff_min <= 10):
                        gateway_online += diff_min
                    else:
                        gateway_online += 5
                #only one data point
                else:
                    gateway_online+=5

            """
            save timestamp
            convert daily datetime to local date
            """
            timeLowerDateTime = listTimeOutput[i-1]
            timeUpperDateTime = listTimeOutput[i]
            
            if resolution == 'daily':
                timeLower = str(timeLowerDateTime)
                timeUpper = str(timeUpperDateTime)

            elif resolution == 'hourly':
                timeLower = timeLower.split(':')[0]
                timeUpper = timeUpper.split(':')[0]
                timeLower = timeLower + ':00:00'
                timeUpper = timeUpper + ':00:00'

            list_datetime = np.append(list_datetime, timeLower)
            dateTimeGatewayReceivedList.extend(df_selected_filtered['ping_timestamp'].tolist())
            list_minutesGatewayReceived = np.append(list_minutesGatewayReceived, gateway_online)
    
        recordDateMinuteGateway = list_minutesGatewayReceived.tolist()
        recordDateHourGateway = [a/60 for a in recordDateMinuteGateway]
        
        if resolution == 'hourly':
            output['listtime'] = list_datetime.tolist()
            output['listtimehr']  = list_datetime.tolist()
        elif resolution == 'daily':
            output['listdate'] = list_datetime.tolist()
            
        output['recordDateHourGateway'] = recordDateHourGateway
     
    #online duration of sensor
    if len(queryItemsSensorDuration) > 0:

        #finger (two sensor mode)
        rr_items = [d for d in queryItemsSensorDuration if d.get("dashboardMode") == "RR"]       
        rr_items = sorted(rr_items, key=lambda x: x[key_dateTimeServerReceived])   
        list_minutes_rr = lib_data_syncing.calculate_sensor_duration(rr_items, key_dataSync, key_recordReceivedByGateway, key_dashboardMode, df_selected, key_dateTimeServerReceived, data_length, startDateTime, stopDateTime, resolution, utc_offset)
        list_minutes_rr = list_minutes_rr.tolist()
        list_hour_rr = [a/60 for a in list_minutes_rr]

        #chest (two sensor mode)
        hr_items = [d for d in queryItemsSensorDuration if d.get("dashboardMode") == "HR"]      
        hr_items = sorted(hr_items, key=lambda x: x[key_dateTimeServerReceived])                             
        list_minutes_hr = lib_data_syncing.calculate_sensor_duration(hr_items, key_dataSync, key_recordReceivedByGateway, key_dashboardMode, df_selected, key_dateTimeServerReceived, data_length, startDateTime, stopDateTime, resolution, utc_offset)        
        list_minutes_hr = list_minutes_hr.tolist()
        list_hour_hr = [a/60 for a in list_minutes_hr]

        #all or one sensor mode
        list_minutes_all = lib_data_syncing.calculate_sensor_duration(queryItemsSensorDuration, key_dataSync, 
        key_recordReceivedByGateway, key_dashboardMode, df_selected, key_dateTimeServerReceived, data_length, startDateTime, stopDateTime, resolution, utc_offset)        
        list_minutes_all = list_minutes_all.tolist()     
        list_hour_all = [a/60 for a in list_minutes_all]           

        output['recordDateHourServer'] = list_hour_all
        output['recordDateHourServerRR'] = list_hour_rr
        output['recordDateHourServerHR'] = list_hour_hr
        
    #data collection
    if len(queryItems) > 0:
      
        ## Convert item to DataFrame
        df = pd.DataFrame(queryItems)

        df = df.sort_values('dateTime', ascending=True).drop_duplicates(subset=['dateTime'],keep='last') # remove duplicates
        try:
            df_selected = df[[key_dataSync, key_recordReceivedByGateway, key_dashboardMode, key_dateTimeServerReceived]]
            df_selected['duration_hrs'] = 0.0
            df_selected['duration_hrs_hr'] = 0.0
            df_selected['duration_hrs_rr'] = 0.0
            df_selected.loc[df_selected[key_dashboardMode] == 'RR', 'duration_hrs'] = df_selected.loc[df_selected[key_dashboardMode] == 'RR', key_recordReceivedByGateway].astype(float)*(0.06/60/60)
            df_selected.loc[df_selected[key_dashboardMode] == 'HR', 'duration_hrs'] = df_selected.loc[df_selected[key_dashboardMode] == 'HR', key_recordReceivedByGateway].astype(float)*(0.04/60/60)
            df_selected.loc[df_selected[key_dashboardMode] == 'HR', 'duration_hrs_hr'] = df_selected.loc[df_selected[key_dashboardMode] == 'HR', key_recordReceivedByGateway].astype(float)*(0.04/60/60)
            df_selected.loc[df_selected[key_dashboardMode] == 'RR', 'duration_hrs_rr'] = df_selected.loc[df_selected[key_dashboardMode] == 'RR', key_recordReceivedByGateway].astype(float)*(0.06/60/60)
            logging.info('userID {} found {} items between [{}] and [{}]'.format(userID, len(queryItems), str(startDateTime), str(stopDateTime)))

            listTimeOutput = []
            #hourly
            if resolution=='hourly':
                for i in range(0, data_length):
                    tempDateTime = startDateTime + datetime.timedelta(hours=i)
                    listTimeOutput.append(tempDateTime)
    
            #daily
            if resolution=='daily':
                for i in range(data_length, 0, -1):
                    offset = datetime.timedelta(hours=utc_offset[0], minutes=utc_offset[1])
                    tempDateTime = (stopDateTime + offset).replace(hour=0, minute=0, second=0) - datetime.timedelta(days=i - 1)
                    tempDateTime = tempDateTime - offset
                    listTimeOutput.append(tempDateTime)
            
            listTimeOutput = listTimeOutput+[stopDateTime]
            list_datetime = np.array([])
            list_recordReceivedByGateway_to_duration_hrs = np.array([])
            list_recordReceivedByGateway_to_duration_hrs_rr = np.array([])
            list_recordReceivedByGateway_to_duration_hrs_hr = np.array([])
        
            for i in range(1, len(listTimeOutput)):
       
                timeLowerDateTime = listTimeOutput[i-1]
                timeUpperDateTime = listTimeOutput[i]    
                timeLower = str(timeLowerDateTime)
                timeUpper = str(timeUpperDateTime)
          
                df_selected_filtered = df_selected[(df_selected[key_dataSync] >= timeLower) & (df_selected[key_dataSync] < timeUpper)]
                df_selected_filtered_hr =  df_selected[(df_selected[key_dataSync] >= timeLower) & (df_selected[key_dataSync] < timeUpper) & (df_selected[key_dashboardMode]=='HR')]
                df_selected_filtered_rr = df_selected[(df_selected[key_dataSync] >= timeLower) & (df_selected[key_dataSync] < timeUpper) & (df_selected[key_dashboardMode]=='RR')]
                recordReceivedByGateway_to_duration_hrs = df_selected_filtered['duration_hrs'].sum()
                recordReceivedByGateway_to_duration_hrs_hr = df_selected_filtered_hr['duration_hrs_hr'].sum()
                recordReceivedByGateway_to_duration_hrs_rr = df_selected_filtered_rr['duration_hrs_rr'].sum()
                
                """
                save timestamp
                convert daily datetime to local date
                """
                if resolution=='daily':                   
                    timeLower = str(timeLowerDateTime)
                    timeUpper = str(timeUpperDateTime)
    
                elif resolution=='hourly':
                    timeLower = timeLower.split(':')[0]
                    timeUpper = timeUpper.split(':')[0] 
                    timeLower = timeLower + ":00:00"
                    timeUpper = timeUpper + ":00:00"
                
                list_datetime = np.append(list_datetime, timeLower)
                list_recordReceivedByGateway_to_duration_hrs = np.append(list_recordReceivedByGateway_to_duration_hrs, recordReceivedByGateway_to_duration_hrs)
                list_recordReceivedByGateway_to_duration_hrs_hr = np.append(list_recordReceivedByGateway_to_duration_hrs_hr, recordReceivedByGateway_to_duration_hrs_hr)
                list_recordReceivedByGateway_to_duration_hrs_rr = np.append(list_recordReceivedByGateway_to_duration_hrs_rr, recordReceivedByGateway_to_duration_hrs_rr)
             
            if resolution == 'hourly':
                output['listtime'] = list_datetime.tolist()
            elif resolution == 'daily':
                output['listdate'] = list_datetime.tolist()
            
            output['recordReceivedByGateway_to_duration_hrs'] = list_recordReceivedByGateway_to_duration_hrs.tolist()
            output['recordReceivedByGateway_to_duration_hrs_finger'] = list_recordReceivedByGateway_to_duration_hrs_hr.tolist()
            output['recordReceivedByGateway_to_duration_hrs_chest'] = list_recordReceivedByGateway_to_duration_hrs_rr.tolist()
        
        except KeyError:
            pass
      
    # Create or Update metric cache
    if len(output) > 0:

        def create_update_cache_entry(cache_table, key_dict, output_entry, resolution):

            if resolution == 'daily':
                try:
                    latest_response = cache_table.query(
                        KeyConditionExpression=Key("userId").eq(key_dict["userId"]),
                        ScanIndexForward=False,
                        Limit=1 
                    )
                    items = latest_response.get("Items", [])
                    latest_item = items[0] if items else None
                    latest_utc_offset = latest_item.get("utc_offset") if latest_item else None
                    incoming_utc_offset = output_entry.get("utc_offset")
                    latest_local_time = latest_item.get("datetime_local") if latest_item else None
                    incoming_local_time = output_entry.get("datetime_local")
                    logging.info(f"latest_utc_offset {latest_utc_offset}, incoming_utc_offset {incoming_utc_offset}, latest_local_time {latest_local_time}, incoming_local_time {incoming_local_time}") 
                    if latest_utc_offset != incoming_utc_offset and latest_local_time == incoming_local_time:
                        remove_key_dict = { "userId": latest_item["userId"], 
                                            "dateTimeUpdated": latest_item["dateTimeUpdated"]}
                        logging.info(f"Entry existing for same date, Removing to avoid duplication. {remove_key_dict}")
                        cache_table.delete_item(Key=remove_key_dict)
                except Exception as e:
                    logging.error(f"Error while checking and removing duplicate entries: {e}")

            # Check if the entry exists
            response = cache_table.get_item(Key=key_dict)
            
            if 'Item' in response:  # Entry exists, update it
                update_expressions = []
                expression_values = {}
                primary_keys = set(key_dict.keys())
                
                for attr, value in output_entry.items():
                    if value is not None and attr not in primary_keys:
                        update_expressions.append(f"{attr} = :{attr}")
                        expression_values[f":{attr}"] = value
                
                if not update_expressions:
                    return
                
                update_expression = "SET " + ", ".join(update_expressions)
                cache_table.update_item(
                    Key=key_dict,
                    UpdateExpression=update_expression,
                    ExpressionAttributeValues=expression_values
                )
            else:  # Entry does not exist, create it
                item = {**key_dict, **output_entry}
                cache_table.put_item(Item=item)

        if resolution == "hourly":
            cache_table = boto3.resource("dynamodb").Table(settings.table_metric_hourly_cache)
            key = "listtime"
        else:
            cache_table = boto3.resource("dynamodb").Table(settings.table_metric_daily_cache)
            key = "listdate"

        output['datetime_local'] = [str(datetime.datetime.strptime(dt, "%Y-%m-%d %H:%M:%S") + timedelta(hours=utc_offset[0], minutes=utc_offset[1])) for dt in output[key]]
        output['utc_offset'] = [offset_str] * len(output[key])

        output_updated = common.convert_floats_to_decimals(output)
        for index, value in enumerate(output_updated[key]):
            output_entry = {
                "userId": userID,
                key: value,
                "dateTimeUpdated": value,
                "datetime_local" : output_updated["datetime_local"][index],
                "utc_offset" : output_updated["utc_offset"][index],
            }
            if len(queryItemsGateway) > 0:
                if resolution == "hourly":
                    output_entry["listtimehr"] = output_updated["listtimehr"][index]
                if output_updated["recordDateHourGateway"][index] != 0:
                    output_entry["recordDateHourGateway"] = output_updated["recordDateHourGateway"][index]
            if len(queryItemsSensorDuration) > 0:
                if output_updated["recordDateHourServer"][index] != 0:
                    output_entry["recordDateHourServer"] = output_updated["recordDateHourServer"][index]
                if output_updated["recordDateHourServerRR"][index] != 0:
                    output_entry["recordDateHourServerRR"] = output_updated["recordDateHourServerRR"][index]
                if output_updated["recordDateHourServerHR"][index] != 0:
                    output_entry["recordDateHourServerHR"] = output_updated["recordDateHourServerHR"][index]
            if len(queryItems) > 0:
                if output_updated["recordReceivedByGateway_to_duration_hrs"][index] != 0:
                    output_entry["recordReceivedByGateway_to_duration_hrs"] = output_updated["recordReceivedByGateway_to_duration_hrs"][index]
                if output_updated["recordReceivedByGateway_to_duration_hrs_finger"][index] != 0:
                    output_entry["recordReceivedByGateway_to_duration_hrs_finger"] = output_updated["recordReceivedByGateway_to_duration_hrs_finger"][index]
                if output_updated["recordReceivedByGateway_to_duration_hrs_chest"][index] != 0:
                    output_entry["recordReceivedByGateway_to_duration_hrs_chest"] = output_updated["recordReceivedByGateway_to_duration_hrs_chest"][index]

            key_dict = {"userId": userID, "dateTimeUpdated": value}
            create_update_cache_entry(cache_table, key_dict, output_entry, resolution)

            logging.info(f"output_entry =  {output_entry}")

            try:

                if resolution=='daily': 

                    data_sync_cache_limit = 2
                    cache_end_datetime = value
                    cache_start_datetime = datetime.datetime.strptime(value, "%Y-%m-%d %H:%M:%S") - timedelta(days=data_sync_cache_limit)
                    logging.info(f"cache_start_datetime =  {cache_start_datetime} &  cache_end_datetime = {cache_end_datetime}")

                    projection_fields = "datetime_local, recordReceivedByGateway_to_duration_hrs_finger, recordReceivedByGateway_to_duration_hrs_chest"

                    response = cache_table.query(
                        KeyConditionExpression=Key("userId").eq(userID)
                        & Key("dateTimeUpdated").between(str(cache_start_datetime), str(cache_end_datetime)),
                        ProjectionExpression=projection_fields,
                        ScanIndexForward=False,
                    )

                    new_data_sync_list = []

                    for item in response['Items']:
                        new_data_sync_dict = {}
                        if 'recordReceivedByGateway_to_duration_hrs_chest' in item:
                            new_data_sync_dict['amount_data_in_hrs_chest'] = item['recordReceivedByGateway_to_duration_hrs_chest']
                        if 'recordReceivedByGateway_to_duration_hrs_finger' in item:
                            new_data_sync_dict['amount_data_in_hrs_finger'] = item['recordReceivedByGateway_to_duration_hrs_finger']
                        if 'datetime_local' in item:
                            new_data_sync_dict['timestamp'] = datetime.datetime.strptime(item['datetime_local'], "%Y-%m-%d %H:%M:%S").strftime("%Y-%m-%d")
                        if new_data_sync_dict:
                            new_data_sync_list.append(new_data_sync_dict)
                    try:
                        timestamps = []
                        chest_values = []
                        finger_values = []
                        for entry in new_data_sync_list:
                            timestamps.append(entry.get("timestamp"))
                            chest_val = entry.get("amount_data_in_hrs_chest")
                            if isinstance(chest_val, Decimal):
                                chest_val = float(chest_val)
                            chest_values.append(chest_val)
                            finger_val = entry.get("amount_data_in_hrs_finger")
                            if isinstance(finger_val, Decimal):
                                finger_val = float(finger_val)
                            finger_values.append(finger_val)
                        data = {
                            "timestamp": timestamps,
                            "amountDataInHrsChest": chest_values,
                            "amountDataInHrsFinger": finger_values
                        }
                        payload = {
                            "data": [
                                {
                                    "userId": int(userID),
                                    "source": settings.datasource_to_payload_mapping.get("sensor"),
                                    "data_collection" : data
                                }
                            ]
                        }
                        mastercache_post_url = urljoin(
                            settings.UI_URL_REST_API_BASE, settings.UI_URL_REST_API_MASTER_CACHE
                        )
                        status_code, message = common.backend_service_post_request(mastercache_post_url, payload)
                        if status_code in range(200, 300):
                            logging.info(f"[NEWS] Master Cache updated successfully for user {userID}. {message}")
                        else:
                            logging.warning(f"[NEWS] Failed to update Master Cache for user {userID}. {message}")
                    except Exception as e:
                        logging.error(f"Error while preparing payload for Master Cache update for user {userID}. Error: {str(e)}")

                    table_patient_list_cache = boto3.resource("dynamodb").Table(settings.table_patient_list_cache)

                    PATIENT_DETAILS_GET_URL = urljoin(
                        settings.UI_URL_REST_API_BASE, settings.UI_URL_REST_API_getPatientDetails
                    )
                    HEADERS = {
                        "accept": "*/*",
                        "server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"],
                        "Content-Type": "application/json",
                    }
                    url = f"{PATIENT_DETAILS_GET_URL}?patientIds={userID}"
                    response = requests.get(url, headers=HEADERS)

                    if response.status_code == 200:

                        patient_details = response.json()
                        organization_id = patient_details[0]["patient"]["organization"]["id"]


                        resolution_type_list = ['daily', 'hourly', 'minutes']

                        for resolution_type in resolution_type_list:

                            patient_list_cache_response = table_patient_list_cache.query(
                                KeyConditionExpression=Key('organization_id').eq(organization_id)
                                & Key("sk").eq(f'{resolution_type}#{userID}')
                            )

                            if len(patient_list_cache_response['Items']) > 0:

                                for record in patient_list_cache_response['Items']:

                                    response = table_patient_list_cache.update_item(
                                        Key={
                                            'organization_id': record['organization_id'],
                                            'sk': record['sk']
                                        },
                                        UpdateExpression='SET data_sync = :ds',
                                        ExpressionAttributeValues={
                                            ':ds': new_data_sync_list
                                        },
                                        ReturnValues='UPDATED_NEW'
                                    )

                            else:
                                patient_list_cache = {
                                'organization_id' : organization_id,
                                'sk' : f'{resolution_type}#{userID}',
                                'data_sync' : new_data_sync_list
                                }
                                table_patient_list_cache.put_item(Item=patient_list_cache)
                            logging.info(f"completed update_patient_list_cache from lib compliance {resolution_type}{userID}")
                    else:
                        logging.error(f"Error in {url}")

            except Exception as e:
                exc_type, exc_value, exc_traceback = sys.exc_info()
                err = "\n".join(traceback.format_exception(*sys.exc_info()))
                logging.error(f"Error in update_patient_list_cache from lib compliance(). error message is {err}")

    return output
