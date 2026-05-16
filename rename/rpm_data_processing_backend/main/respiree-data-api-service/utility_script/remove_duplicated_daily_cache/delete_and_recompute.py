"""
    This script reads a list of items marked for deletion from an Excel file
    (data_to_delete.xlsx) and removes those items from the DynamoDB
    daily cache table defined in settings.table_metric_daily_cache.

    # Get all records with duplication in the new df
    # Case 1: Has 1 or more duplicate with different utc_offset --> df_conflict
    # Case 2: utc_offset and datetime_local missing --> df_missing_cols
    # Case 3: No duplicate, do nothing

    # For case 1:
    #    1. Group by userId and date (from datetime_local)
    #    2. Re-calculate daily cache for -1, 0, +1 day based on date (from datetime_local)
    #    3. Delete old rows with userId and date

    # For case 2:
    #    1. Re-calculate daily cache for -1, 0, +1 day based on date (from dateTimeUpdated)
    #    2. Delete old rows with userId and dateTimeUpdated
"""

import os
import sys
import boto3
import pandas as pd
from datetime import datetime, timedelta
import pytz
import numpy as np
from boto3.dynamodb.conditions import Key, Attr
from decimal import Decimal


SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../../all_functions')))
import lib_settings as settings
import lib_update_cache_incremental as cache_incremental
import lib_common as common

table = boto3.resource("dynamodb").Table(settings.table_data)
table_gateway_ping = boto3.resource("dynamodb").Table(settings.table_gateway_ping)
table_metric_daily_cache = boto3.resource("dynamodb").Table(settings.table_metric_daily_cache)
dbPrimaryKey = settings.db_primary_key

class EarlyWarningScore:

    def __init__(self, data):
        """initialize parameters

        Args:
            data (dict): data consists of vitals
        """

        required_keys = ["rr", "hr", "spo2", "bp_sys", "temp", "supplemental_oxygen", "avpu"]
        if not any(key in data and data[key] is not None for key in data):
            raise ValueError("At least one required element must be present")

        self.data = {
            "rr": data.get("rr", None),
            "hr": data.get("hr", None),
            "spo2": data.get("spo2", None),
            "bp_sys": data.get("bp_sys", None),
            "temp": data.get("temp", None),
            "supplemental_oxygen": data.get("supplemental_oxygen", None),
            "avpu": data.get("avpu", None),
        }


    def compute_news(
        self,
        rr: None,
        hr: None,
        spo2: None,
        temp: None,
        bp_sys=None,
        supplemental_oxygen=None,
        avpu=None,
    ):
        """compute EWS using NEWS method
        reference: https://www.mdcalc.com/national-early-warning-score-news

        Args:
            rr (int): respiration rate
            hr (int): heart rate
            spo2 (int): oxygen saturation
            temp (float): body temperature
            bp_sys (int, optional): systolic blood pressure. Defaults to None.
            supplemental_oxygen (str, optional): supplemental oxygen. Defaults to None.
            avpu (str, optional): conciousness. Defaults to None.

        Raises:
            ValueError: _description_

        Returns:
            int: NEWS score
        """

        score = 0

        # compute score for RR
        if rr is None:
            score += 0
        elif rr < 0:
            raise ValueError(f"Invalid rr value ({rr})")
        elif (rr <= 8) or (rr >= 25):
            score += 3
        elif (rr >= 9) and (rr <= 11):
            score += 1
        elif (rr >= 12) and (rr <= 20):
            score += 0
        elif (rr >= 21) and (rr <= 24):
            score += 2
        else:
            raise ValueError(f"Invalid rr value ({rr})")

        # compute score for spo2
        if spo2 is None:
            score += 0
        elif spo2 < 0:
            raise ValueError(f"Invalid spo2 value ({spo2})")
        elif spo2 <= 91:
            score += 3
        elif (spo2 >= 92) and (spo2 <= 93):
            score += 2
        elif (spo2 >= 94) and (spo2 <= 95):
            score += 1
        elif spo2 >= 96:
            score += 0
        else:
            raise ValueError(f"Invalid spo2 value ({spo2})")

        # compute score for temp
        if temp is None:
            score += 0
        elif temp < 0:
            raise ValueError(f"Invalid temp value ({temp})")
        elif temp <= 35.0:
            score += 3
        elif (temp >= 35.1) and (temp <= 36.0):
            score += 1
        elif (temp >= 36.1) and (temp <= 38.0):
            score += 0
        elif (temp >= 38.1) and (temp <= 39.0):
            score += 1
        elif temp >= 39.1:
            score += 2
        else:
            raise ValueError(f"Invalid temp value ({temp})")

        # compute score for hr
        if hr is None:
            score += 0
        elif hr < 0:
            raise ValueError(f"Invalid hr value ({hr})")
        elif hr <= 40:
            score += 3
        elif (hr >= 41) and (hr <= 50):
            score += 1
        elif (hr >= 51) and (hr <= 90):
            score += 0
        elif (hr >= 91) and (hr <= 110):
            score += 1
        elif (hr >= 111) and (hr <= 130):
            score += 2
        elif hr >= 131:
            score += 3
        else:
            raise ValueError(f"Invalid hr value ({hr})")

        # compute score for bp_sys
        if bp_sys is None:
            score += 0
        elif bp_sys < 0:
            raise ValueError(f"Invalid bp_sys value ({bp_sys})")
        elif bp_sys <= 90:
            score += 3
        elif (bp_sys >= 91) and (bp_sys <= 100):
            score += 2
        elif (bp_sys >= 101) and (bp_sys <= 110):
            score += 1
        elif (bp_sys >= 111) and (bp_sys <= 219):
            score += 0
        elif bp_sys >= 220:
            score += 3
        else:
            raise ValueError(f"Invalid bp_sys value ({bp_sys})")

        # compute score for avpu
        if avpu is None:
            score += 0
        elif avpu == "A":
            score += 0
        elif avpu in ["V", "P", "U"]:
            score += 3
        else:
            raise ValueError(f"Invalid avpu value ({avpu})")

        # compute score for supplemental_oxygen
        if supplemental_oxygen is None:
            score += 0
        elif supplemental_oxygen == "No":
            score += 0
        elif supplemental_oxygen == "Yes":
            score += 2
        else:
            raise ValueError(
                f"Invalid supplemental_oxygen value ({supplemental_oxygen})"
            )

        return score

    def get_score(self, ews_type: str) -> int:
        """compute score

        Args:
            ews_type (str): type of ews score (valid is NEWS)

        Raises:
            ValueError: missing required parameters
            ValueError: incorrect EWS type

        Returns:
            int: score
        """

        # validate data. return error if any of the required data missing
        # required_input = ["rr", "spo2", "temp", "hr"]
        # if not (set(required_input).issubset(set(self.data.keys()))):
        #     raise ValueError("Not all required elements are available")

        # remove rr,hr,spo2,temp that is < 0
        if (self.data["rr"] != None) and (self.data["rr"] < 0):
            raise ValueError("RR is < 0")

        if (self.data["hr"] != None) and (self.data["hr"] < 0):
            raise ValueError("HR is < 0")

        if (self.data["spo2"] != None) and (self.data["spo2"] < 0):
            raise ValueError("SpO2 is < 0")
                
        if (self.data["temp"] != None) and (self.data["temp"] < 0):
            raise ValueError("Temp is < 0")

        # check bp_sys
        if "bp_sys" in list(self.data.keys()):
            bp_sys = self.data["bp_sys"]
        else:
            bp_sys = None

        # check supplemental_oxygen
        if "supplemental_oxygen" in list(self.data.keys()):
            supplemental_oxygen = self.data["supplemental_oxygen"]
        else:
            supplemental_oxygen = None

        # check avpu
        if "avpu" in list(self.data.keys()):
            avpu = self.data["avpu"]
        else:
            avpu = None

        if ews_type == "NEWS":
            # run computation
            score = self.compute_news(
                self.data["rr"],
                self.data["hr"],
                self.data["spo2"],
                self.data["temp"],
                bp_sys,
                supplemental_oxygen,
                avpu,
            )
        else:
            raise ValueError("EWS type is invalid.")

        return score

def handle_conflict_data(df, recompute=False):
    if df.empty:
        print("No rows to delete.")
        return
    else:
        print(f"Deleting {len(df)} records.")

    # identify the timezone of each patient
    timezone_dict = {}
    distinct_users = df['userId'].unique().tolist()
    print('distinct_users>>>',distinct_users)
    for patient in distinct_users:
        org_timezone = common.get_patient_timezone(patient)
        org_tz = pytz.timezone(org_timezone)
        org_time = datetime.now(org_tz)
        offset_str = f'{org_time.strftime("%z")[0:3]}:{org_time.strftime("%z")[3:]}'
        timezone_dict[str(patient)] = offset_str
    print(timezone_dict)

    # groupby the df by userId & date
    grouped = df.groupby(['userId', 'date'])

    for (user, day), group in grouped:
  
        # find the new dateTimeUpdated using datetime_local and offset
        # user_id = user
        user_id =  str(user) if isinstance(user, np.integer) else str(user)
        day =  day.strftime("%Y-%m-%d %H:%M:%S") if isinstance(day, pd.Timestamp) else str(day)
        datetime_local = day + ' 00:00:00'
        offset_str = str(timezone_dict[user_id]).strip()
        offset_hours = int(offset_str.split(':')[0])
        offset_minutes = int(offset_str.split(':')[1]) if ':' in offset_str else 0
        calculated_datetime_updated = pd.to_datetime(datetime_local) - pd.Timedelta(hours=offset_hours, minutes=offset_minutes)

        group_copy = group.copy()
        has_daily_cache = False # This varible check correct  record is present in  daily cache table

        print('Searching for daily cache record WHERE dateTimeUpdated = ',calculated_datetime_updated, 'AND userId = ',user_id)

        #iterate each record in the group
        for i, row in group_copy.iterrows():
            datetime_updated = row.get('dateTimeUpdated')

            # if new dateTimeUpdated is same as old dateTimeUpdated,
            # then no need to do recalculation of daily cache.keep the old daily cache record as it is
            if calculated_datetime_updated == pd.to_datetime(datetime_updated):
                has_daily_cache = True
                print('daily cache already calculated correctly on ',calculated_datetime_updated)

            # if new dateTimeUpdated and   old dateTimeUpdated are different,
            # then delete the old record in daily cache 
            else:
                key = {
                    "userId": row["userId"],
                    "dateTimeUpdated": row["dateTimeUpdated"]
                }
                table_metric_daily_cache.delete_item(Key=key)
                print(f"Deleted conflict records: {key}")

        if  has_daily_cache == False:

            # recalculate daily cache with new dateTimeUpdated 
            start_date = calculated_datetime_updated
            print(f"Recomputing daily cache for userId={user_id}, dateTimeUpdated={start_date}")
            stop_date = start_date + timedelta(days=1) - timedelta(seconds=1)
            response = run_update_daily_cache(
                user_id=user_id,
                start_datetime=start_date,
                stop_datetime=stop_date,
                old_item=None,
                new_item=None,
                be_offset=timezone_dict[user_id],
                datetime_local=None
            )
            print(f"\t\t Result from handle_update_daily_cache => {response}")

            compliance_utc_offset = [offset_hours, offset_minutes]
            compliance_start_datetime = start_date
            compliance_stop_datetime = stop_date
            compliance_output = update_sync_compliance(user_id, compliance_start_datetime, compliance_stop_datetime, 1, 'daily', 'dateTimeSensor', compliance_utc_offset)
            print(f"\t\t Result from update_sync_compliance => {compliance_output}")

        print()


def handle_missing_data(df, recompute=False):
    if df.empty:
        print("No rows to delete.")
        return
    else:
        print(f"Deleting {len(df)} records.")

    # identify the timezone of each patient
    timezone_dict = {}
    distinct_users = df['userId'].unique().tolist()
    print('distinct_users>>>',distinct_users)
    for user in distinct_users:
        org_timezone = common.get_patient_timezone(user)
        org_tz = pytz.timezone(org_timezone)
        org_time = datetime.now(org_tz)
        offset_str = f'{org_time.strftime("%z")[0:3]}:{org_time.strftime("%z")[3:]}'
        timezone_dict[user] = offset_str
    print('timezone_dict>>>',timezone_dict)

    for i, row in df.iterrows():

        # find the new dateTimeUpdated using datetime_local and offset
        datetime_updated = row.get('dateTimeUpdated').split()
        datetime_local = datetime_updated[0] + ' 00:00:00'
        user_id = row.get('userId')
        offset_str = str(timezone_dict[user_id]).strip()
        offset_hours = int(offset_str.split(':')[0])
        offset_minutes = int(offset_str.split(':')[1]) if ':' in offset_str else 0
        calculated_datetime_updated = pd.to_datetime(datetime_local) - pd.Timedelta(hours=offset_hours, minutes=offset_minutes)
        print('Processing for daily cache record WHERE dateTimeUpdated = ',calculated_datetime_updated, 'AND userId = ',user_id)

        # delete the old record in daily cache
        key = {
            "userId": row["userId"],
            "dateTimeUpdated": row["dateTimeUpdated"]
        }
        table_metric_daily_cache.delete_item(Key=key)
        print(f"Deleted item: {key}")


        # recalculate daily cache on day before new dateTimeUpdated 
        start_date = calculated_datetime_updated - timedelta(days=1)
        stop_date = start_date + timedelta(days=1) - timedelta(seconds=1)
        response = run_update_daily_cache(
            user_id=user_id,
            start_datetime=start_date,
            stop_datetime=stop_date,
            old_item=None,
            new_item=None,
            be_offset=timezone_dict[user_id],
            datetime_local=datetime_local
        )

        compliance_utc_offset = [offset_hours, offset_minutes]
        compliance_start_datetime = start_date
        compliance_stop_datetime = stop_date
        compliance_output = update_sync_compliance(user_id, compliance_start_datetime, compliance_stop_datetime, 1, 'daily', 'dateTimeSensor', compliance_utc_offset)

        print(f"(BEFORE) Recomputed  daily cache for userId={user_id}, date={start_date}")
        print(f"\t\t Result from run_update_daily_cache => {response}")
        print(f"\t\t Result from update_sync_compliance => {compliance_output}")


        # recalculate daily cache on day of new   dateTimeUpdated 
        start_date = calculated_datetime_updated
        stop_date = start_date + timedelta(days=1) - timedelta(seconds=1)
        response = run_update_daily_cache(
            user_id=user_id,
            start_datetime=start_date,
            stop_datetime=stop_date,
            old_item=None,
            new_item=None,
            be_offset=timezone_dict[user_id],
            datetime_local=datetime_local
        )

        compliance_utc_offset = [offset_hours, offset_minutes]
        compliance_start_datetime = start_date
        compliance_stop_datetime = stop_date
        compliance_output = update_sync_compliance(user_id, compliance_start_datetime, compliance_stop_datetime, 1, 'daily', 'dateTimeSensor', compliance_utc_offset)

        print(f"(ON) Recomputed daily cache for userId={user_id}, date={start_date}")
        print(f"\t\t Result from run_update_daily_cache => {response}")
        print(f"\t\t Result from update_sync_compliance => {compliance_output}")


        # recalculate daily cache on day after new  dateTimeUpdated 
        start_date = calculated_datetime_updated + timedelta(days=1)
        stop_date = start_date + timedelta(days=1) - timedelta(seconds=1)
        response = run_update_daily_cache(
            user_id=user_id,
            start_datetime=start_date,
            stop_datetime=stop_date,
            old_item=None,
            new_item=None,
            be_offset=timezone_dict[user_id],
            datetime_local=datetime_local
        )

        compliance_utc_offset = [offset_hours, offset_minutes]
        compliance_start_datetime = start_date
        compliance_stop_datetime = stop_date
        compliance_output = update_sync_compliance(user_id, compliance_start_datetime, compliance_stop_datetime, 1, 'daily', 'dateTimeSensor', compliance_utc_offset)

        print(f"(AFTER) Recomputed daily cache for userId={user_id}, date={start_date}")
        print(f"\t\t Result from run_update_daily_cache => {response}")
        print(f"\t\t Result from update_sync_compliance => {compliance_output}")

        print()


def update_sync_compliance(userID, startDateTime, stopDateTime, data_length, resolution, key_dataSync, utc_offset):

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
                tempDateTime = startDateTime + timedelta(hours=i)
                listTimeOutput.append(tempDateTime)
        #daily
        if resolution=='daily':
            for i in range(data_length, 0, -1):
                offset = timedelta(hours=utc_offset[0], minutes=utc_offset[1])
                tempDateTime = (stopDateTime + offset).replace(hour=0, minute=0, second=0) - timedelta(days=i - 1)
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
                date_object = datetime.strptime(dateTimeGatewayReceivedList[j], "%Y-%m-%dT%H:%M:%S.%fZ")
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
        list_minutes_rr = calculate_sensor_duration(rr_items, key_dataSync, key_recordReceivedByGateway, key_dashboardMode, df_selected, key_dateTimeServerReceived, data_length, startDateTime, stopDateTime, resolution, utc_offset)
        list_minutes_rr = list_minutes_rr.tolist()
        list_hour_rr = [a/60 for a in list_minutes_rr]

        #chest (two sensor mode)
        hr_items = [d for d in queryItemsSensorDuration if d.get("dashboardMode") == "HR"]      
        hr_items = sorted(hr_items, key=lambda x: x[key_dateTimeServerReceived])                             
        list_minutes_hr = calculate_sensor_duration(hr_items, key_dataSync, key_recordReceivedByGateway, key_dashboardMode, df_selected, key_dateTimeServerReceived, data_length, startDateTime, stopDateTime, resolution, utc_offset)        
        list_minutes_hr = list_minutes_hr.tolist()
        list_hour_hr = [a/60 for a in list_minutes_hr]

        #all or one sensor mode
        list_minutes_all = calculate_sensor_duration(queryItemsSensorDuration, key_dataSync, 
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
            print('userID {} found {} items between [{}] and [{}]'.format(userID, len(queryItems), str(startDateTime), str(stopDateTime)))

            listTimeOutput = []
            #hourly
            if resolution=='hourly':
                for i in range(0, data_length):
                    tempDateTime = startDateTime + timedelta(hours=i)
                    listTimeOutput.append(tempDateTime)
    
            #daily
            if resolution=='daily':
                for i in range(data_length, 0, -1):
                    offset = timedelta(hours=utc_offset[0], minutes=utc_offset[1])
                    tempDateTime = (stopDateTime + offset).replace(hour=0, minute=0, second=0) - timedelta(days=i - 1)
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

        def create_update_cache_entry(cache_table, key_dict, output_entry):
            expected_keys = {
                'userId',
                'dateTimeUpdated',
                'has_manual_reading',
                'has_valid_other_reading',
                'utc_offset',
                'datetime_local',
                'listdate'
            }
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
                unexpected_keys = set(item.keys()) - expected_keys
                if unexpected_keys:
                    cache_table.put_item(Item=item)

        if resolution == "hourly":
            cache_table = boto3.resource("dynamodb").Table(settings.table_metric_hourly_cache)
            key = "listtime"
        else:
            cache_table = boto3.resource("dynamodb").Table(settings.table_metric_daily_cache)
            key = "listdate"

        output['datetime_local'] = [str(datetime.strptime(dt, "%Y-%m-%d %H:%M:%S") + timedelta(hours=utc_offset[0], minutes=utc_offset[1])) for dt in output[key]]
        output['utc_offset'] = [f"{utc_offset[0]:02}:{utc_offset[1]:02}"] * len(output[key])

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
            create_update_cache_entry(cache_table, key_dict, output_entry)



    return output


def calculate_sensor_duration(
    queryItemsSensorDuration,
    key_dataSync,
    key_recordReceivedByGateway,
    key_dashboardMode,
    df_selected,
    key_dateTimeServerReceived,
    data_length,
    startDateTime,
    stopDateTime,
    resolution,
    utc_offset,
):
    listTimeOutput = []
    # hourly
    if resolution == "hourly":
        for i in range(0, data_length):
            tempDateTime = startDateTime + timedelta(hours=i)
            listTimeOutput.append(tempDateTime)

    # daily
    if resolution == "daily":
        for i in range(data_length, 0, -1):
            offset = timedelta(hours=utc_offset[0], minutes=utc_offset[1])
            tempDateTime = (stopDateTime + offset).replace(
                hour=0, minute=0, second=0
            ) - timedelta(days=i - 1)
            tempDateTime = tempDateTime - offset
            listTimeOutput.append(tempDateTime)

    listTimeOutput = listTimeOutput + [stopDateTime]
    ## Convert item to DataFrame
    df = pd.DataFrame(queryItemsSensorDuration)
    if not df.empty:
        df = df.sort_values("dateTime", ascending=True).drop_duplicates(
            subset=["dateTime"], keep="last"
        )

    required_keys = [
        key_dataSync,
        key_recordReceivedByGateway,
        key_dashboardMode,
        key_dateTimeServerReceived,
    ]

    if all(key in df.columns for key in required_keys):
        df_selected = df[required_keys]
        list_datetime = np.array([])
        list_minutesServerReceived = np.array([])
        for i in range(1, len(listTimeOutput)):
            timeLowerDateTime = listTimeOutput[i - 1]
            timeUpperDateTime = listTimeOutput[i]

            timeLower = str(timeLowerDateTime)
            timeUpper = str(timeUpperDateTime)

            df_selected_filtered = df_selected[
                (df_selected[key_dateTimeServerReceived] >= timeLower)
                & (df_selected[key_dateTimeServerReceived] < timeUpper)
            ]
            dateTimeServerReceivedList = df_selected[
                (df_selected[key_dateTimeServerReceived] >= timeLower)
                & (df_selected[key_dateTimeServerReceived] < timeUpper)
            ]
            dateTimeServerDateObjList = np.array([])
            sensor_online = 0
            dateTimeServerReceivedList = dateTimeServerReceivedList[
                key_dateTimeServerReceived
            ].tolist()

            for j in range(0, len(dateTimeServerReceivedList)):
                date_object = datetime.strptime(
                    dateTimeServerReceivedList[j], "%Y-%m-%d %H:%M:%S"
                )
                dateTimeServerDateObjList = np.append(
                    dateTimeServerDateObjList, date_object
                )

            for m in range(len(dateTimeServerDateObjList) - 1, -1, -1):
                if len(dateTimeServerDateObjList) != 0:
                    diff = (
                        dateTimeServerDateObjList[m] - dateTimeServerDateObjList[m - 1]
                    )
                    diff_min = (abs(diff).total_seconds()) / 60
                    if (
                        diff_min <= 10
                        and dateTimeServerDateObjList[m - 1]
                        != dateTimeServerDateObjList[m]
                    ):
                        sensor_online += diff_min
                    else:
                        sensor_online += 5
                # only one data point
                else:
                    sensor_online += 5

            """
                save timestamp
                convert daily datetime to local date
                """
            if resolution == "daily":

                timeLowerConverted = (
                    timeLowerDateTime
                    + timedelta(hours=utc_offset[0])
                    + timedelta(minutes=utc_offset[1])
                )
                timeUpperConverted = (
                    timeUpperDateTime
                    + timedelta(hours=utc_offset[0])
                    + timedelta(minutes=utc_offset[1])
                )

                timeLower = str(timeLowerConverted)
                timeUpper = str(timeUpperConverted)

                timeLower = timeLower.split(" ")[0]
                timeUpper = timeUpper.split(" ")[0]

            elif resolution == "hourly":

                timeLower = timeLower.split(":")[0]
                timeUpper = timeUpper.split(":")[0]

                timeLower = timeLower + ":00:00"
                timeUpper = timeUpper + ":00:00"

            list_datetime = np.append(list_datetime, timeLower)
            dateTimeServerReceivedList.extend(
                df_selected_filtered[key_dateTimeServerReceived].tolist()
            )
            list_minutesServerReceived = np.append(
                list_minutesServerReceived, sensor_online
            )
        return list_minutesServerReceived

    else:
        list_minutesServerReceived = np.array([0] * len(listTimeOutput))
        return list_minutesServerReceived



def run_update_daily_cache(user_id: str, stop_datetime: datetime, start_datetime: datetime = None, old_item: dict = None, new_item: dict = None, be_offset: str = None, datetime_local: str = None):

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

    medians = cache_incremental.get_daily_medians(
        user_id=str(user_id),
        start_date_utc_str=start_datetime.strftime('%Y-%m-%d %H:%M:%S'),
        stop_date_utc_str=stop_datetime.strftime('%Y-%m-%d %H:%M:%S'),
        attributes=attributes_to_update
    )

    expected_keys = {
        'userId',
        'dateTimeUpdated',
        'has_manual_reading',
        'has_valid_other_reading',
        'utc_offset',
        'datetime_local',
        'listdate'
    }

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
                class_ews = EarlyWarningScore(input_for_ews)
                item["NEWS"] = class_ews.get_score("NEWS")
            except Exception as e:
                print(f"ERROR when computing ews. error message is {e}.")
                pass
        
        # Set the patient's current UTC offset based on their organization timezone
        item["utc_offset"] = be_offset
        if datetime_local:
            item['datetime_local'] = datetime_local

        item = {k: (v if (type(v)==str) else Decimal("{:.2f}".format(v))) for k, v in item.items()}

        unexpected_keys = set(item.keys()) - expected_keys
        if unexpected_keys:
            metric_cache.put_item(Item=item)
            return item

    return None



if __name__ == "__main__":

    df_conflict = pd.read_csv(os.path.join(SCRIPT_DIR, f"rows_conflict.csv"))
    df_conflict["userId"] = df_conflict["userId"].astype(str)
    handle_conflict_data(df_conflict, True)

    df_misssing_cols = pd.read_csv(os.path.join(SCRIPT_DIR, f"rows_missing_cols.csv"))
    df_misssing_cols["userId"] = df_misssing_cols["userId"].astype(str)
    handle_missing_data(df_misssing_cols, True)


