import boto3
import os
import sys
import pandas as pd
from boto3.dynamodb.conditions import Key, Attr
from pathlib import Path
from decimal import Decimal

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))

import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions.lib_update_cache_incremental import (
    daily_start_stop_timeframe,
    handle_update_daily_cache,
    hourly_start_stop_timeframe,
    handle_update_hourly_cache
)
from all_functions.lib_query import (
    EarlyWarningScore,
)


def calculate_news(data):

    try:
        data = {
            key: None if value == 'nan' else value for key, value in data.items()
        }

        if any(key in ['RR','HR','SpO2','BP_Sys','body_temperature'] for key in data) :
            input_for_ews = {
                "rr": data.get("RR", None),
                "hr": data.get("HR", None),
                "spo2": data.get("SpO2", None),
                "bp_sys": data.get("BP_Sys", None),
                "temp": data.get("body_temperature", None),
            }

            class_ews = EarlyWarningScore(input_for_ews)
            news_score = class_ews.get_score("NEWS")
            return news_score
        else:
            return None

    except Exception as e:
        print(e)
        return None
    

if __name__ == "__main__":

    print("Execution started...!!!")

    user_id = '1803'  # user_id
    start_datetime = '2025-04-02 08:30:35' # start  datetime
    stop_datetime = '2025-04-02 08:45:35' # end datetime
    app_id = "mj7rfl8r0p" # dev -> "mj7rfl8r0p"  staging -> "vvy8n94bto" us-prod -> "rj20wlhfmf"


    """ init aws resources """
    s3_resource = boto3.resource("s3")
    dynamodb = boto3.resource("dynamodb")

    table_sensor_data_name = f"respiree-data-processing-{app_id}"
    table_hourly_cache_name = f"respiree-metric-hourly-cache-{app_id}"
    table_hourly_staging_name = f"respiree-staging-{app_id}"

    table_sensor_data = dynamodb.Table(table_sensor_data_name)
    table_hourly_staging_data = dynamodb.Table(table_hourly_staging_name)
    table_hourly_cache_data = dynamodb.Table(table_hourly_cache_name)

    hourly_timestamp_list = []
    daily_timestamp_list = []


    # fetch the sensor data
    response = table_sensor_data.query(
        KeyConditionExpression=Key("userId").eq(user_id)
        & Key("dateTime").between(str(start_datetime), str(stop_datetime))
    )

    sensor_query_items = response['Items']
    while response.get('LastEvaluatedKey'):
        response = table_sensor_data.query(
            ExclusiveStartKey=response['LastEvaluatedKey'], 
            KeyConditionExpression=Key("userId").eq(user_id)
            & Key("dateTime").between(str(start_datetime), str(stop_datetime))
        )
        sensor_query_items.extend(response['Items'])



    for data in sensor_query_items:

        # find start & end of hour
        hourly_start_date, hourly_stop_date = hourly_start_stop_timeframe(user_id=data['userId'], time_utc_str=data['dateTime'])

        hourly_dict = {}
        hourly_dict['start_date'] = hourly_start_date
        hourly_dict['stop_date'] = hourly_stop_date

        if hourly_dict not in hourly_timestamp_list:
            hourly_timestamp_list.append(hourly_dict)


        # find start & end of day
        daily_start_date, daily_stop_date = daily_start_stop_timeframe(user_id=data['userId'], time_utc_str=data['dateTime'])


        daily_dict = {}
        daily_dict['start_date'] = daily_start_date
        daily_dict['stop_date'] = daily_stop_date

        if daily_dict not in daily_timestamp_list:
            daily_timestamp_list.append(daily_dict)



    # hourly cache calculation
    for item in hourly_timestamp_list:

        print(f'started hourly calculations from {item["start_date"]} to {item["stop_date"]} for userid = {user_id}')

        hourly_data = handle_update_hourly_cache(
            user_id=user_id,
            start_datetime=item['start_date'],
            stop_datetime=item['stop_date'],
        )

        #calculate NEWS
        news_score = calculate_news(hourly_data)

        if news_score is not None:
            news_value = Decimal(str(news_score))
            table_hourly_cache_data.update_item(
                Key={"userId": hourly_data['userId'], "dateTimeUpdated": hourly_data['dateTimeUpdated']},
                UpdateExpression="SET NEWS = :news",
                ExpressionAttributeValues={":news": news_value},
            )

        #delete record from hourly staging table
        key_to_delete = {
            'userId': hourly_data['userId'],
            'dateTimeUpdated': hourly_data['dateTimeUpdated']
        }
        table_hourly_staging_data.delete_item(Key=key_to_delete)

        print(f'completed hourly calculations from {item["start_date"]} to {item["stop_date"]} for userid = {user_id}')



    # daily cache calculation
    for item in daily_timestamp_list:

        print(f'started daily calculations from {item["start_date"]} to {item["stop_date"]} for userid = {user_id}')

        #trigger daily cache
        daily_data = handle_update_daily_cache(
            user_id=user_id,
            start_datetime=item['start_date'],
            stop_datetime=item['stop_date'],
        )

        print(f'completed daily calculations from {item["start_date"]} to {item["stop_date"]} for userid = {user_id}')

    print("Execution completed...!!!")
 