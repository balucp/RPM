import numpy as np
import datetime
import pandas as pd
import boto3
from boto3.dynamodb.conditions import Key, Attr
import lib_settings as settings
import lib_common as comm
import logging

dbPrimaryKey = settings.db_primary_key
dbSortKey = settings.db_sort_key
replace_empty_val = 0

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
            tempDateTime = startDateTime + datetime.timedelta(hours=i)
            listTimeOutput.append(tempDateTime)

    # daily
    if resolution == "daily":
        for i in range(data_length, 0, -1):
            offset = datetime.timedelta(hours=utc_offset[0], minutes=utc_offset[1])
            tempDateTime = (stopDateTime + offset).replace(
                hour=0, minute=0, second=0
            ) - datetime.timedelta(days=i - 1)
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
                date_object = datetime.datetime.strptime(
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
                    + datetime.timedelta(hours=utc_offset[0])
                    + datetime.timedelta(minutes=utc_offset[1])
                )
                timeUpperConverted = (
                    timeUpperDateTime
                    + datetime.timedelta(hours=utc_offset[0])
                    + datetime.timedelta(minutes=utc_offset[1])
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


def get_data_syncing_trends(
    userID, startDateTime, stopDateTime, resolution, utc_offset, fmt="%Y-%m-%d %H:%M:%S"
):

    projection_fields = "recordDateHourServer, recordDateHourServerRR, recordDateHourServerHR, recordDateHourGateway, recordReceivedByGateway_to_duration_hrs, recordReceivedByGateway_to_duration_hrs_finger, recordReceivedByGateway_to_duration_hrs_chest"

    if resolution == "daily":

        startDateTime = comm.convert_datetime_to_start_or_end_of_the_day(str(startDateTime), utc_offset[0], utc_offset[1], "start", fmt)
        stopDateTime = comm.convert_datetime_to_start_or_end_of_the_day(str(stopDateTime), utc_offset[0], utc_offset[1], "end", fmt)
        
        timestamp_field = "listdate"
        projection_fields += f", {'listdate'}"
        cache_table = boto3.resource("dynamodb").Table(settings.table_metric_daily_cache)
    else:
        startDateTime = startDateTime + datetime.timedelta(minutes=0, seconds=0)
        projection_fields += f", {'listtime, listtimehr'}"
        cache_table = boto3.resource("dynamodb").Table(
            settings.table_metric_hourly_cache
        )

    response = cache_table.query(
        KeyConditionExpression=Key("userId").eq(userID)
        & Key("dateTimeUpdated").between(str(startDateTime), str(stopDateTime)),
        ProjectionExpression=projection_fields,
    )
    response_items = response.get("Items", [])
    filtered_items = [item for item in response_items if item]
    output = comm.convert_decimals_to_floats(filtered_items)
    output_data = pd.DataFrame(output)
    output_data = output_data.fillna(replace_empty_val)

    if (len(output_data) > 0) and (resolution == 'daily'):
        output_data["listdate"] = pd.to_datetime(output_data["listdate"], errors="coerce")
        date_range = pd.date_range(output_data["listdate"].min(), output_data["listdate"].max(), freq='D')
        output_data = output_data[output_data["listdate"].isin(date_range)]     
        offset = datetime.timedelta(hours=utc_offset[0], minutes=utc_offset[1])
        output_data[timestamp_field] = pd.to_datetime(output_data[timestamp_field])  + offset
        output_data[timestamp_field] = output_data[timestamp_field].dt.strftime("%Y-%m-%d")

    output_df = output_data.to_dict(orient="list")

    # Ensure all projection_fields are in output_df
    projection_fields_list = [field.strip() for field in projection_fields.split(",")]
    if len(output_df) > 0:
        if resolution == "daily":
            len_listtime = len(output_df["listdate"])
        else:
            len_listtime = len(output_df["listtime"])
        for field in projection_fields_list:
            if field not in output_df.keys():
                output_df[field] = [replace_empty_val] * len_listtime

    return output_df


def get_data_syncing_trends_list(
    startDateTime, stopDateTime, resolution, utc_offset, listOfIds, fmt="%Y-%m-%d %H:%M:%S"
):

    output_list_ids = []

    projection_fields = "recordDateHourServer, recordDateHourServerRR, recordDateHourServerHR, recordDateHourGateway, recordReceivedByGateway_to_duration_hrs, recordReceivedByGateway_to_duration_hrs_finger, recordReceivedByGateway_to_duration_hrs_chest"

    if resolution == "daily":

        startDateTime = comm.convert_datetime_to_start_or_end_of_the_day(str(startDateTime), utc_offset[0], utc_offset[1], "start", fmt)
        stopDateTime = comm.convert_datetime_to_start_or_end_of_the_day(str(stopDateTime), utc_offset[0], utc_offset[1], "end", fmt)
        
        timestamp_field = "listdate"
        projection_fields += f", {'listdate'}"
        cache_table = boto3.resource("dynamodb").Table(settings.table_metric_daily_cache)
    else:
        startDateTime = startDateTime + datetime.timedelta(minutes=0, seconds=0)
        projection_fields += f", {'listtime, listtimehr'}"
        cache_table = boto3.resource("dynamodb").Table(
            settings.table_metric_hourly_cache
        )
    projection_fields_list = [field.strip() for field in projection_fields.split(",")]

    for userID in listOfIds:

        response = cache_table.query(
            KeyConditionExpression=Key("userId").eq(userID)
            & Key("dateTimeUpdated").between(str(startDateTime), str(stopDateTime)),
            ProjectionExpression=projection_fields,
        )
        response_items = response.get("Items", [])
        filtered_items = [item for item in response_items if item]
        output = comm.convert_decimals_to_floats(filtered_items)
        output_data = pd.DataFrame(output)
        output_data = output_data.fillna(replace_empty_val)

        if (len(output_data) > 0) and (resolution == 'daily'):
            output_data["listdate"] = pd.to_datetime(output_data["listdate"], errors="coerce")
            date_range = pd.date_range(output_data["listdate"].min(), output_data["listdate"].max(), freq='D')
            output_data = output_data[output_data["listdate"].isin(date_range)]           
            offset = datetime.timedelta(hours=utc_offset[0], minutes=utc_offset[1])
            output_data[timestamp_field] = pd.to_datetime(output_data[timestamp_field])  + offset
            output_data[timestamp_field] = output_data[timestamp_field].dt.strftime("%Y-%m-%d")

        output_df = output_data.to_dict(orient="list")

        # Ensure all projection_fields are in output_df
        if len(output_df) > 0:
            if resolution == "daily":
                len_listtime = len(output_df["listdate"])
            else:
                len_listtime = len(output_df["listtime"])
            for field in projection_fields_list:
                if field not in output_df.keys():
                    output_df[field] = [replace_empty_val] * len_listtime
            output_df["id"] = userID
            output_list_ids.append(output_df)

    return output_list_ids
