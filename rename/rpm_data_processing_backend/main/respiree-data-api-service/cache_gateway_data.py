import boto3
import os
import sys
import pandas as pd
from boto3.dynamodb.conditions import Key, Attr
from pathlib import Path

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))

import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions.lib_update_compliance import cache_table_update


if __name__ == "__main__":

    print("Execution started...!!!")

    user_id = '2155'  # user_id
    start_datetime = '2025-09-01T00:02:15.626Z' # start  datetime of ping_timestamp
    stop_datetime = '2025-09-30T23:07:59.063Z' # end datetime of ping_timestamp
    app_id = "mj7rfl8r0p" # dev -> "mj7rfl8r0p"  staging -> "vvy8n94bto" us-prod -> "rj20wlhfmf"

    """ init aws resources """
    s3_resource = boto3.resource("s3")
    dynamodb = boto3.resource("dynamodb")

    table_gatyway_ping_name = f"respiree-gateway-pings-{app_id}"

    table_gateway_ping = dynamodb.Table(table_gatyway_ping_name)


    queryResponseGateway = table_gateway_ping.query(
            IndexName='userId-ping_timestamp-index',
            KeyConditionExpression=Key('userId').eq(int(user_id)) & Key('ping_timestamp').between(start_datetime, stop_datetime),
    )
    
    queryItemsGateway = queryResponseGateway['Items']
    while queryResponseGateway.get('LastEvaluatedKey'):
        queryResponseGateway = table_gateway_ping.query(
            IndexName='userId-ping_timestamp-index',
            ExclusiveStartKey=queryResponseGateway['LastEvaluatedKey'], 
            KeyConditionExpression=Key('userId').eq(int(user_id)) & Key('ping_timestamp').between(start_datetime, stop_datetime),
        )
        queryItemsGateway.extend(queryResponseGateway['Items'])



    # Create DataFrame
    df = pd.DataFrame(queryItemsGateway)

    if not df.empty:

        # Convert ping_timestamp to datetime
        df['ping_timestamp'] = pd.to_datetime(df['ping_timestamp'])

        # Extract the hour part from the timestamp and create a new column for it
        df['hour'] = df['ping_timestamp'].dt.floor('H')

        # Group by the hour and get the last record in each hour
        result_df = df.groupby('hour').last().reset_index()

        result_df['ping_timestamp'] = result_df['ping_timestamp'].dt.strftime('%Y-%m-%d %H:%M:%S')

        result_dict = result_df.to_dict(orient='records')

        for data in result_dict:

            print(f'processing the gateway record {data}')

            key_data_sync = "dateTimeGatewaySent"
            update_datetime = data['ping_timestamp']

            cache_table_update(str(user_id), update_datetime, key_data_sync)
    else:
        print("DataFrame is empty. No records to process.")


    print("Execution completed...!!!")
 