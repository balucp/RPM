import boto3
from boto3.dynamodb.conditions import Key, Attr


def query_data(table, pk_name, pk_val, sk_name=None, sk_val=None):
    """query dynamoDB data"""

    if sk_name is None:
        query_response = table.query(
            KeyConditionExpression=Key(pk_name).eq(pk_val),
            ScanIndexForward=True,
        )
    else:
        query_response = table.query(
            KeyConditionExpression=Key(pk_name).eq(pk_val)
            & Key(sk_name).between(sk_val[0], sk_val[1]),
            ScanIndexForward=True,
        )
    items = query_response["Items"]

    if len(items) > 0:
        print(
            f"Found user id {pk_val} in Table {table.name}, {len(items)} records available."
        )

    return


if __name__ == "__main__":

    """init aws resources"""
    s3_resource = boto3.resource("s3")
    dynamodb = boto3.resource("dynamodb")

    app_id = "mj7rfl8r0p"  # sg dev

    table_sensor_data_name = f"respiree-data-processing-{app_id}"
    table_health_input_name = f"respiree-health-input-{app_id}"
    table_metric_daily_cache_name = f"respiree-metric-daily-cache-{app_id}"
    table_metric_hourly_cache_name = f"respiree-metric-hourly-cache-{app_id}"
    table_metric_minutes_cache_name = f"respiree-metric-minutes-cache-{app_id}"
    table_spot_cache_name = f"respiree-spot-cache-{app_id}"

    table_sensor_data = dynamodb.Table(table_sensor_data_name)
    table_health_input = dynamodb.Table(table_health_input_name)
    table_metric_daily_cache = dynamodb.Table(table_metric_daily_cache_name)
    table_metric_hourly_cache = dynamodb.Table(table_metric_hourly_cache_name)
    table_metric_minutes_cache = dynamodb.Table(table_metric_minutes_cache_name)
    table_spot_cache = dynamodb.Table(table_spot_cache_name)

    user_id = [
        "0",
        "-1",
        "-2",
        "-3",
        "-4",
        "-5",
        "-21",
        "-111",
        "-101",
        "-102",
        "-103",
        "-104",
        "-105",
        "-106",
        "-201",
        "-202",
        "-203",
        "-204",
        "-205",
        "-206",
        "-301",
    ]

    generated_list = []

    n_iters = 9

    start_index = 0
    end_index = -21

    for i in range(n_iters):
        start_index = start_index - 100
        end_index = end_index - 100
        for j in range(start_index, end_index, -1):
            generated_list.append(str(j))

    user_id = user_id + generated_list

    for x in user_id:
        query_data(table_sensor_data, "userId", x)
        query_data(table_health_input, "user_id", x)
        query_data(table_metric_daily_cache, "userId", x)
        query_data(table_metric_hourly_cache, "userId", x)
        query_data(table_metric_minutes_cache, "userId", x)
        query_data(table_spot_cache, "userId", x)

    print("COMPLETE")
 