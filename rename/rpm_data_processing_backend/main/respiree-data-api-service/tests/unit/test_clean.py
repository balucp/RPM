import boto3
from boto3.dynamodb.conditions import Key, Attr


def batch_delete(table, records, pk_name, pk_records, sk_name=None, sk_records=None):

    if (sk_name is None) and (sk_records is None):
        with table.batch_writer() as batch:
            for item in records:
                batch.delete_item(
                    Key={pk_name: item[pk_records]}
                )
    else:
        with table.batch_writer() as batch:
            for item in records:
                batch.delete_item(
                    Key={pk_name: item[pk_records], sk_name: item[sk_records]}
                )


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

    return items


def clean_table_sensor_data(user_id, table):
    # clean master sensor data table
    query_response = query_data(table, "userId", user_id)

    if len(query_response) > 0:
        print(f"Table {table.name} has {len(query_response)} records available.")
        batch_delete(
            table,
            query_response,
            "userId",
            "userId",
            sk_name="dateTime",
            sk_records="dateTime",
        )
    # else:
    #     print(f"Table {table.name} has no record.")



def clean_table_health_input_data(user_id, table):
    # clean health input table
    query_response = query_data(table, "user_id", user_id)

    if len(query_response) > 0:
        print(f"Table {table.name} has {len(query_response)} records available.")
        batch_delete(
            table,
            query_response,
            "user_id",
            "user_id",
            sk_name="datetime",
            sk_records="datetime",
        )
    # else:
    #     print(f"Table {table.name} has no record.")


def clean_table_metric_daily_cache(user_id, table):
    # clean metric cache table
    query_response = query_data(table, "userId", user_id)

    if len(query_response) > 0:
        print(f"Table {table.name} has {len(query_response)} records available.")
        batch_delete(
            table,
            query_response,
            "userId",
            "userId",
            sk_name="dateTimeUpdated",
            sk_records="dateTimeUpdated",
        )
    # else:
    #     print(f"Table {table.name} has no record.")


def clean_table_metric_hourly_cache(user_id, table):
    # clean metric cache table
    query_response = query_data(table, "userId", user_id)

    if len(query_response) > 0:
        print(f"Table {table.name} has {len(query_response)} records available.")
        batch_delete(
            table,
            query_response,
            "userId",
            "userId",
            sk_name="dateTimeUpdated",
            sk_records="dateTimeUpdated",
        )


def clean_table_metric_minutes_cache(user_id, table):
    # clean metric minutes cache table
    query_response = query_data(table, "userId", user_id)

    if len(query_response) > 0:
        print(f"Table {table.name} has {len(query_response)} records available.")
        batch_delete(
            table,
            query_response,
            "userId",
            "userId",
        )
    # else:
    #     print(f"Table {table.name} has no record.")


def clean_table_spot_cache(user_id, table):
    # clean spot cache table
    query_response = query_data(table, "userId", user_id)

    if len(query_response) > 0:
        print(f"Table {table.name} has {len(query_response)} records available.")
        batch_delete(
            table,
            query_response,
            "userId",
            "userId",
            sk_name="dateTimeServerReceived",
            sk_records="dateTimeServerReceived",
        )
    # else:
    #     print(f"Table {table.name} has no record.")


if __name__ == "__main__":

    """ init aws resources """
    s3_resource = boto3.resource("s3")
    dynamodb = boto3.resource("dynamodb")

    app_id = "mj7rfl8r0p" # sg dev
    # app_id = "neo0mqh45q"
    # app_id = "7hqwxsnrkk" # sg prod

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

    user_id = ["0", "-1", "-2", "-3", "-4", "-5", "-21", "-111"]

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

    # user_id = ["1772"]

    for x in user_id:
        print("\n")
        print("#########################")
        print(f"clean up for user id {x}")
        print("#########################")
        clean_table_sensor_data(x, table_sensor_data)
        clean_table_health_input_data(x, table_health_input)
        clean_table_metric_daily_cache(x, table_metric_daily_cache)
        clean_table_metric_hourly_cache(x, table_metric_hourly_cache)
        clean_table_metric_minutes_cache(x, table_metric_minutes_cache)
        clean_table_spot_cache(x, table_spot_cache)

    print("COMPLETE")
 