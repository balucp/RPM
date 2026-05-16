import boto3
from pathlib import Path
import sys
import os
import pandas as pd
from decimal import Decimal
import numpy as np
import re
from boto3.dynamodb.conditions import Key, Attr

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions

sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())
from all_functions.lib_settings import db_primary_key, db_sort_key


def read_csv_data(filename):
    """read csv file from the test dataset path

    Args:
        filename (str): filename (.csv)

    Returns:
        DataFrame: dataframe of the csv data
    """
    try:
        return pd.read_csv(os.path.join(".", "tests", "unit", "test_data", filename))
    except:
        return pd.read_csv(os.path.join(".", "test_data", filename))


def format_datetime(datetime_str):
    pattern = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$"
    if re.match(pattern, datetime_str):
        return datetime_str.replace("T", " ")
    return datetime_str


def delete_record_from_table(table, user_id, date_time=None, primary_key=None, sort_key=None) -> None:
    """delete record in DynamoDB

    Args:
        table (boto3 instance): DynamoDb table instance
        user_id (str): user ID
        date_time (str, optional): date and time. Defaults to None.
        primary_key (str, optional): primary key. Defaults to db_primary_key.
        sort_key (str, optional): sort key. Defaults to db_sort_key.
    """
    if primary_key is None:
        primary_key = db_primary_key

    if sort_key is None:
        sort_key = db_sort_key

    if date_time == None:
        table.delete_item(
            Key={
                primary_key: user_id,
            }
        )
    else:
        table.delete_item(
            Key={
                primary_key: user_id,
                sort_key: format_datetime(date_time),
            }
        )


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


def convert_nan(obj, convert_to):
    """assume nan is in Demical type"""
    for key in list(obj.keys()):
        if isinstance(obj[key], Decimal):
            if np.isnan(float(obj[key])):
                if convert_to == "remove":
                    del obj[key]
                elif convert_to == "nan":
                    obj[key] = np.nan
                else:
                    obj[key] = convert_to
    return obj


def upload_record_to_dynamodb(df, sample_number, table) -> None:
    """upload data to DynamoDB

    Args:
        df (DataFrame): data frame
        sample_number (int): sample number
        table (_type_): DynamoDB table instance
    """
    # extract sample data
    data = df.loc[df["sample_number"] == sample_number]

    # drop NaN
    data = data.dropna(axis=1, how="all")

    # convert df to dict
    dict_data = data.to_dict("records")[0]
    dict_data = convert_floats_to_decimals(dict_data)

    # put or update item in the DB
    table.put_item(Item=dict_data)


class InitContext:
    """initialize dummy context for testing lambda function"""

    def __init__(self):
        self.aws_request_id = "random_aws_lambda_id_em31j312jk3b2i1"


def delete_s3object(bucket, key):
    s3 = boto3.resource("s3")
    s3.Object(bucket, key).delete()
    return


def query_dynamodb_with_filter(
    table,
    user_id,
    key_name=None,
    key_value=None,
    dbPrimaryKey=db_primary_key,
):

    queryResponse = table.query(
        KeyConditionExpression=Key(dbPrimaryKey).eq(str(user_id)),
        ScanIndexForward=True,
        FilterExpression=Attr(key_name).eq(key_value),
    )
    item = queryResponse["Items"][0]
    return item


def write_data_to_s3(data, bucket_name, file_path, file_name):
    lambda_path = "/tmp/" + file_name
    np.savetxt(lambda_path, data, delimiter=",", fmt="%.0f")
    boto3.resource("s3").meta.client.upload_file(lambda_path, bucket_name, file_path)
    os.remove(lambda_path)
    return


def batch_write_items(table, items):
    """write multiple items to DynamoDB

    Args:
        table (DynamoDB): DynamoDB table
        items (list): list of dict items
    """
    with table.batch_writer() as batch:
        for item in items:
            batch.put_item(Item=item)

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