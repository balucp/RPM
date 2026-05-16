import os
import sys
import pandas as pd
from pathlib import Path
sys.path.append(Path(__file__).resolve().parent.parent.as_posix())
import all_functions
sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())
from all_functions import main_upload
from all_functions import lib_settings as settings

import boto3
from moto import mock_s3
from moto import mock_dynamodb
from moto import mock_cognitoidp
from moto import mock_sns
import pytest

@pytest.fixture(scope='function')
def aws_credentials():
    """Mocked AWS Credentials for moto."""
    os.environ['AWS_ACCESS_KEY_ID'] = 'testing'
    os.environ['AWS_SECRET_ACCESS_KEY'] = 'testing'

@pytest.fixture(scope='function')
def s3(aws_credentials):
    with mock_s3():
        yield boto3.client('s3', region_name='ap-southeast-1')

@pytest.fixture(scope='function')
def s3_resource(aws_credentials):
    with mock_s3():
        yield boto3.resource('s3', region_name='ap-southeast-1')

@pytest.fixture(scope='function')
def dynamodb(aws_credentials):
    with mock_dynamodb():
        yield boto3.client('dynamodb', region_name='ap-southeast-1')

@pytest.fixture(scope='function')
def dynamodb_resource(aws_credentials):
    with mock_dynamodb():
        yield boto3.resource('dynamodb', region_name='ap-southeast-1')

@pytest.fixture(scope='function')
def cognito(aws_credentials):
    with mock_cognitoidp():
        yield boto3.client('cognito-idp', region_name='ap-southeast-1')

@pytest.fixture(scope='function')
def sns(aws_credentials):
    with mock_sns():
        yield boto3.client('sns', region_name='ap-southeast-1')

@pytest.fixture(autouse=True)
def boto3_mock(s3, s3_resource, dynamodb, dynamodb_resource, cognito, sns):

    s3_resource.create_bucket(
        Bucket=settings.bucket_name, 
        CreateBucketConfiguration={
            'LocationConstraint': 'ap-southeast-1'
        }
    )

    dynamodb_resource.create_table(
        TableName=settings.table_data,
        KeySchema=[
            {'AttributeName': 'userId', 'KeyType': 'HASH'},  # Partition key
            {'AttributeName': 'dateTime', 'KeyType': 'RANGE'}  # Sort key
        ],
        AttributeDefinitions=[
            {'AttributeName': 'userId', 'AttributeType': 'S'},
            {'AttributeName': 'dateTime', 'AttributeType': 'S'}
        ],
        ProvisionedThroughput={
            'ReadCapacityUnits': 10, 
            'WriteCapacityUnits': 10
        },
    )



def test_upload(s3, s3_resource):
    event = {
        'body-json': {
            'userID': '6969',
            'datetime': '2021-07-30 14:58:41',
            'battery': 20,
            'sensorID': '80e1261d4f7a',
            'mode': 'RESPIRATORY RATE',
            'sensorMode': 'GEN',
            'packetNumber': 1,
            'totalPacket': 6,
            'recordCollectedBySensor': 5376,
            'recordReceivedByGateway': 1034,
            'dataColName': '{DDDDDDDDRRRRSSSSXXXYYYZZZTTTM}',
            'data': [
                '6104137a004400007d47f1685142a',
                '6104137a004400007d37ef685142a',
                '6104137a004400007d27f1683142a',
            ],
        },
    }
    response = main_upload.lambda_handler(event, None)
    print(response)

    tmp_file = '/tmp/oB4ZXtlRKS.txt'

    res = s3.list_objects(Bucket=settings.bucket_name)
    s3_resource.meta.client.download_file(settings.bucket_name, res['Contents'][0]['Key'], tmp_file)
    
    df = pd.read_csv(tmp_file, sep=',', header=None)
    assert df[0][0] == 1627657082
    assert (df[2] == [3307, 3305, 3305]).all() == True
    assert (df[3] == [2004, 2003, 2002]).all() == True
    
    os.remove(tmp_file)

    
    



if __name__ == '__main__':    
    pytest.main([r"main/respiree-data-api-service/tests/run_aws_test.py", "-vv", "-s", "-k", "test_upload"])