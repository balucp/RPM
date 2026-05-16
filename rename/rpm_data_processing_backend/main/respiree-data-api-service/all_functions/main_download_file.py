import json
import boto3
import datetime
import pandas as pd
import os

from boto3.dynamodb.conditions import Key, Attr

import lib_settings as settings


def lambda_handler(event, context):
    
    s3_bucket = settings.bucket_name
    table = boto3.resource('dynamodb').Table(settings.table_data)

    dbPrimaryKey = 'userId'
    dbSortKey = 'dateTime'
    
    """
    ids = 
    data = 
    startTime = 
    endTime = 
    resolution = 
    
    export EXCEL sheet
    """


    queryParams = event['params']['querystring']
    
    userID = queryParams['ids'].split(',')[0]
    dataColumn = queryParams['data']
    startDateTime = queryParams['startTime']
    stopDateTime = queryParams['endTime']
    resolution = queryParams['resolution']




    # stopDateTime = stopDateTime.strftime('%Y-%m-%d %H:%M:%S') 
    # startDateTime = startDateTime.strftime('%Y-%m-%d %H:%M:%S') 

    


    queryResponse = table.query(
        KeyConditionExpression=Key(dbPrimaryKey).eq(userID)# & Key(dbSortKey) #.between(str(startDateTime), str(stopDateTime))
        )
    queryItems = queryResponse['Items']
    while queryResponse.get('LastEvaluatedKey'):
        queryResponse = table.query(
            ExclusiveStartKey=queryResponse['LastEvaluatedKey'], 
            KeyConditionExpression=Key(dbPrimaryKey).eq(userID)#  & Key(dbSortKey).between(str(startDateTime), str(stopDateTime))
            )
        queryItems.extend(queryResponse['Items'])




    s3_resource = boto3.resource('s3')
    s3_client = boto3.client('s3')


    fileName = 'table_'+userID+'.csv'
    lambdaPath = "/tmp/"+fileName

    filePath = "tmp_download/"+fileName


    item = queryItems # queryResponse['Items']
    df = pd.DataFrame(item)
    df.to_csv(lambdaPath)


    
    s3_resource.meta.client.upload_file(lambdaPath, s3_bucket, filePath)
    # print("Uploaded Data To >>> "+str(filePath))


    presigned_file_url = s3_client.generate_presigned_url('get_object',Params={ 'Bucket': s3_bucket,'Key': filePath}, ExpiresIn=60)

    return presigned_file_url
    
    
    