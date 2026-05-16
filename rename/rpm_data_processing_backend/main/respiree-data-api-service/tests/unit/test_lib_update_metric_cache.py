
import boto3
from boto3.dynamodb.conditions import Key, Attr

import pytest
import os
import pandas as pd
import sys
from pathlib import Path
from decimal import Decimal
import numpy as np

get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions
sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())

from all_functions import lib_settings as settings
from all_functions import lib_update_metric_cache


#%% functions

def read_csv_data(filename):
	path_to_file = os.path.join(r'C:\Users\PearlSoft LT-124\Desktop\rename\rpm_data_processing_backend\main\respiree-data-api-service', 'tests', 'unit', 'test_data', filename)
	return pd.read_csv(path_to_file)

def query_dynamodb(table_name, user_id, date_time=None, dbPrimaryKey=settings.db_primary_key, dbSortKey=settings.db_sort_key):
	dynamodb = boto3.resource('dynamodb')
	table = dynamodb.Table(table_name)

	if date_time==None:
		queryResponse = table.query(
						KeyConditionExpression=Key(dbPrimaryKey).eq(str(user_id)),
						ScanIndexForward=True
						)
	else:
		queryResponse = table.query(
        				KeyConditionExpression=Key(dbPrimaryKey).eq(user_id) & Key(dbSortKey).eq(date_time)
    					)
		
	item = queryResponse['Items'][0]
	return item

def convert_data_format(dict_data, decimal_place=2):
	new_dict = dict_data.copy()

	new_dict['userId'] = str(dict_data['userId'])
	new_dict['packetNumber'] = str(dict_data['packetNumber'])
	new_dict['totalPacket'] = int(dict_data['totalPacket'])

	if new_dict['dashboardMode']=='RR':
		new_dict["skin_temperature"] = Decimal("{:.{}f}".format(dict_data["skin_temperature"], decimal_place))
		new_dict["body_temperature"] = Decimal("{:.{}f}".format(dict_data["body_temperature"], decimal_place))
	return new_dict


def function_read_and_upload_data_metric_minutes_cache(sample_number, filename):
	# extract sample data
	test_data = read_csv_data(filename)
	decimal_cols = ['sensor_onskin_status', 'activity', 'SQA', 'display_label']
	for col in decimal_cols:
		if col in test_data.columns:
			test_data[col] = test_data[col].apply(lambda x: Decimal(int(x)) if pd.notnull(x) else None)
	data = test_data.loc[test_data['sample_number']==sample_number]

	# convert df to dict
	dict_data = data.to_dict('records')[0]

    # add record to cache table
	res = 'minutes'
	is_trigger_cache = lib_update_metric_cache.update(dict_data, res)

	# read record from table
	if is_trigger_cache:
		item = query_dynamodb(settings.table_metric_minutes_cache, dict_data['userId'])
	else:
		item = []
	return item


def delete_record_from_table(table_name, userID, dateTime=None, sort_key=settings.db_sort_key):
	table = boto3.resource('dynamodb').Table(table_name)
	if table_name == settings.table_metric_minutes_cache:

		if dateTime==None:
			table.delete_item(
					Key={
						settings.db_primary_key: userID, 
					}
				)
		else:
			table.delete_item(
					Key={
						settings.db_primary_key: userID, 
						sort_key: dateTime,
					}
				)

	if table_name == settings.table_metric_hourly_cache:

		hourly_cache_queryset = table.query(
		    KeyConditionExpression=Key('userId').eq(userID)
		)
		for data in hourly_cache_queryset['Items']:
		    key = {
		        "userId": data['userId'],
		        "dateTimeUpdated": data['dateTimeUpdated']
		    }
		    table.delete_item(Key=key)

	if table_name == settings.table_metric_daily_cache:

		daily_cache_queryset = table.query(
		    KeyConditionExpression=Key('userId').eq(userID)
		)
		for data in daily_cache_queryset['Items']:
		    key = {
		        "userId": data['userId'],
		        "dateTimeUpdated": data['dateTimeUpdated']
		    }
		    table.delete_item(Key=key)


	return

#%% Test function libUpdateMetricCache


def test_libUpdateMetricCache_case1():
	# good chest data
	item = function_read_and_upload_data_metric_minutes_cache(1, 'test_data_001.csv')
	assert item["dateTime"] == "2023-01-11 07:45:02", "incorrect dateTime"
	assert item["RR"] == 18, "incorrect RR"
	delete_record_from_table(settings.table_metric_minutes_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_daily_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_hourly_cache, item['userId']) # delete test record 
	assert1==2
	
def test_libUpdateMetricCache_case2():
	# bad chest data
	item = function_read_and_upload_data_metric_minutes_cache(2, 'test_data_001.csv')
	assert item["dateTime"] == "2023-01-11 08:23:48", "incorrect dateTime"
	assert "skin_contact_chest" not in item, "Skin_contact_chest should not be present in bad data"
	delete_record_from_table(settings.table_metric_minutes_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_daily_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_hourly_cache, item['userId']) # delete test record 

def test_libUpdateMetricCache_case3():
	# good finger data
	item = function_read_and_upload_data_metric_minutes_cache(1, 'test_data_002.csv')
	assert item["dateTime"] == "2023-02-25 06:30:15", "incorrect dateTime"
	delete_record_from_table(settings.table_metric_minutes_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_daily_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_hourly_cache, item['userId']) # delete test record 

def test_libUpdateMetricCache_case4():
	# good finger data
	item = function_read_and_upload_data_metric_minutes_cache(2, 'test_data_002.csv')
	assert item["dateTime"] == "2023-02-25 06:31:40", "incorrect dateTime"
	delete_record_from_table(settings.table_metric_minutes_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_daily_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_hourly_cache, item['userId']) # delete test record 

def test_libUpdateMetricCache_case5(): # bad finger data
	item = function_read_and_upload_data_metric_minutes_cache(3, 'test_data_002.csv')
	assert item["dateTime"] == "2023-02-25 06:33:02", "incorrect dateTime"
	delete_record_from_table(settings.table_metric_minutes_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_daily_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_hourly_cache, item['userId']) # delete test record 

def test_libUpdateMetricCache_case6():
	# bad finger data
	item = function_read_and_upload_data_metric_minutes_cache(4, 'test_data_002.csv')
	assert item["dateTime"] == "2023-02-25 06:34:26", "incorrect dateTime"
	delete_record_from_table(settings.table_metric_minutes_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_daily_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_hourly_cache, item['userId']) # delete test record 

def test_libUpdateMetricCache_case7():
	"""
	https://github.com/Respiree/Respiree_data-processing-AWS-backend/issues/94

	1. upload good chest data
	2. upload bad chest data
	"""
	# good chest data
	item_1 = function_read_and_upload_data_metric_minutes_cache(3, 'test_data_003.csv')
	assert item_1["dateTime"] == "2023-02-22 15:44:00", "incorrect dateTime"
	assert item_1["RR"] == 13, "incorrect RR"

	# bad chest data
	item_2 = function_read_and_upload_data_metric_minutes_cache(2, 'test_data_003.csv')
	assert item_2["dateTime"] == "2023-02-22 15:45:00", "incorrect dateTime"
	assert item_2["RR"] == 31, "incorrect RR"

	# bad chest data
	item_3 = function_read_and_upload_data_metric_minutes_cache(1, 'test_data_003.csv')
	assert item_3["dateTime"] == "2023-02-22 15:47:00", "incorrect dateTime"
	assert item_3["RR"] == 3, "incorrect RR"

	delete_record_from_table(settings.table_metric_minutes_cache, item_2['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_daily_cache, item_2['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_hourly_cache, item_2['userId']) # delete test record 

def test_libUpdateMetricCache_case8():
	"""
	https://github.com/Respiree/Respiree_data-processing-AWS-backend/issues/97

	1. upload good finger data
	2. upload good finger data
	3. upload bad finger data
	4. upload bad finger data
	"""
	# good finger data
	item_1 = function_read_and_upload_data_metric_minutes_cache(1, 'test_data_002.csv')
	assert item_1["dateTime"] == "2023-02-25 06:30:15", "incorrect dateTime"
	assert item_1["HR"] == 85, "incorrect HR"
	assert item_1["SpO2"] == 94, "incorrect SpO2"

	# good finger data
	item_2 = function_read_and_upload_data_metric_minutes_cache(2, 'test_data_002.csv')
	assert item_2["dateTime"] == "2023-02-25 06:31:40", "incorrect dateTime"
	assert item_2["HR"] == 82, "incorrect HR"
	assert item_2["SpO2"] == 95, "incorrect SpO2"

	# bad finger data
	item_3 = function_read_and_upload_data_metric_minutes_cache(3, 'test_data_002.csv')
	assert item_3["dateTime"] == "2023-02-25 06:33:02", "incorrect dateTime"
	assert item_3["HR"] == 82, "incorrect HR"
	assert item_3["SpO2"] == 90, "incorrect SpO2"

	# bad finger data
	item_4 = function_read_and_upload_data_metric_minutes_cache(4, 'test_data_002.csv')
	assert item_4["dateTime"] == "2023-02-25 06:34:26", "incorrect dateTime"
	assert item_4["HR"] == 82, "incorrect HR"
	assert item_4["SpO2"] == 92, "incorrect SpO2"

	delete_record_from_table(settings.table_metric_minutes_cache, item_2['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_daily_cache, item_2['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_hourly_cache, item_2['userId']) # delete test record 

def test_libUpdateMetricCache_case9():
	"""
	https://github.com/Respiree/Respiree_data-processing-AWS-backend/issues/100
	"""
	fname = 'test_data_004.csv'

	# good chest data
	item = function_read_and_upload_data_metric_minutes_cache(1, fname)
	assert item["dateTime"] == "2023-02-24 11:18:37", "incorrect dateTime"
	assert item["RR"] == 22, "incorrect RR"

	# good chest data
	item = function_read_and_upload_data_metric_minutes_cache(2, fname)
	assert item["dateTime"] == "2023-02-24 11:26:21", "incorrect dateTime"
	assert item["RR"] == 18, "incorrect RR"

	# good chest data
	item = function_read_and_upload_data_metric_minutes_cache(3, fname)
	assert item["dateTime"] == "2023-02-24 11:27:35", "incorrect dateTime"
	assert item["RR"] == 22, "incorrect RR"

	# good chest data
	item = function_read_and_upload_data_metric_minutes_cache(4, fname)
	assert item["dateTime"] == "2023-02-24 11:28:48", "incorrect dateTime"
	assert item["RR"] == 21, "incorrect RR"

	delete_record_from_table(settings.table_metric_minutes_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_daily_cache, item['userId']) # delete test record 
	delete_record_from_table(settings.table_metric_hourly_cache, item['userId']) # delete test record 

if __name__=='__main__':
	test_libUpdateMetricCache_case1()
	test_libUpdateMetricCache_case2()
	test_libUpdateMetricCache_case3()
	test_libUpdateMetricCache_case4()
	test_libUpdateMetricCache_case5()
	test_libUpdateMetricCache_case6()
	test_libUpdateMetricCache_case7()
	test_libUpdateMetricCache_case8()
	test_libUpdateMetricCache_case9()