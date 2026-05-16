
import pytest
import botocore.exceptions
import json
import os
import sys
import logging
import boto3
from boto3.dynamodb.conditions import Key, Attr
from pathlib import Path
get_path = (Path(__file__).resolve()).parents[2]
sys.path.append(str(get_path))
import all_functions
sys.path.append(Path(os.path.dirname(all_functions.__file__)).resolve().as_posix())
import datetime
from all_functions import main_update_cache
from all_functions import lib_settings as settings
from all_functions import lib_common as common
from configs import secrets

payload = json.dumps(secrets.auth_login)

def calculate_start_date(stop_date, utc_offset):
		utc_offset = common.get_utc_offset(utc_offset)
		offset = datetime.timedelta(hours=utc_offset['hours'], minutes=utc_offset['minutes'])
		if (stop_date + offset).hour == 0 and (stop_date + offset).minute == 0:
				start_date = (stop_date + offset) - datetime.timedelta(days=1)
		else:
				start_date = (stop_date + offset).replace(hour=0, minute=0, second=0)
		start_date = start_date - offset		
		return start_date	


def read_json(json_fname):
	filepath_input = os.path.join('.', 'tests', 'unit', 'test_data', 'test_main_update_cache', json_fname)
	with open(filepath_input, 'r') as f1:
		input_data = json.load(f1)
	return input_data

def put_dummy_data_to_db(json_fname, table_data, utc_offset):
	input_data = read_json(json_fname)

	stop_date = datetime.datetime.strptime(input_data["dateTime"], "%Y-%m-%d %H:%M:%S")	
	start_date = calculate_start_date(stop_date, utc_offset)

	converted_input_data = common.convert_floats_to_decimals(input_data)
	table_data.put_item(Item=converted_input_data)
	return converted_input_data, start_date, stop_date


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

'''this test ensures that the event structure results in no error. Expected result is statusCode of 200'''

def test_case_1():
	"""
	github issue: https://github.com/Respiree/rpm_data_processing_backend/issues/240
	this test case expects statusCode 200
	"""

	filepath_input = os.path.join('.', 'tests', 'unit', 'test_data', 'test_main_update_cache', 'input_data_1.json')
	with open(filepath_input, 'r') as f1:
		event = json.load(f1)

		if isinstance(event, dict):
			try:
				response = main_update_cache.lambda_handler(event, None)
				assert response["statusCode"] == 200
			except botocore.exceptions.ClientError as e:
					# If the put_item operation failed, print the error code and message
					error_code = e.response['Error']['Code']
					error_message = e.response['Error']['Message']
					logging.error(f"Put item failed with error code {error_code}: {error_message}")
		else:
				raise ValueError("Invalid data format. Expected a dictionary.")

def test_case_2():
	"""
	github issue: https://github.com/Respiree/rpm_data_processing_backend/issues/240
	this test case expects statusCode 400 (wrong datetime format)
	"""

	filepath_input = os.path.join('.', 'tests', 'unit', 'test_data', 'test_main_update_cache', 'input_data_2.json')
	with open(filepath_input, 'r') as f1:
		event = json.load(f1)

		if isinstance(event, dict):
			try:
				response = main_update_cache.lambda_handler(event, None)
				assert response["statusCode"] == 400
			except botocore.exceptions.ClientError as e:
					# If the put_item operation failed, print the error code and message
					error_code = e.response['Error']['Code']
					error_message = e.response['Error']['Message']
					logging.error(f"Put item failed with error code {error_code}: {error_message}")
		else:
				raise ValueError("Invalid data format. Expected a dictionary.")

'''this test case checks the output of the get_daily_medians function is valid (not -1) if input SQA is => moderate'''

def test_case_3():
	filepath_input = os.path.join('.', 'tests', 'unit', 'test_data', 'test_main_update_cache', 'input_data_3.json')
	with open(filepath_input, 'r') as f1:
		input_data = json.load(f1)
		user_id = input_data["userId"]
		utc_offset = {'hours': 8, 'minutes': 0} 
		stop_date = datetime.datetime.strptime(input_data["dateTime"], "%Y-%m-%d %H:%M:%S")	
		start_date = calculate_start_date(stop_date, utc_offset)	
		vital_signs_table = boto3.resource('dynamodb').Table(settings.table_data)  
		if isinstance(input_data, dict):

			try:
				converted_input_data = common.convert_floats_to_decimals(input_data)
				vital_signs_table.put_item(Item=converted_input_data)
				response = main_update_cache.get_daily_medians(user_id, start_date, stop_date, utc_offset, vital_signs_table)
				assert all(response[key] != -1 for key in ['RR', 'HR', 'RR_TD', 'RR_DC', 'body_temperature', 'skin_temperature'])
				vital_signs_table.delete_item(Key={'userId':str(user_id), 'dateTime': input_data["dateTime"]})	

			except botocore.exceptions.ClientError as e:
					# If the put_item operation failed, print the error code and message
					error_code = e.response['Error']['Code']
					error_message = e.response['Error']['Message']
					logging.error(f"Put item failed with error code {error_code}: {error_message}")
		else:
				raise ValueError("Invalid data format. Expected a dictionary.")
		
'''this test case checks the output of the get_daily_medians function is invalid (-1) if input SQA is < moderate'''

def test_case_4():
	filepath_input = os.path.join('.', 'tests', 'unit', 'test_data', 'test_main_update_cache', 'input_data_4.json')
	with open(filepath_input, 'r') as f1:
		input_data = json.load(f1)
		user_id = input_data["userId"]
		utc_offset = {'hours': 8, 'minutes': 0} 
		stop_date = datetime.datetime.strptime(input_data["dateTime"], "%Y-%m-%d %H:%M:%S")	
		start_date = calculate_start_date(stop_date, utc_offset)
		vital_signs_table = boto3.resource('dynamodb').Table(settings.table_data)  

		if isinstance(input_data, dict):
			try:
				converted_input_data = common.convert_floats_to_decimals(input_data)
				vital_signs_table.put_item(Item=converted_input_data)
				response = main_update_cache.get_daily_medians(user_id, start_date, stop_date, utc_offset, vital_signs_table)
				'''if input SQA is < moderate, expect that all the output is -1'''
				assert all(response[key] == -1 for key in ['RR', 'HR', 'RR_TD', 'RR_DC', 'body_temperature', 'skin_temperature'])
				vital_signs_table.delete_item(Key={'userId':str(user_id), 'dateTime': input_data["dateTime"]})	
			except botocore.exceptions.ClientError as e:
					# If the put_item operation failed, print the error code and message
					error_code = e.response['Error']['Code']
					error_message = e.response['Error']['Message']
					logging.error(f"Put item failed with error code {error_code}: {error_message}")
		else:
				raise ValueError("Invalid data format. Expected a dictionary.")			


# chest data on skin without sqa. expect to return reading
def test_case_5():
	filepath_input = os.path.join('.', 'tests', 'unit', 'test_data', 'test_main_update_cache', 'input_data_5.json')
	with open(filepath_input, 'r') as f1:
		input_data = json.load(f1)
		user_id = input_data["userId"]
		utc_offset = {'hours': 8, 'minutes': 0} 
		stop_date = datetime.datetime.strptime(input_data["dateTime"], "%Y-%m-%d %H:%M:%S")	
		start_date = calculate_start_date(stop_date, utc_offset)
		vital_signs_table = boto3.resource('dynamodb').Table(settings.table_data)  

		if isinstance(input_data, dict):
			try:
				converted_input_data = common.convert_floats_to_decimals(input_data)
				vital_signs_table.put_item(Item=converted_input_data)
				response = main_update_cache.get_daily_medians(user_id, start_date, stop_date, utc_offset, vital_signs_table)
				
				assert all(response[key] != -1 for key in ['RR', 'HR', 'RR_TD', 'RR_DC', 'body_temperature', 'skin_temperature'])
				vital_signs_table.delete_item(Key={'userId':str(user_id), 'dateTime': input_data["dateTime"]})	
			except botocore.exceptions.ClientError as e:
					# If the put_item operation failed, print the error code and message
					error_code = e.response['Error']['Code']
					error_message = e.response['Error']['Message']
					logging.error(f"Put item failed with error code {error_code}: {error_message}")
		else:
				raise ValueError("Invalid data format. Expected a dictionary.")

# chest data off skin with sqa moderate. expect to return NO reading
def test_case_6():
	filepath_input = os.path.join('.', 'tests', 'unit', 'test_data', 'test_main_update_cache', 'input_data_6.json')
	with open(filepath_input, 'r') as f1:
		input_data = json.load(f1)
		user_id = input_data["userId"]
		utc_offset = {'hours': 8, 'minutes': 0} 
		stop_date = datetime.datetime.strptime(input_data["dateTime"], "%Y-%m-%d %H:%M:%S")	
		start_date = calculate_start_date(stop_date, utc_offset)
		vital_signs_table = boto3.resource('dynamodb').Table(settings.table_data)  

		if isinstance(input_data, dict):
			try:
				converted_input_data = common.convert_floats_to_decimals(input_data)
				vital_signs_table.put_item(Item=converted_input_data)
				response = main_update_cache.get_daily_medians(user_id, start_date, stop_date, utc_offset, vital_signs_table)
				
				assert all(response[key] == -1 for key in ['RR', 'HR', 'RR_TD', 'RR_DC', 'body_temperature', 'skin_temperature'])
				vital_signs_table.delete_item(Key={'userId':str(user_id), 'dateTime': input_data["dateTime"]})	
			except botocore.exceptions.ClientError as e:
					# If the put_item operation failed, print the error code and message
					error_code = e.response['Error']['Code']
					error_message = e.response['Error']['Message']
					logging.error(f"Put item failed with error code {error_code}: {error_message}")
		else:
				raise ValueError("Invalid data format. Expected a dictionary.")

# chest data off skin with sqa poor. expect NO reading
def test_case_7():
	filepath_input = os.path.join('.', 'tests', 'unit', 'test_data', 'test_main_update_cache', 'input_data_7.json')
	with open(filepath_input, 'r') as f1:
		input_data = json.load(f1)
		user_id = input_data["userId"]
		utc_offset = {'hours': 8, 'minutes': 0} 
		stop_date = datetime.datetime.strptime(input_data["dateTime"], "%Y-%m-%d %H:%M:%S")	
		start_date = calculate_start_date(stop_date, utc_offset)
		vital_signs_table = boto3.resource('dynamodb').Table(settings.table_data)  

		if isinstance(input_data, dict):
			try:
				converted_input_data = common.convert_floats_to_decimals(input_data)
				vital_signs_table.put_item(Item=converted_input_data)
				response = main_update_cache.get_daily_medians(user_id, start_date, stop_date, utc_offset, vital_signs_table)
				
				assert all(response[key] == -1 for key in ['RR', 'HR', 'RR_TD', 'RR_DC', 'body_temperature', 'skin_temperature'])
				vital_signs_table.delete_item(Key={'userId':str(user_id), 'dateTime': input_data["dateTime"]})	
			except botocore.exceptions.ClientError as e:
					# If the put_item operation failed, print the error code and message
					error_code = e.response['Error']['Code']
					error_message = e.response['Error']['Message']
					logging.error(f"Put item failed with error code {error_code}: {error_message}")
		else:
				raise ValueError("Invalid data format. Expected a dictionary.")

# chest data off skin without sqa. expect NO reading
def test_case_8():
	filepath_input = os.path.join('.', 'tests', 'unit', 'test_data', 'test_main_update_cache', 'input_data_8.json')
	with open(filepath_input, 'r') as f1:
		input_data = json.load(f1)
		user_id = input_data["userId"]
		utc_offset = {'hours': 8, 'minutes': 0} 
		stop_date = datetime.datetime.strptime(input_data["dateTime"], "%Y-%m-%d %H:%M:%S")	
		start_date = calculate_start_date(stop_date, utc_offset)
		vital_signs_table = boto3.resource('dynamodb').Table(settings.table_data)  

		if isinstance(input_data, dict):
			try:
				converted_input_data = common.convert_floats_to_decimals(input_data)
				vital_signs_table.put_item(Item=converted_input_data)
				response = main_update_cache.get_daily_medians(user_id, start_date, stop_date, utc_offset, vital_signs_table)
				
				assert all(response[key] == -1 for key in ['RR', 'HR', 'RR_TD', 'RR_DC', 'body_temperature', 'skin_temperature'])
				vital_signs_table.delete_item(Key={'userId':str(user_id), 'dateTime': input_data["dateTime"]})	
			except botocore.exceptions.ClientError as e:
					# If the put_item operation failed, print the error code and message
					error_code = e.response['Error']['Code']
					error_message = e.response['Error']['Message']
					logging.error(f"Put item failed with error code {error_code}: {error_message}")
		else:
				raise ValueError("Invalid data format. Expected a dictionary.")


# finger data on skin without sqa. expect readings
def test_case_9():
	filepath_input = os.path.join('.', 'tests', 'unit', 'test_data', 'test_main_update_cache', 'input_data_9.json')
	with open(filepath_input, 'r') as f1:
		input_data = json.load(f1)
		user_id = input_data["userId"]
		utc_offset = {'hours': 8, 'minutes': 0} 
		stop_date = datetime.datetime.strptime(input_data["dateTime"], "%Y-%m-%d %H:%M:%S")	
		start_date = calculate_start_date(stop_date, utc_offset)
		vital_signs_table = boto3.resource('dynamodb').Table(settings.table_data)  

		if isinstance(input_data, dict):
			try:
				converted_input_data = common.convert_floats_to_decimals(input_data)
				vital_signs_table.put_item(Item=converted_input_data)
				response = main_update_cache.get_daily_medians(user_id, start_date, stop_date, utc_offset, vital_signs_table)
				
				assert all(response[key] != -1 for key in ['HR', 'SpO2'])
				vital_signs_table.delete_item(Key={'userId':str(user_id), 'dateTime': input_data["dateTime"]})	
			except botocore.exceptions.ClientError as e:
					# If the put_item operation failed, print the error code and message
					error_code = e.response['Error']['Code']
					error_message = e.response['Error']['Message']
					logging.error(f"Put item failed with error code {error_code}: {error_message}")
		else:
				raise ValueError("Invalid data format. Expected a dictionary.")		

# finger data off skin without sqa. expect NO reading
def test_case_10():
	filepath_input = os.path.join('.', 'tests', 'unit', 'test_data', 'test_main_update_cache', 'input_data_10.json')
	with open(filepath_input, 'r') as f1:
		input_data = json.load(f1)
		user_id = input_data["userId"]
		utc_offset = {'hours': 8, 'minutes': 0} 
		stop_date = datetime.datetime.strptime(input_data["dateTime"], "%Y-%m-%d %H:%M:%S")	
		start_date = calculate_start_date(stop_date, utc_offset)
		vital_signs_table = boto3.resource('dynamodb').Table(settings.table_data)  

		if isinstance(input_data, dict):
			try:
				converted_input_data = common.convert_floats_to_decimals(input_data)
				vital_signs_table.put_item(Item=converted_input_data)
				response = main_update_cache.get_daily_medians(user_id, start_date, stop_date, utc_offset, vital_signs_table)
				
				assert all(response[key] == -1 for key in ['HR', 'SpO2'])
				vital_signs_table.delete_item(Key={'userId':str(user_id), 'dateTime': input_data["dateTime"]})	
			except botocore.exceptions.ClientError as e:
					# If the put_item operation failed, print the error code and message
					error_code = e.response['Error']['Code']
					error_message = e.response['Error']['Message']
					logging.error(f"Put item failed with error code {error_code}: {error_message}")
		else:
				raise ValueError("Invalid data format. Expected a dictionary.")		


def test_case_11():
	# define utc offset
	utc_offset = {'hours': 8, 'minutes': 0} 

	# define table
	table_data = boto3.resource('dynamodb').Table(settings.table_data)
	table_metric_daily_cache = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)

	# inject chest data
	converted_input_data_chest, start_date_chest, stop_date_chest = put_dummy_data_to_db('input_data_11_chest.json', table_data, utc_offset)

	# inject finger data
	converted_input_data_finger, start_date_finger, stop_date_finger = put_dummy_data_to_db('input_data_11_finger.json', table_data, utc_offset)

	# update daily cache
	event = read_json('input_data_11_update_cache.json')
	
	response = main_update_cache.lambda_handler(event, None)
	assert response["statusCode"] == 200

	# get latest dateTime as dateTimeUpdated
	if stop_date_chest > stop_date_finger:
		dateTimeUpdated = str(stop_date_chest)
	else:
		dateTimeUpdated = str(stop_date_finger)
	
	user_id = converted_input_data_chest['userId']
	item = query_dynamodb(
		settings.table_metric_daily_cache,
		user_id,
		)

	assert 'dateTime_latest_valid_chest' in item.keys(), "dateTime_latest_valid_chest is missing"
	assert 'dateTime_latest_valid_finger' in item.keys(), "dateTime_latest_valid_finger is missing"
	assert all(item[key] != -1 for key in ['RR','HR','SpO2','dateTime_latest_valid_chest', 'dateTime_latest_valid_finger'])

	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data_chest["dateTime"]})
	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data_finger["dateTime"]})
	table_metric_daily_cache.delete_item(Key={'userId':str(user_id), 'dateTimeUpdated': item["dateTimeUpdated"]})


def test_case_12():
	# define utc offset
	utc_offset = {'hours': 8, 'minutes': 0} 

	# define table
	table_data = boto3.resource('dynamodb').Table(settings.table_data)
	table_metric_daily_cache = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)

	# inject chest data
	converted_input_data_chest, start_date_chest, stop_date_chest = put_dummy_data_to_db('input_data_12_chest.json', table_data, utc_offset)

	# inject finger data
	converted_input_data_finger, start_date_finger, stop_date_finger = put_dummy_data_to_db('input_data_12_finger.json', table_data, utc_offset)

	# update daily cache
	event = read_json('input_data_12_update_cache.json')
	
	response = main_update_cache.lambda_handler(event, None)
	assert response["statusCode"] == 200

	# get latest dateTime as dateTimeUpdated
	if stop_date_chest > stop_date_finger:
		dateTimeUpdated = str(stop_date_chest)
	else:
		dateTimeUpdated = str(stop_date_finger)
	
	user_id = converted_input_data_chest['userId']
	item = query_dynamodb(
		settings.table_metric_daily_cache,
		user_id
		)

	assert 'dateTime_latest_valid_chest' in item.keys(), "dateTime_latest_valid_chest is missing"
	assert 'dateTime_latest_valid_finger' not in item.keys(), "dateTime_latest_valid_finger appears in item"
	assert all(item[key] != -1 for key in ['RR']), "RR is incorrect"
	assert all(item[key] == -1 for key in ['SpO2']), "SpO2 is incorrect"

	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data_chest["dateTime"]})
	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data_finger["dateTime"]})
	table_metric_daily_cache.delete_item(Key={'userId':str(user_id), 'dateTimeUpdated': item["dateTimeUpdated"]})


def test_case_13():
	# define utc offset
	utc_offset = {'hours': 8, 'minutes': 0} 

	# define table
	table_data = boto3.resource('dynamodb').Table(settings.table_data)
	table_metric_daily_cache = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)

	# inject chest data
	converted_input_data_chest, start_date_chest, stop_date_chest = put_dummy_data_to_db('input_data_13_chest.json', table_data, utc_offset)

	# inject finger data
	converted_input_data_finger, start_date_finger, stop_date_finger = put_dummy_data_to_db('input_data_13_finger.json', table_data, utc_offset)

	# update daily cache
	event = read_json('input_data_13_update_cache.json')
	
	response = main_update_cache.lambda_handler(event, None)
	assert response["statusCode"] == 200

	# get latest dateTime as dateTimeUpdated
	if stop_date_chest > stop_date_finger:
		dateTimeUpdated = str(stop_date_chest)
	else:
		dateTimeUpdated = str(stop_date_finger)
	
	user_id = converted_input_data_chest['userId']
	item = query_dynamodb(
		settings.table_metric_daily_cache,
		user_id
		)

	assert 'dateTime_latest_valid_chest' not in item.keys(), "dateTime_latest_valid_chest is missing"
	assert 'dateTime_latest_valid_finger' in item.keys(), "dateTime_latest_valid_finger is missing"
	assert all(item[key] == -1 for key in ['RR']), "RR is incorrect"
	assert all(item[key] != -1 for key in ['SpO2']), "SpO2 is incorrect"

	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data_chest["dateTime"]})
	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data_finger["dateTime"]})
	table_metric_daily_cache.delete_item(Key={'userId':str(user_id), 'dateTimeUpdated': item["dateTimeUpdated"]})


def test_case_14():
	# define utc offset
	utc_offset = {'hours': 8, 'minutes': 0} 

	# define table
	table_data = boto3.resource('dynamodb').Table(settings.table_data)
	table_metric_daily_cache = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)

	# inject chest data
	converted_input_data_chest, start_date_chest, stop_date_chest = put_dummy_data_to_db('input_data_14_chest.json', table_data, utc_offset)

	# inject finger data
	converted_input_data_finger, start_date_finger, stop_date_finger = put_dummy_data_to_db('input_data_14_finger.json', table_data, utc_offset)

	# update daily cache
	event = read_json('input_data_14_update_cache.json')
	
	response = main_update_cache.lambda_handler(event, None)
	assert response["statusCode"] == 200

	# get latest dateTime as dateTimeUpdated
	if stop_date_chest > stop_date_finger:
		dateTimeUpdated = str(stop_date_chest)
	else:
		dateTimeUpdated = str(stop_date_finger)
	
	user_id = converted_input_data_chest['userId']
	item = query_dynamodb(
		settings.table_metric_daily_cache,
		user_id
		)

	assert 'dateTime_latest_valid_chest' not in item.keys(), "dateTime_latest_valid_chest is missing"
	assert 'dateTime_latest_valid_finger' not in item.keys(), "dateTime_latest_valid_finger is missing"
	assert all(item[key] == -1 for key in ['RR']), "RR is incorrect"
	assert all(item[key] == -1 for key in ['SpO2']), "SpO2 is incorrect"

	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data_chest["dateTime"]})
	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data_finger["dateTime"]})
	table_metric_daily_cache.delete_item(Key={'userId':str(user_id), 'dateTimeUpdated': item["dateTimeUpdated"]})


def test_case_15():
	# define utc offset
	utc_offset = {'hours': 8, 'minutes': 0} 

	# define table
	table_data = boto3.resource('dynamodb').Table(settings.table_data)
	table_metric_daily_cache = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)

	# inject chest data
	converted_input_data, start_date, stop_date = put_dummy_data_to_db('input_data_15_chest.json', table_data, utc_offset)

	# update daily cache
	event = read_json('input_data_15_update_cache.json')
	
	response = main_update_cache.lambda_handler(event, None)
	assert response["statusCode"] == 200

	# get latest dateTime as dateTimeUpdated
	dateTimeUpdated = str(stop_date)
	
	user_id = converted_input_data['userId']
	item = query_dynamodb(
		settings.table_metric_daily_cache,
		user_id
		)

	assert 'dateTime_latest_valid_chest' in item.keys(), "dateTime_latest_valid_chest is missing"
	assert 'dateTime_latest_valid_finger' not in item.keys(), "dateTime_latest_valid_finger is missing"
	assert all(item[key] != -1 for key in ['RR']), "RR is incorrect"
	assert all(item[key] == -1 for key in ['SpO2']), "SpO2 is incorrect"

	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data["dateTime"]})
	table_metric_daily_cache.delete_item(Key={'userId':str(user_id), 'dateTimeUpdated': item["dateTimeUpdated"]})


def test_case_16():
	# define utc offset
	utc_offset = {'hours': 8, 'minutes': 0} 

	# define table
	table_data = boto3.resource('dynamodb').Table(settings.table_data)
	table_metric_daily_cache = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)

	# inject chest data
	converted_input_data, start_date, stop_date = put_dummy_data_to_db('input_data_16_chest.json', table_data, utc_offset)

	# update daily cache
	event = read_json('input_data_16_update_cache.json')
	
	response = main_update_cache.lambda_handler(event, None)
	assert response["statusCode"] == 200

	# get latest dateTime as dateTimeUpdated
	dateTimeUpdated = str(stop_date)
	
	user_id = converted_input_data['userId']
	item = query_dynamodb(
		settings.table_metric_daily_cache,
		user_id
		)

	assert 'dateTime_latest_valid_chest' not in item.keys(), "dateTime_latest_valid_chest is missing"
	assert 'dateTime_latest_valid_finger' not in item.keys(), "dateTime_latest_valid_finger is missing"
	assert all(item[key] == -1 for key in ['RR']), "RR is incorrect"
	assert all(item[key] == -1 for key in ['SpO2']), "SpO2 is incorrect"

	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data["dateTime"]})
	table_metric_daily_cache.delete_item(Key={'userId':str(user_id), 'dateTimeUpdated': item["dateTimeUpdated"]})


def test_case_17():
	# define utc offset
	utc_offset = {'hours': 8, 'minutes': 0} 

	# define table
	table_data = boto3.resource('dynamodb').Table(settings.table_data)
	table_metric_daily_cache = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)

	# inject chest data
	converted_input_data, start_date, stop_date = put_dummy_data_to_db('input_data_17_finger.json', table_data, utc_offset)

	# update daily cache
	event = read_json('input_data_17_update_cache.json')
	
	response = main_update_cache.lambda_handler(event, None)
	assert response["statusCode"] == 200

	# get latest dateTime as dateTimeUpdated
	dateTimeUpdated = str(stop_date)
	
	user_id = converted_input_data['userId']
	item = query_dynamodb(
		settings.table_metric_daily_cache,
		user_id
		)

	assert 'dateTime_latest_valid_chest' not in item.keys(), "dateTime_latest_valid_chest is missing"
	assert 'dateTime_latest_valid_finger' in item.keys(), "dateTime_latest_valid_finger is missing"
	assert all(item[key] == -1 for key in ['RR']), "RR is incorrect"
	assert all(item[key] != -1 for key in ['SpO2']), "SpO2 is incorrect"

	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data["dateTime"]})
	table_metric_daily_cache.delete_item(Key={'userId':str(user_id), 'dateTimeUpdated': item["dateTimeUpdated"]})


def test_case_18():
	# define utc offset
	utc_offset = {'hours': 8, 'minutes': 0} 

	# define table
	table_data = boto3.resource('dynamodb').Table(settings.table_data)
	table_metric_daily_cache = boto3.resource('dynamodb').Table(settings.table_metric_daily_cache)

	# inject chest data
	converted_input_data, start_date, stop_date = put_dummy_data_to_db('input_data_18_finger.json', table_data, utc_offset)

	# update daily cache
	event = read_json('input_data_18_update_cache.json')
	
	response = main_update_cache.lambda_handler(event, None)
	assert response["statusCode"] == 200

	# get latest dateTime as dateTimeUpdated
	dateTimeUpdated = str(stop_date)
	
	user_id = converted_input_data['userId']
	item = query_dynamodb(
		settings.table_metric_daily_cache,
		user_id
		)

	assert 'dateTime_latest_valid_chest' not in item.keys(), "dateTime_latest_valid_chest is missing"
	assert 'dateTime_latest_valid_finger' not in item.keys(), "dateTime_latest_valid_finger is missing"
	assert all(item[key] == -1 for key in ['RR']), "RR is incorrect"
	assert all(item[key] == -1 for key in ['SpO2']), "SpO2 is incorrect"

	table_data.delete_item(Key={'userId':str(user_id), 'dateTime': converted_input_data["dateTime"]})
	table_metric_daily_cache.delete_item(Key={'userId':str(user_id), 'dateTimeUpdated': item["dateTimeUpdated"]})


if __name__=="__main__":
   test_case_1() # test statusCode 200 (get_daily_medians)
   test_case_2() # test statusCode 400 (get_daily_medians)
   test_case_3() # chest data on skin with sqa moderate (get_daily_medians)
   test_case_4() # chest data on skin with sqa poor (get_daily_medians)
   test_case_5() # chest data on skin without sqa (get_daily_medians)
   test_case_6() # chest data off skin with sqa moderate (get_daily_medians)
   test_case_7() # chest data off skin with sqa poor (get_daily_medians)
   test_case_8() # chest data off skin without sqa (get_daily_medians)
   test_case_9() # finger data on skin without sqa (get_daily_medians)
   test_case_10() # finger data off skin without sqa (get_daily_medians)
   test_case_11() # test list daily cache - dateTime_latest_valid_chest and dateTime_latest_valid_finger are available with value (chest on skin and good sqa, finger on skin)
   test_case_12() # test list daily cache - dateTime_latest_valid_chest and dateTime_latest_valid_finger are available. Only dateTime_latest_valid_chest has value (chest on skin and good sqa, finger off skin)
   test_case_13() # test list daily cache - dateTime_latest_valid_chest and dateTime_latest_valid_finger are available. Only dateTime_latest_valid_finger has value (chest on skin and poor sqa, finger on skin)
   test_case_14() # test list daily cache - dateTime_latest_valid_chest and dateTime_latest_valid_finger are available. None of them has value (chest off skin and good sqa, finger off skin)
   test_case_15() # test list daily cache - only valid chest data
   test_case_16() # test list daily cache - only invalid chest data
   test_case_17() # test list daily cache - only valid finger data
   test_case_18() # test list daily cache - only invalid finger data
