import json
import boto3
import numpy as np
from boto3.dynamodb.conditions import Key, Attr
from decimal import Decimal
import logging
import time
import sys
import traceback

import lib_settings as settings
import lib_common as common
import lib_processing as prepro
import lib_processing_wavelets
import lib_update_spot_cache
import lib_update_metric_cache

# from lib_integration import handle_send_data_to_client
from lib_common import convert_decimals_to_floats

import warnings
warnings.filterwarnings("ignore")

""" Logging """
logger = logging.getLogger()
# # logger.setLevel(logging.INFO)

if len(logging.getLogger().handlers) > 0:
    # The Lambda environment pre-configures a handler logging to stderr. If a handler is already configured,
    # `.basicConfig` does not execute. Thus we set the level directly.
    logging.getLogger().setLevel(logging.INFO)
else:
    logging.basicConfig(level=logging.INFO)


def get_packet_info_from_db(db_primary_key, db_sort_key, user_id, date_time):
    table = boto3.resource('dynamodb').Table(settings.table_data)
    queryResponse = table.query(
        KeyConditionExpression=Key(db_primary_key).eq(user_id) & Key(db_sort_key).eq(date_time)
        )
    
    item = queryResponse['Items'][0]

    totalPacket = item['totalPacket']
    packetReceived = item['packetNumber'] # read from DB (str)
    
    packetReceived = packetReceived.split(',')
    packetReceived = [int(packetReceived[i]) for i in range(len(packetReceived))]
    return packetReceived, totalPacket, item



def lambda_handler(event, context):
    request_id = context.aws_request_id # lambda request id

    logging.info({
        "message": "log input",
        "event": event,
        "level": "info",
        "request_id": request_id,
    })

    table = boto3.resource('dynamodb').Table(settings.table_data)

    bucketName = event['Records'][0]['s3']['bucket']['name']
    filePath = event['Records'][0]['s3']['object']['key']

    logging.debug({
            "message": f"bucket name: {bucketName}, file path: {filePath}",
            "level": "debug",
            "request_id": request_id,
        })
    
    splitFilePath = filePath.split('/')[-1]
    splitFilePath = splitFilePath.replace('.txt', '')
    splitFilePath = splitFilePath.split('_')
    
    userID = splitFilePath[0]
    dateTimeStr = splitFilePath[2]+' '+splitFilePath[3].replace('-', ':')

    #TODO:Than. have them in a config or constant file.
    dbPrimaryKey = settings.db_primary_key
    dbSortKey = settings.db_sort_key
    wait_and_check_packet = settings.lambda_wait_and_check_packet #10 #seconds
    
    """
    Check if data exists in database
    """
    #TODO:Than. handle error
    packetReceived, totalPacket, item = get_packet_info_from_db(dbPrimaryKey, dbSortKey, userID, dateTimeStr)
    logging.info(f"item from  get_packet_info_from_db {item}")

    ## save lambda id
    item["aws_request_id_metric"] = request_id
    table.put_item(Item=item)


    flag_start_calculation = False

    if len(packetReceived)>=totalPacket: # received all packet
        flag_start_calculation = True

        logging.info({
            "message": f"All data packets have been received ({len(packetReceived)}/{totalPacket}). Start the processing now.",
            "level": "info",
            "request_id": request_id,
        })
        
    else: # wait N seconds and check if receive new packet
        logging.info({
            "message": f"Received {len(packetReceived)} out of {totalPacket}. Wait for {wait_and_check_packet} seconds to check again if new packet is received.",
            "level": "info",
            "request_id": request_id,
        })

        time.sleep(wait_and_check_packet)
        
        updatedPacketReceived, _, item = get_packet_info_from_db(dbPrimaryKey, dbSortKey, userID, dateTimeStr)
        logging.info(f"item from else  get_packet_info_from_db {item}")

        if packetReceived[-1] == updatedPacketReceived[-1]: # compare latest packet and previous one
            flag_start_calculation = True

            logging.info({
                "message": f"No new packet received (previous packet number = {packetReceived[-1]}, current packet number = {updatedPacketReceived[-1]}). Start processing now.",
                "level": "info",
                "request_id": request_id,
            })
            
        else:
            logging.info({
                "message": f"New packet received (previous packet number = {packetReceived[-1]}, current packet number = {updatedPacketReceived[-1]})",
                "level": "info",
                "request_id": request_id,
            })

    
    if flag_start_calculation:
        dashboardMode = item['dashboardMode']
        hardwareMode = item['hardwareMode']
        filename = item['filename']

        data = common.download_data_from_bucket(bucketName, filePath)
        # table = boto3.resource('dynamodb').Table(settings.table_data)


        """ Handle ACCL issue (value is 0)"""
        if dashboardMode=="RR":

            try:
                data, is_error_detected_0 = prepro.handle_accl_issue(data, 0)
                # item["is_accl_issue_detected"] = is_error_detected

                data, is_error_detected_2048 = prepro.handle_accl_issue(data, value_to_detect=4096/2)
                # item["is_accl_issue_detected"] = is_error_detected

                if (is_error_detected_0 == 1) or (is_error_detected_2048 == 1):
                    is_error_detected = 1
                else:
                    is_error_detected = 0

                item["is_accl_issue_detected"] = is_error_detected

                if is_error_detected:
                    logging.warning({
                        "message": f"ACCL issue detected and handled in RR mode",
                        "level": "warning",
                        "request_id": request_id,
                    })

                    euclidean_distances = prepro.calculate_euclidean_distance(data[:, 3], data[:, 4], data[:, 5])
                    data[:, 2] = euclidean_distances

            except Exception as e:
                logging.error({
                    "message": f"Fail to calculate euclidean distance after handling ACCL issue. Exception error message is {e}",
                    "level": "error",
                    "request_id": request_id,
                })
                # print()
            
        # print()

        # ch = 3
        # test 1: first point is 0
        # data[0, ch] = 0 # 2058

        # test 2: last point is 0
        # data[-1, ch] = 0 # 2060
        
        # test 3: middle single 0 with non-zero neighbors
        # data[3, ch] = 0 # 2059.5
        
        # test 4: middle single 0 with one zero neighbor
        # data[3, ch] = 0
        # data[4, ch] = 0
        
        # test 5: middle multiple 0s
        # data[3, ch] = 0 # 2059.5
        # data[6, ch] = 0 # 2061

        # new_data, is_error_detected = prepro.handle_accl_issue(data)

        # print("Front")
        # print((new_data[:,3] - data[:,3])[:10])
        # print((new_data[:,4] - data[:,4])[:10])
        # print((new_data[:,5] - data[:,5])[:10])
        # print("End")
        # print((new_data[:,3] - data[:,3])[-5:])
        # print((new_data[:,4] - data[:,4])[-5:])
        # print((new_data[:,5] - data[:,5])[-5:])
        # print()



        try:
            #TODO function should return metric and save outside the function.
            #TODO we should use item.copy() instead of item
            item = prepro.pipeline_calculation(dashboardMode, hardwareMode, data, filename, item, table)
            logging.info(f"parameters of  pipeline_calculation dashboardMode {dashboardMode}")
            # logging.info(f"parameters of  pipeline_calculation hardwareMode {hardwareMode}")
            # logging.info(f"parameters of  pipeline_calculation data {data}")
            # logging.info(f"parameters of  pipeline_calculation filename {filename}")
            # logging.info(f"parameters of  pipeline_calculation item {item}")
            # logging.info(f"parameters of  pipeline_calculation table {table}")
            # logging.info(f"item from pipeline_calculation {item}")
        except Exception as e:
            logging.error({
                "message": f"Data processing pipeline (pipeline_calculation failed). Exception error message is {e}",
                "level": "error",
                "request_id": request_id,
            })
            
            # temp_item = item.copy()

            if dashboardMode=="RR":
                item["skin_temperature"] = -1 # off skin
                item["RR"] = str(np.nan)
                item["sensor_onskin_status"] = 0
                item["RR_sd"] = str(np.nan)
            elif dashboardMode=="HR":
                item["accepted_frame_spo2_ratio"] = -1 # off skin
                item["val_sd_signal_w_sqa"] = -1
                item["HR"] = str(np.nan)
                item["SpO2"] = str(np.nan)
                item["sensor_onskin_status"] = 0
                item["HR_sd"] = str(np.nan)
                item["SpO2_sd"] = str(np.nan)
            
            item["error_pipeline_calculation"] = 1
            
            table.put_item(Item=item)
        
        try:
            """
            check data length. if data length is lesser than threshold, set it as invalid
            """
            # get data length (record server received)
            data_length = len(data)

            # get threshold accoirding to mode
            threshold_min_length_compute_metric = settings.threshold_min_length_compute_metric

            item["debug_data_length_too_short"] = {
                    "threshold": threshold_min_length_compute_metric,
                    "is_shorter_than_threshold": 0
                }
            
            val_nan = settings.val_replace_NaN
            is_data_shorter_than_threshold = False

            # compare threshold with data length
            if (dashboardMode == "RR") and (data_length < threshold_min_length_compute_metric["RR"]):
                item["RR"] = "nan"
                item["sensor_onskin_status"] = val_nan
                is_data_shorter_than_threshold = True
            
            # compare threshold with data length
            if (dashboardMode == "HR"):

                if data_length < threshold_min_length_compute_metric["HR"]:
                    item["HR"] = "nan"
                    is_data_shorter_than_threshold = True
                    
                if data_length < threshold_min_length_compute_metric["SpO2"]:
                    item["SpO2"] = "nan"
                    is_data_shorter_than_threshold = True
                
                if data_length < threshold_min_length_compute_metric["finger_on_skin_algo"]:
                    item["sensor_onskin_status"] = val_nan
                    is_data_shorter_than_threshold = True


            if is_data_shorter_than_threshold:
                item["debug_data_length_too_short"]["is_shorter_than_threshold"] = 1
                item["debug_data_length_too_short"]["data_length"] = data_length
                logging.warning(f"data {dashboardMode} lenght is {data_length}. shorter than threshold {threshold_min_length_compute_metric}")

            table.put_item(Item=item)

        except:
            logging.error("error when verifying data length")
                


        """ Wavelets Transform To Extract Heart Rate From Chest (RR mode) """
        if dashboardMode == 'RR': # if RR mode, extract HR from chest

            logging.info({
                "message": f"Start computing HR from the chest using Wavelets Transform",
                "level": "info",
                "request_id": request_id,
            })

            if hardwareMode == 'respiratory-rate':
                params_wt = settings.initParameters('wavelets_HR_60ms')
            elif hardwareMode == 'pulse-oximetry':
                params_wt = settings.initParameters('wavelets_HR_40ms')

            try:
                data_pd = data[:,1]
                timestamp = np.arange(len(data_pd)) * params_wt['sampling_time']

                data_input = np.array([timestamp, data_pd]).T

                waveletsTransform = lib_processing_wavelets.calculate_bpm_using_dwt(data_input, params_wt)
                waveletsTransform.run_calculation_wt()

                temp_output_wt = waveletsTransform.output_feature
                output_wt ={}
                for key in temp_output_wt.keys():
                    if key in ['cwt_time','time']:
                        continue
                    
                    output_wt[key] = prepro.process_output(temp_output_wt[key], 2)

                queryResponse = table.query(
                    KeyConditionExpression=Key(dbPrimaryKey).eq(userID) & Key(dbSortKey).eq(dateTimeStr)
                )
                
                item = queryResponse['Items'][0]
                logging.info(f"item from queryResponse-A {item}")

                item['waveletsTransform'] = output_wt
                item['hr_chest'] = output_wt['maxPeak mean + median']

            except Exception as e:

                item['hr_chest'] = None

                logging.error({
                    "message": f"Extracting HR from chest using Wavelets Transform failed. Exception error message is {e}",
                    "level": "error",
                    "request_id": request_id,
                })

        else:
            item['hr_chest'] = None

        # save data to DB
        table.put_item(Item=item)


        """ Extract activeness from chest data """
        if dashboardMode == 'RR': # if RR mode, extract activeness
            
            data_accl = data[:,2]

            """ query record from DB """
            try:
                queryResponse = table.query(
                    KeyConditionExpression=Key(dbPrimaryKey).eq(userID) & Key(dbSortKey).eq(dateTimeStr)
                )
                item = queryResponse['Items'][0]
                logging.info(f"item from queryResponse-B {item}")
            except Exception as e:
                logging.error({
                    "message": f"Unable to find the record (pk: {userID}, sk:{dateTimeStr}) in DB. Exception error message is {e}.",
                    "level": "error",
                    "request_id": request_id,
                })

            """ Step Count """
            try:
                logging.info({
                    "message": f"Start calculating step count",
                    "level": "info",
                    "request_id": request_id,
                })
                stepcount = prepro.calculate_stepcount(
                    data_accl, 
                    delta=settings.stepcount_algo_delta, 
                    wsize=settings.stepcount_algo_mva_wsize
                    )
                item['activity_step'] = stepcount

            except Exception as e:
                logging.error({
                    "message": f"Fail to calculate step count. Exception error message is {e}",
                    "level": "error",
                    "request_id": request_id,
                })
            
            """ Start calculating sleep and awake """
            try:
                logging.info({
                    "message": f"Start calculating sleep and awake",
                    "level": "info",
                    "request_id": request_id,
                })
                
                params_activeness = settings.initParameters('RR-60ms')
                params_activeness['window_mva'] = settings.activeness_wsize_mva
                params_activeness['window_bl'] = settings.activeness_wsize_bl

                point_sleep, point_awake = prepro.calculate_activeness(data_accl, settings.activeness_threshold, params_activeness, settings.activeness_mask_size_seconds)

                item['point_sleep'] = point_sleep
                item['point_awake'] = point_awake


                """ calculate activity percentage """
                try:
                    total_point_activity = point_sleep + point_awake
                    percentage_activity = int((point_awake/total_point_activity)*100)
                    percentage_sleep = 100 - percentage_activity
                except:
                    percentage_activity = settings.val_replace_NaN
                    percentage_sleep = settings.val_replace_NaN                

                item['activity'] = percentage_activity


                """ calculate sleep duration (seconds) """
                if percentage_sleep > 5: # assume no motion when sleeping
                    sleep_duration_seconds = int(item['recordReceivedByGateway']) * params_activeness['sampling_time']
                else:
                    sleep_duration_seconds = 0
                item['sleep_duration_seconds'] = Decimal("{:.2f}".format(sleep_duration_seconds))

            except Exception as e:
                logging.error({
                    "message": f"Fail to calculate sleep and awake. Exception error message is {e}",
                    "level": "error",
                    "request_id": request_id,
                })
                

            """ calculate calories burned """
            try:
                logging.info({
                    "message": f"Start calculating calories burned",
                    "level": "info",
                    "request_id": request_id,
                })
                
                calories = prepro.calories_burned(stepcount)
                
                item['activity_calories'] = calories

            except Exception as e:
                logging.error({
                    "message": f"Fail to calculate calories_burned. Exception error message is {e}",
                    "level": "error",
                    "request_id": request_id,
                })
        
            
            
            """ stress level calculation """
            #TODO:Than. deploy ML model for wellness calculation
            # try:
            #     # add dummy stress
            #     stress_percentage = np.random.randint(low=20, high=95)
            #     calmness_percentage = 100 - stress_percentage
            #     item['wellness_stress'] = stress_percentage
            #     item['wellness_calmness'] = calmness_percentage
            # except Exception as e:
            #     item['wellness_stress'] = settings.val_replace_NaN
            #     item['wellness_calmness'] = settings.val_replace_NaN
            #     print('stress level calculation: {}'.format(e))                  


            table.put_item(Item=item)
    

    """ Update dateTime in DB """
    if flag_start_calculation:

        logging.info(f"flag_start_calculation from  item {item}")
        new_item = item.copy()
        new_item['dateTime'] = new_item['dateTimeSensor']
        new_item['recordServerReceived'] = len(data)
        
        """ calculate body temperature """
        #TODO:Than. this should be excecute before entering this if else
        try:
            if dashboardMode == 'RR':
                
                skin_temperature, num_temperature_out_of_range = prepro.extract_temperature(
                    data[:,6], 
                    settings.error_handling_minmax_skin_temperature_value_bool, 
                    settings.error_handling_minmax_skin_temperature_value
                    )

                new_item['skin_temperature'] = Decimal('{:.2f}'.format(skin_temperature))
                new_item['num_temperature_out_of_range'] = num_temperature_out_of_range

                if skin_temperature < 35:
                    body_temperature = skin_temperature + 2
                elif (skin_temperature >= 35) and (skin_temperature <= 36):
                    body_temperature = skin_temperature + 1.3
                elif skin_temperature > 36:
                    body_temperature = skin_temperature + 1
                else:
                    body_temperature = skin_temperature

                new_item['body_temperature'] = Decimal('{:.2f}'.format(body_temperature))
                
        except Exception as e:
            logging.error({
                    "message": f"Fail to extract temperature. Exception error message is {e}",
                    "level": "error",
                    "request_id": request_id,
                })

        table.delete_item(
            Key={
                dbPrimaryKey: userID, 
                dbSortKey: dateTimeStr
            }
        )
        logging.info(f"deleted min-metric-cache of  {userID}{dateTimeStr}")


        #TODO:Than. Consider separate this function to differetn backend service
        """ send data to client """
        try:
            logging.info({
                        "message": f"triggering aws lambda",
                        "level": "info",
                        "request_id": request_id,
                    })
            
            lambda_client = boto3.client('lambda')
            invoke_response = lambda_client.invoke(FunctionName=settings.aws_lambda_send_data_to_client, 
                                InvocationType='RequestResponse',
                                Payload=json.dumps(convert_decimals_to_floats(new_item))) #TODO.Than: add function name in config
            
            response_lambda = json.loads(invoke_response['Payload'].read())

            ## mark in column that this is sent
            new_item['data_is_sent_to_client'] = response_lambda['bool_data_is_sent']
            new_item['aws_request_id_data_sent'] = response_lambda['aws_request_id']

        except Exception as e:
            logging.error({
                    "message": f"Fail to invoke {settings.aws_lambda_send_data_to_client}. error message is {e}.",
                    "level": "error",
                    "request_id": request_id,
                })


        table.put_item(Item=new_item)
        lib_update_spot_cache.update(new_item)
        

        try: # update metric cache (minutes)
            logging.info(f"lib_update_metric_cache from  new_item {new_item}")
            lib_update_metric_cache.update(new_item, res='minutes')
        except Exception as e:
            exc_type, exc_value, exc_traceback = sys.exc_info()
            err = "\n".join(traceback.format_exception(*sys.exc_info()))
            logging.error({
                "message": f"Fail to update metric cache (minutes). Exception error message is {err}",
                "level": "error",
                "request_id": request_id,
            })


    return {
        'statusCode': 200,
        'body': json.dumps('Processing is done.')
    }
