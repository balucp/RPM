import sys
import boto3
import json
import logging
import traceback
import pandas as pd
from decimal import Decimal
from boto3.dynamodb.conditions import Attr
from datetime import datetime, timezone
import lib_common_ai as common_ai_utils
import lib_settings as settings
import lib_common as common_utils
from urllib.parse import urljoin


from main_upload_staging import (
    remove_processing_records_from_df,
    compute_news_score,
    metric_hourly_staging_table,
)
from lib_common import check_valid_bearer
from lib_settings import COMMON_HEADERS

common_header = {
    **COMMON_HEADERS,
    "Access-Control-Allow-Methods": "GET"
    }


def fetch_dynamodb_records(timestamp):
    """
    Fetch records from DynamoDB 'metric_hourly_staging_table' updated within the last hour.

    Returns:
        tuple: (records: list or None, status_code: int, message: str or None)
    """
    
    dt_obj = datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    start_time = dt_obj.strftime("%Y-%m-%d %H:00:00")
    stop_time = dt_obj.strftime("%Y-%m-%d %H:59:59")
    
    logging.info(
        f"Querying DynamoDB for records updated between {start_time} and {stop_time} UTC."
    )

    try:
        response = metric_hourly_staging_table.scan(
            FilterExpression=Attr("dateTimeUpdated").between(start_time, stop_time)
        )
        records = response.get("Items", [])

        hourly_records = []

        for item in records:
            if not item['userId'].endswith('#minutes'):
                hourly_records.append(item)


        if not hourly_records:
            logging.info("No records found in the specified time range.")
            return [], 200, "No data to process"

        logging.info(f"Retrieved {len(hourly_records)} records from DynamoDB.")    
        return hourly_records, 200, None
    
    except Exception as e:
        logging.error(f"Exception occurred while querying DynamoDB: {e}", exc_info=True)
        return None, 400, f"DynamoDB query error: {e}"

def fetch_records_for_users(user_ids, timestamp):
    """
    Fetch staging table records only for the specified user_ids.
    """
    try:
        logging.info(f"Fetching staging table records for users: {user_ids}")

        records, status, error = fetch_dynamodb_records(timestamp)

        # Filter records for specific users
        filtered = [rec for rec in records if rec.get("userId") in user_ids]
        logging.info(f"Filtered {len(filtered)} records out of {len(records)} total.")
        return filtered, status
    except Exception as e:
        err = "\n".join(traceback.format_exception(*sys.exc_info()))
        logging.error(f"Error fetching records for users {user_ids}: {err}")
        return [], 500

def delete_records_from_staging_table(records):
    """
    Permanently delete processed items from metricHourlyCacheStagingTable.
    """
    logging.info(f"Deleting {len(records)} records from metricHourlyCacheStagingTable...")

    for item in records:
        try:
            metric_hourly_staging_table.delete_item(
                Key={
                    "userId": item["userId"],
                    "dateTimeUpdated": item["dateTimeUpdated"],
                }
            )
            logging.info(
                f"Deleted record userId={item['userId']}, dateTimeUpdated={item['dateTimeUpdated']}"
            )
        except Exception as e:
            logging.error(f"Failed to delete record {item}: {e}", exc_info=True)

    logging.info("Staging table cleanup complete.")


def run_manual_hourly_job(user_ids, timestamp):
    """
    Main manual trigger function.
    """
    try:
        logging.info("Manual Hourly Trigger Started")

        # FETCH ONLY SPECIFIED USERS
        records, status = fetch_records_for_users(user_ids, timestamp)
        if not records:
            logging.info("No matching records found. Exiting.")
            return {"status": 200, "message": "No records found"}

        df = pd.DataFrame(records)
        df["user_id"] = pd.to_numeric(df["userId"], errors="coerce").astype("Int64")
        logging.info(f"Process record {len(df)} in staging. Content {df}")

        # Ensure required vital sign columns exist and convert them to Float64
        cols_to_convert = ["RR", "HR", "SpO2", "body_temperature", "BP_Sys", "BP_Dia"]
        for col in cols_to_convert:
            if col not in df.columns:
                df[col] = None
        df[cols_to_convert] = (
            df[cols_to_convert].apply(pd.to_numeric, errors="coerce").astype("Float64")
        )

        # Compute NEWS for each record in the DataFrame
        logging.info("Calculating NEWS scores for each record.")
        df["news"] = df.apply(lambda row: compute_news_score(row), axis=1)
        logging.info(f"Calculating NEWS score for {len(df)} records.")

        user_id_list = df["user_id"].unique()
        user_dob_mapping = common_ai_utils.fetch_patient_details(user_id_list)

        dob_df = pd.DataFrame.from_dict(user_dob_mapping, orient="index").reset_index()
        dob_df.rename(columns={"index": "user_id"}, inplace=True)
        df = df.merge(dob_df, on="user_id", how="left")
        df["age"] = df["age"].fillna(0).astype(int)

        table_patient_list_cache = boto3.resource("dynamodb").Table(settings.table_patient_list_cache)
        for organization_id, user_id, news in zip(df['organization_id'], df['user_id'], df['news']):
            try:
                if news != None:
                    news = Decimal(str(news))
                    table_patient_list_cache.update_item(
                        Key={"organization_id": organization_id, "sk": f'hourly#{user_id}'},
                        UpdateExpression="SET news = :news",
                        ExpressionAttributeValues={":news": news},
                    )
                    logging.info(f"[{organization_id}#{user_id}#hourly] NEWS score updated in patient list cache")
            except Exception as e:
                logging.error(
                    f"Failed to update NEWS score for {organization_id}#{user_id}: {e}",
                    exc_info=True
                )

            try:
                news_value = int(news)
                payload = {
                        "data": [
                            {
                                "userId": int(user_id),
                                "source": settings.datasource_to_payload_mapping.get("sensor"),
                                "latestVitals": {
                                    "hourly": {"news": news_value}
                                },
                            }
                        ]
                    }
                mastercache_post_url = urljoin(
                    settings.UI_URL_REST_API_BASE, settings.UI_URL_REST_API_MASTER_CACHE
                )
                status_code, message = common_utils.backend_service_post_request(mastercache_post_url, payload)
                if status_code in range(200, 300):
                    logging.info(f"[NEWS] Master Cache updated successfully for user {user_id}. {message}")
                else:
                    logging.warning(f"[NEWS] Failed to update Master Cache for user {user_id}. {message}")
            except Exception as e:
                logging.error(f"Error while preparing payload for Master Cache update for user {user_id}. Error: {str(e)}")

        # REMOVE FROM PROCESSING-IN-PROGRESS TABLE
        df = pd.DataFrame(records)
        remove_processing_records_from_df(df)

        # DELETE FROM STAGING TABLE
        delete_records_from_staging_table(records)

        status = 200
        message = "Manual hourly job completed successfully"
        logging.info("Manual Hourly Trigger Completed")
    except Exception as e:
        err = "\n".join(traceback.format_exception(*sys.exc_info()))
        logging.error(f"Manual hourly job failed: {err}")
        status = 500
        message = f"Manual hourly job failed due to exception {err}"
    return {"status": status, "message": message}

# @check_valid_bearer
def lambda_handler(event, context):

    logging.info(f"event: {event}")
    try:
        event_body = json.loads(event["body"])

        if "user_ids" not in event_body or "timestamp" not in event_body:
            logging.error("Missing required parameters 'user_ids' or 'timestamp'")
            return {
                "statusCode": 400,
                "headers": common_header,
                "body": json.dumps(
                    {
                        "statusCode": 400,
                        "response": "Missing required parameters 'user_ids' or 'datetime'",
                    }
                ),
            }

        user_ids = event_body["user_ids"]
        timestamp = event_body["timestamp"]
        user_ids_to_process = [id.strip() for id in user_ids.split(",")]
        logging.info(f"Manual run triggered for userIds: {user_ids_to_process} Timestamp : {timestamp}")

        result = run_manual_hourly_job(user_ids_to_process, timestamp)
        status = result.get("status", 200)
        message = result.get("message", "")

    except Exception as e:
        err = "\n".join(traceback.format_exception(*sys.exc_info()))
        logging.error(f"Manual hourly trigger failed: {err}")
        message = "Exception occurred during lambda execution"
        status = 500

    return {
        "statusCode": status,
        "headers": common_header,
        "body": json.dumps({"statusCode": status, "response": message}),
    }
