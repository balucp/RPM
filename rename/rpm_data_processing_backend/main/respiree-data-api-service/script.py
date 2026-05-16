import boto3
import sys
import importlib.util
import logging
import pandas as pd
from pathlib import Path
from decimal import Decimal
from boto3.dynamodb.conditions import Attr
import argparse

#--------------------------------------------------------------------------------
# PATH CONFIGURATION
#--------------------------------------------------------------------------------
CURRENT_FILE = Path(__file__).resolve()
SERVICE_DIR = CURRENT_FILE.parents[1]
ALL_FUNCTIONS_DIR = SERVICE_DIR / "all_functions"
if str(ALL_FUNCTIONS_DIR) not in sys.path:
    sys.path.append(str(ALL_FUNCTIONS_DIR))
spec = importlib.util.spec_from_file_location(
    "all_functions", ALL_FUNCTIONS_DIR / "__init__.py"
)
all_functions = importlib.util.module_from_spec(spec)
sys.modules["all_functions"] = all_functions
spec.loader.exec_module(all_functions)

#--------------------------------------------------------------------------------
# MODULE IMPORTS
#--------------------------------------------------------------------------------
from all_functions.lib_update_cache_incremental import (
    daily_start_stop_timeframe,
    handle_update_daily_cache,
    hourly_start_stop_timeframe,
    handle_update_hourly_cache,
)
from all_functions.lib_query import EarlyWarningScore

#--------------------------------------------------------------------------------
# LOGGING CONFIGURATION
#--------------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)

# ------------------------------------------------------------------------------
# AWS INITIALIZATION
# ------------------------------------------------------------------------------
APP_ID = "mj7rfl8r0p"
# dev -> "mj7rfl8r0p"  staging -> "vvy8n94bto" us-prod -> "rj20wlhfmf"

dynamodb = boto3.resource("dynamodb")

TABLES = {
    "sensor_data": dynamodb.Table(f"respiree-data-processing-{APP_ID}"),
    "manual_data": dynamodb.Table(f"respiree-health-input-{APP_ID}"),
    "hourly_cache": dynamodb.Table(f"respiree-metric-hourly-cache-{APP_ID}"),
    "hourly_staging": dynamodb.Table(f"respiree-staging-{APP_ID}")
}

# -----------------------------------------------------------------------------
# Utility Functions
# -----------------------------------------------------------------------------
def calculate_news(data):
    """Calculate NEWS score for given record."""
    try:
        clean_data = {k: None if v == "nan" else v for k, v in data.items()}

        if not any(k in clean_data for k in ["RR", "HR", "SpO2", "BP_Sys", "body_temperature"]):
            return None

        input_for_ews = {
            "rr": clean_data.get("RR"),
            "hr": clean_data.get("HR"),
            "spo2": clean_data.get("SpO2"),
            "bp_sys": clean_data.get("BP_Sys"),
            "temp": clean_data.get("body_temperature"),
        }

        return EarlyWarningScore(input_for_ews).get_score("NEWS")

    except Exception as e:
        logger.exception(f"Error calculating NEWS: {e}")
        return None


def fetch_all_data_between(start_dt, stop_dt):
    """Fetch all sensor and manual data between given datetimes from DynamoDB."""
    result = {}

    datetime_field_map = {
        "sensor_data": "dateTime",
        "manual_data": "datetime"
    }

    for table_name in ["sensor_data", "manual_data"]:
        table = TABLES[table_name]
        datetime_field = datetime_field_map[table_name]
        items = []
        params = {
            "FilterExpression": Attr(datetime_field).between(start_dt, stop_dt)
        }

        while True:
            response = table.scan(**params)
            items.extend(response.get("Items", []))
            last_key = response.get("LastEvaluatedKey")
            if not last_key:
                break
            params["ExclusiveStartKey"] = last_key

        logger.info(f"[{table_name}] Fetched {len(items)} records between {start_dt} and {stop_dt}")
        result[table_name] = items

    total = sum(len(v) for v in result.values())
    logger.info(f"Fetched total {total} records across both tables.")

    return result


def normalize_records(sensor_items, manual_items):
    """Normalize both sensor and manual data to common fields."""
    sensor_df = pd.DataFrame(sensor_items)
    manual_df = pd.DataFrame(manual_items)

    common_cols = ["userId", "dateTime", "HR", "RR", "SpO2", "body_temperature", "BP_Sys"]

    if not sensor_df.empty:
        sensor_df = sensor_df.rename(columns={
            "userId": "userId",
            "dateTime": "dateTime",
            "HR": "HR",
            "RR": "RR",
            "SpO2": "SpO2",
            "body_temperature": "body_temperature",
            "BP_Sys": "BP_Sys"
        })

        missing_cols = [col for col in common_cols if col not in sensor_df.columns]
        for col in missing_cols:
            sensor_df[col] = None
        if missing_cols:
            logger.debug(f"[sensor_data] Missing columns: {missing_cols}")

        sensor_df = sensor_df[common_cols]
    else:
        sensor_df = pd.DataFrame(columns=common_cols)

    if not manual_df.empty:
        manual_df = manual_df.rename(columns={
            "user_id": "userId",
            "datetime": "dateTime",
            "data_hr": "HR",
            "data_rr": "RR",
            "data_spo2": "SpO2",
            "data_body_temp": "body_temperature",
            "data_bp_sys": "BP_Sys"
        })

        missing_cols = [col for col in common_cols if col not in manual_df.columns]
        for col in missing_cols:
            manual_df[col] = None
        if missing_cols:
            logger.debug(f"[manual_data] Missing columns: {missing_cols}")

        manual_df = manual_df[common_cols]
    else:
        manual_df = pd.DataFrame(columns=common_cols)

    combined_df = pd.concat([sensor_df, manual_df], ignore_index=True)
    combined_df = combined_df.dropna(subset=["userId", "dateTime"], how="any")
    logger.info(f"Normalized combined data: {len(combined_df)} total records.")
    return combined_df


def filter_latest_per_user(df):
    """Sort by dateTime and keep only latest entry per user."""
    df["dateTime"] = pd.to_datetime(df["dateTime"], errors="coerce")
    df = df.dropna(subset=["userId", "dateTime"])
    df = df.sort_values(by=["userId", "dateTime"], ascending=[True, False])
    df = df.drop_duplicates(subset=["userId"], keep="first").reset_index(drop=True)
    return df


def process_record(data):

    """Process a single record: hourly cache, NEWS update, and daily cache."""
    try:
        user_id = data["userId"]
        timestamp = str(data["dateTime"])

        # --- Hourly cache ---
        start_hour, stop_hour = hourly_start_stop_timeframe(user_id=user_id, time_utc_str=timestamp)
        hourly_data = handle_update_hourly_cache(user_id, stop_hour, start_hour)

        # --- NEWS calculation ---
        news_score = calculate_news(data)
        if news_score is not None:
            news_value = Decimal(str(news_score))
            TABLES["hourly_cache"].update_item(
                Key={
                    "userId": hourly_data["userId"],
                    "dateTimeUpdated": hourly_data["dateTimeUpdated"],
                },
                UpdateExpression="SET NEWS = :news",
                ExpressionAttributeValues={":news": news_value},
            )
            logger.info(f"Updated NEWS={news_value} for user {user_id}")

        # --- Delete from staging ---
        TABLES["hourly_staging"].delete_item(
            Key={
                "userId": hourly_data["userId"],
                "dateTimeUpdated": hourly_data["dateTimeUpdated"],
            }
        )

        # --- Daily cache ---
        start_day, stop_day = daily_start_stop_timeframe(user_id=user_id, time_utc_str=timestamp)
        handle_update_daily_cache(user_id, stop_day, start_day)

    except Exception as e:
        logger.exception(f"Error processing record for user {data.get('user_id')}: {e}")


# -----------------------------------------------------------------------------
# Entrypoint
# -----------------------------------------------------------------------------
if __name__ == "__main__":
    
    logger.info("Execution started.")

    parser = argparse.ArgumentParser(description="Process user data between two datetimes.")
    parser.add_argument("start_datetime", type=str, help="Start datetime (format: YYYY-MM-DD HH:MM:SS)")
    parser.add_argument("stop_datetime", type=str, help="Stop datetime (format: YYYY-MM-DD HH:MM:SS)")
    parser.add_argument("--user-id", type=str, default=None, help="(Optional) Specific user_id to process")
    args = parser.parse_args()

    start_datetime = args.start_datetime
    stop_datetime = args.stop_datetime
    specific_user_id = args.user_id

    logger.info(f"Execution started. (Start: {start_datetime}, Stop: {stop_datetime})")

    all_records = fetch_all_data_between(start_datetime, stop_datetime)
    combined_df = normalize_records(all_records["sensor_data"], all_records["manual_data"])
    if specific_user_id:
        combined_df = combined_df[combined_df["userId"] == specific_user_id]

    if combined_df.empty:
        msg = f"No records found for userId {specific_user_id}" if specific_user_id else "No records found in the given timeframe."
        logger.warning(msg)
        sys.exit(0)

    final_df = filter_latest_per_user(combined_df)

    logger.info(f"Total records after filtering latest per user: {len(final_df)}")

    for _, row in final_df.iterrows():
        record_dict = row.to_dict()
        try:
            process_record(record_dict)
        except Exception as e:
            logger.exception(f"Error while processing record for user {record_dict.get('userId')}: {e}")

    logger.info("Execution completed successfully.")

# -----------------------------------------------------------------------------
# SAMPLE CALLS
# -----------------------------------------------------------------------------
"""
Example 1: Process all users between two datetimes
--------------------------------------------------
python update_sensor_mhi_cache.py "2025-09-30 00:00:00" "2025-10-01 10:00:00"

Example 2: Process a specific user
----------------------------------
python update_sensor_mhi_cache.py "2025-09-30 00:00:00" "2025-10-01 10:00:00" --user-id 4821
"""
