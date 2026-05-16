import logging
import requests
import pandas as pd
from datetime import datetime
from dateutil.relativedelta import relativedelta
import lib_settings as settings
from urllib.parse import urljoin
import lib_common_ai as common_ai_utils

# Construct the necessary URL
PATIENT_DEMOGRAPIC_POST_URL = urljoin(
    settings.AI_BACKEND_URL, settings.UI_URL_REST_API_postDemographicInfo
)

# Set the request headers for authentication and content-type
HEADERS = {
    "accept": "*/*",
    "server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"],
    "Content-Type": "application/json",
}

def generate_ai_prediction_minute(item, source, request_id):
    """
        Processes a single vital sign record for AI prediction generation. 

        Steps:
        1. Enriches the input item with additional patient data (like DOB to calculate age).
        2. Filters records to include only those where the patient is on the watchlist 
        and the resolution is 'minutes'.
        3. Constructs a structured payload for AI prediction.
        4. Sends the payload to an external AI engine API for processing.

        Parameters:
        ----------
        item : dict
            A dictionary containing raw vital data for a single user, including user ID,
            datetime, vitals (HR, RR, SpO2, etc.), resolution, and other metadata.

        Returns:
        -------
        tuple
            A tuple containing the HTTP status code and a message string:
            - (200, message) if the data is successfully processed or if no eligible records are found.
            - (400, error_message) if the API request fails due to a request exception.
    """

    if isinstance(item, dict):    
        item["dateTimeUpdated"] = item["dateTime"]
        records = [item]
    else:
        records = item
    df = pd.DataFrame(records)
    df["user_id"] = pd.to_numeric(df["userId"], errors="coerce").astype("Int64")
    user_id_list = df["user_id"].unique()
    user_dob_mapping = common_ai_utils.fetch_patient_details(user_id_list)
    dob_df = pd.DataFrame.from_dict(user_dob_mapping, orient="index").reset_index()
    dob_df.rename(columns={"index": "user_id"}, inplace=True)

    df = df.merge(dob_df, on="user_id", how="left")
    df["age"] = df["age"].fillna(0).astype(int)
    cols_to_convert = ["RR", "HR", "SpO2", "body_temperature", "BP_Sys", "BP_Dia"]

    # Ensure all columns exist in DataFrame, fill missing ones with None (NaN)
    for col in cols_to_convert:
        if col not in df.columns:
            df[col] = None
    df[cols_to_convert] = (
        df[cols_to_convert].apply(pd.to_numeric, errors="coerce").astype("Float64")
    )

    # LOGIC : Keep only rows where 'isonwatchlist' is True, 'resolution' is 'minutes', and 'isactive' is True
    df = df[(df['isonwatchlist'] == True) & (df['resolution'].isin(['minutes'])) & (df['isactive'] == True)]

    if not df.empty:
        payloads = []
        for _, row in df.iterrows():
            payloads.append({
                "user_id": row["user_id"],
                "age": None if pd.isna(row["age"]) else row["age"],
                "gender": None if pd.isna(row["gender"]) else row["gender"].capitalize(),
                "is_watchlist": False if pd.isna(row["isonwatchlist"]) else row["isonwatchlist"],
                "resolution_setting": None if pd.isna(row["resolution"]) else row["resolution"],
                "model_list": common_ai_utils.format_model_list(row["model"]),
                "threshold": None if pd.isna(row["threshold"]) else row["threshold"],
                "source": source,
                "data": {
                    "rr": None if pd.isna(row["RR"]) else row["RR"],
                    "hr": None if pd.isna(row["HR"]) else row["HR"],
                    "spo2": None if pd.isna(row["SpO2"]) else row["SpO2"],
                    "bp_sys": None if "BP_Sys" not in row or pd.isna(row.get("BP_Sys")) else row["BP_Sys"],
                    "bp_dia": None if "BP_Dia" not in row or pd.isna(row.get("BP_Dia")) else row["BP_Dia"],
                    "body_temp": None if pd.isna(row["body_temperature"]) else row["body_temperature"],
                },
                "dynamic_model_selection_enabled": row["dyn_model_selection"],
                "datetime": row["dateTimeUpdated"],
                "flushout_period": None if pd.isna(row["flushout_period"]) else row["flushout_period"],
            })
        logging.info(f"Constructed payload : {payloads} of {len(payloads)} records. Sending to AI backend.")
        try:
            response = requests.post(
                PATIENT_DEMOGRAPIC_POST_URL, json={"vitals": payloads}, headers=HEADERS
            )
            response.raise_for_status()
            logging.info(
                {
                    "message": f"Successfully processed {len(records)} records",
                    "level": "info",
                    "record_count": len(records),
                    "request_id": request_id,
                }
            )
            return 200, f"Successfully processed {len(records)} records"
        except requests.RequestException as e:
            logging.error(
                {
                    "message": "Failed to send data",
                    "level": "error",
                    "error": str(e),
                    "payload": payloads,
                    "request_id": request_id,
                }
            )
            return 400, f"Failed to send data: {payloads}, Error: {e}"
    else:
        logging.info(
            {
                "message": "No eligible records found for processing",
                "level": "info",
                "request_id": request_id,
            }
        )
        return 200, "No eligible records found for processing"

def lambda_handler(event, context):

    global request_id

    request_id = context.aws_request_id
    source = event.get("source")
    event_data = event.get("data")

    logging.info(
        {
            "message": f"invoke data integration lambda function",
            "level": "info",
            "data": event,
            "request_id": request_id,
        }
    )

    status, message = generate_ai_prediction_minute(event_data, source, request_id)

    response = {
        "status": status,
        "message": message,
        "aws_request_id": request_id,
    }

    return response
