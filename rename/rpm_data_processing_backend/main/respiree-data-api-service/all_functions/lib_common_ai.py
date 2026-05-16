import logging
import requests
from datetime import datetime
from dateutil.relativedelta import relativedelta
import lib_settings as settings
from urllib.parse import urljoin


# Construct the necessary URL
PATIENT_DETAILS_GET_URL = urljoin(
    settings.UI_URL_REST_API_BASE, settings.UI_URL_REST_API_getPatientDetails
)

# Set the request headers for authentication and content-type
HEADERS = {
    "accept": "*/*",
    "server-auth-key": settings.UI_REST_API_HEADER["server-auth-key"],
    "Content-Type": "application/json",
}

def fetch_patient_details(user_id_list):
    """
        Fetch detailed patient information from an external REST API for a list of user IDs.

        This function calls the external patient details API and gathers the following 
        information for each valid user ID (user_id >= 0):
            - Date of birth (dob)
            - Age (calculated from dob)
            - Gender
            - Watchlist status (isOnWatchlist)
            - Patient resolution setting
            - Selected AI model name
            - Model pipeline configuration
            - AI solution flush-out period

        Parameters:
        ----------
        user_id_list : list[int]
            List of user IDs (integers) for which the patient details are to be fetched.

        Returns:
        -------
        dict[int, dict]
            A dictionary mapping each user ID to their corresponding patient detail dictionary. 
            Each entry contains keys: 'dob', 'age', 'gender', 'isonwatchlist', 'resolution', 
            'model', 'modelconfig', and 'flushout_period'.
    """

    def calculate_age(dob):
        if not dob:
            return None
        dob = datetime.strptime(dob, "%Y-%m-%d")
        age = relativedelta(datetime.now().date(), dob)
        return age.years

    user_id_list = [uid for uid in user_id_list if uid > 0]
    user_id_string = ",".join(map(str, user_id_list))

    url = f"{PATIENT_DETAILS_GET_URL}?patientIds={user_id_string}"
    try:
        response = requests.get(url, headers=HEADERS)
        if response.status_code != 200:
            logging.error(f"Backend API {url} failed. Status code is {response.status_code}")
        patient_details = response.json()
    except Exception as e:
        patient_details = []
        logging.error(f"Unexpected error occurred while fetching patient details: {e}")

    user_dob_mapping = {}
    user_dob_mapping = {
        user_id: {
            "dob": None,
            "age": None,
            "gender": None,
            "isonwatchlist": None,
            "resolution": None,
            "modelconfig": None,
        }
        for user_id in user_id_list
    }
    for patient_info in patient_details:
        patient_id = patient_info.get("patientId")
        patient_data = patient_info.get("patient", {})
        ai_solution_settings = patient_info.get("aiSolutionSetting", {})
        resolution = patient_data.get("patientResolution", {}).get("resolution")
        if resolution == 'hourly':
            model_field = 'hourlySelectedModels'
            dyn_model_selection_field = 'dynamicHourlyModelSelectionEnabled'
        else:
            model_field = 'minuteSelectedModels'
            dyn_model_selection_field = 'dynamicMinuteModelSelectionEnabled'
        if patient_id in user_dob_mapping:
            user_dob_mapping[patient_id] = {
                "dob": patient_info.get("dob"),
                "age": calculate_age(patient_info.get("dob")),
                "gender": patient_data.get("gender"),
                "organization_id": patient_data.get("organizationId"),
                "isonwatchlist": patient_data.get("isOnWatchlist"),
                "resolution": resolution,
                "model": ai_solution_settings.get(model_field, []),
                "dyn_model_selection": ai_solution_settings.get(dyn_model_selection_field, False),
                "threshold": ai_solution_settings.get("probabilityThreshold"),
                "flushout_period": ai_solution_settings.get("flushOutPeriod") or None,
                "isactive": ai_solution_settings.get("isActive", False),
            }

    return user_dob_mapping

def format_model_list(val):
    """
    Format the model list field.

    - If val is None or NaN -> return {}.
    - If val is a list of dicts -> return only the "name" fields as a list of dicts.
    - Otherwise -> return {}.
    """
    if val is None or (isinstance(val, float) and pd.isna(val)) or (isinstance(val, list) and len(val) == 0):
        return {}
    if isinstance(val, list):
        return [{"name": item["name"]} for item in val if "name" in item]
    return {}
