from lib_settings import bucket_name

#TODO:Than. move config in DB or env setting

default_template = {
        "URL": None,
        "HEADERS": {
            "Content-Type": "application/json",
            # "Content-Encoding": "utf-8",
            "Authorization": None
        },
        "VALID_MODE": ["RR", "HR"],
        "PAYLOAD_TEMPLATE": {
            "datetime_chest": None,
            "datetime_finger": None,
            "RR": None,
            "TD": None,
            "DC": None,
            "SpO2": None,
            "HR": None,
            "signal_quality": None,
            "activity": None,
            "skin_temperature": None,
            "sensor_id": None,
            "battery": None,
            "flag": None,
        },
        "VAL_NAN": -1,
        "METHOD": 1, # default
        "JSON_DUMPS_PAYLOAD": False
    }


integration_organization_config_dict = {
    "default": default_template,
    "TEMUS Test": {
        "URL": "https://SafeOpsDevIOTHub.azure-devices.net/devices/dover123/messages/events?api-version=2018-04-01",
        "HEADERS": {
            "Content-Type": "application/json",
            "Content-Encoding": "utf-8",
            "Authorization": "SharedAccessSignature sr=SafeOpsDevIOTHub.azure-devices.net%2Fdevices%2Fdover123&sig=fEG1XNypz4jVKYpLhYg4%2B5fZajajbfiHttW7AwmbOHI%3D&se=1711784419"
        },
        "VALID_MODE": ["RR"],
        "PAYLOAD_TEMPLATE": {
            "datetime": None, #
            "RR": None,
            "activity": None,
            "skin_temperature": None,
            "sensor_id": None,
            "battery": None,
            "flag": None,
            "cid": "Fac-0dec" #
        },
        "VAL_NAN": -1,
        "METHOD": 2,
        "JSON_DUMPS_PAYLOAD": False
    }, # config for Temus integration
    "Intellibridge": {
        "HEADERS": {
            "Content-Type": "application/json",
            "Content-Encoding": "utf-8",
        },
        "VALID_MODE": ["RR", "HR"],
        "PAYLOAD_TEMPLATE": {
            "timestamp": None,
            "patient_id": None,
            "data": {
                "rr": None,
                "hr": None,
                "spo2": None,
                "rr_td": None,
                "rr_dc": None,
                "skin_temperature": None,
                "activity": None,
                "chest_signal_quality": None,
                "finger_signal_quality": None,
                "finger_skin_contact": None,
                "chest_skin_contact": None,
                "risk_probability": None,
            },
            "device": {
                "sensor_name": None,
                "gateway_name": None,
                "sensor_battery": None,
            },
        },
        "VAL_NAN": -1,
        "METHOD": 3,
        "JSON_DUMPS_PAYLOAD": True,
        "CERTIFICATE": {
            "BUCKET_NAME": bucket_name,
            "CERT_KEY": "certs/client_cert.pem",
            "PRIVATE_KEY": "certs/client_key.pem",
            "CA_KEY": "certs/ca_bundle.pem",
            "CERT_PATH": "/tmp/client_cert.pem", # Temporary file paths in AWS Lambda
            "KEY_PATH": "/tmp/client_key.pem",
            "CA_PATH": "/tmp/ca_bundle.pem",
        }
    },
}
