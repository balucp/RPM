from decimal import Decimal
import lib_update_spot_cache

item = {
    'userId':	str(228),
    'dateTimeServerReceived':	'40891-08-15 19:19:19',
    'dateTime':	'2022-08-13 16:45:33',
    'battery':	81,
    'body_temperature':	Decimal(str(32.6)),
    'dashboardMode': 'RR',
    'dateTimeGatewaySent':	'2022-08-12 06:34:53',
    'dateTimeSensor':	'2022-08-12 06:34:22',
    'HR':	66,
    'RR':	21,
    'RR_TD':	Decimal(str(0.04977575)),
    'sensor_onskin_status':	1,
    'skin_temperature':	Decimal(str(30.6)),
    'SpO2':	98,
    'val_sd_signal_w_sqa':	0,
    'accepted_frame_spo2_ratio': Decimal(str(0.45)),
    'sensorID': '80e1261d4f7a'
}

lib_update_spot_cache.update(item)