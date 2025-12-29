# config/settings.py
import os
from typing import List

# Database Configuration
SERVER_NAME = "INFOEDS2\\SQL2016"

# Database Names
DATABASES = [
    "DTVS_HISTORY1", "DTVS_HISTORY2", "DTVS_HISTORY3", 
    "DTVS_HISTORY4", "DTVS_HISTORY5", "DTVS_HISTORY6",
    "DTVS_HISTORY7", "DTVS_HISTORY8", "DTVS_HISTORY9"
]

EVENT_LOG_DATABASE = "DTVS_DATA_LOG"
DATA_DATABASE = "DTVS_DATA"
METER_DATABASE = "DTVS_METER_DATA"

# Table Names
EVENT_LOG_TABLE = "EventLog"
DATA_RECORD_TABLE = "DataRecord"
METER_TABLE = "MeterData"
DAILY_INTERVAL_TABLE = "DailyIntervalData"
DATA_INTERVAL_RECORD_TABLE_LOG = "DataIntervalRecordLog"

# Column Configuration
COLUMN_SUFFIX = "_KWH_VAL0"

# Monitoring Settings
SCAN_DURATION_MINUTES = 60  # Scan for 1 hour
SCAN_INTERVAL_MINUTES = 60  # Rest for 1 hour
INTERVAL_TABLE_SCAN_DURATION_MINUTES = 60
INTERVAL_TABLE_SCAN_INTERVAL_MINUTES = 60

# Validation Thresholds
HIGH_INCREASE_THRESHOLD = 500
SUDDEN_DECREASE_THRESHOLD = 100
ALLOWED_SMALL_DECREASE = 10
TIME_FILLING_LIMIT_HOURS = 24

# Log Types (Constants)
NullType = 1
HighValueType = 2
EmptyType = 3
TimeCorrectionType = 4
TimeFillingType = 5
ZeroType = 6
ValueDecreaseType = 7
NegativeType = 9
MANUAL_EDIT_TYPE = 100

# Priority Mapping
PRIORITY_MAP = {
    NullType: 1,
    HighValueType: 2,
    EmptyType: 1,
    TimeCorrectionType: 1,
    TimeFillingType: 1,
    ZeroType: 1,
    ValueDecreaseType: 2,
    NegativeType: 1,
    MANUAL_EDIT_TYPE: 1
}