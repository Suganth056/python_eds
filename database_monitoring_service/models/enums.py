# models/enums.py
from enum import Enum, IntEnum

class LogType(IntEnum):
    NULL = 1
    HIGH_VALUE = 2
    EMPTY = 3
    TIME_CORRECTION = 4
    TIME_FILLING = 5
    ZERO = 6
    VALUE_DECREASE = 7
    NEGATIVE = 9
    MANUAL_EDIT = 100

class ProcessingType(str, Enum):
    CONTINUOUS = "continuous"
    ON_DEMAND = "on_demand"
    INTERVAL_TABLE = "interval_table"

class CorrectionPriority(IntEnum):
    LOW = 1
    HIGH = 2
    CRITICAL = 3