# services/event_logging_service.py
from datetime import datetime
from typing import Optional
import logging
from config.settings import (
    EVENT_LOG_DATABASE, EVENT_LOG_TABLE, DATA_RECORD_TABLE,
    DATA_INTERVAL_RECORD_TABLE_LOG, PRIORITY_MAP
)
from services.base_service import execute_query
from services.log_type_manager import log_type_manager

def log_event_to_database(tag_number: int, db_name: str, table_name: str,
                         rows_updated: int, remark: str, log_type: int = None,
                         request_id: Optional[str] = None):
    if log_type is None:
        log_type = 1

    try:
        now = datetime.now()
        full_remark = remark[:500]
        if request_id:
            full_remark = f"REQ_ID:{request_id}|{full_remark}"
       
        priority = PRIORITY_MAP.get(log_type, 1)

        execute_query(EVENT_LOG_DATABASE, f"""
            INSERT INTO {EVENT_LOG_TABLE}
            (MDMLogDate, MDMLogTagNo, MDMLogType,
             MDMLogStDate, MDMLogEndDate, Remark)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (now, tag_number, log_type, now, now, full_remark), commit=True)

        type_name = log_type_manager.get_type_name(log_type)
        logging.info(f"EVENT LOG [{request_id or 'continuous'}]: Tag {tag_number} | {type_name} | Priority {priority} | {remark} | Rows: {rows_updated}")

    except Exception as e:
        logging.error(f"Error logging event: {e}")

def log_data_record(tag_number: int, log_type: int, from_time: datetime,
                   to_time: datetime, corrected_time: datetime,
                   actual_value: Optional[float], corrected_value: Optional[float],
                   remark: str, request_id: Optional[str] = None):
    try:
        full_remark = remark[:200]
        if request_id:
            full_remark = f"REQ_ID:{request_id}|{full_remark}"
       
        priority = PRIORITY_MAP.get(log_type, 1)
       
        execute_query(EVENT_LOG_DATABASE, f"""
            INSERT INTO {DATA_RECORD_TABLE}
            (MDMLogTagNo, MDMLogType, Priority, MDMRecFromTime, MDMLogToTime,
             MDMLogCorrectedTime, MDMActualValue, MDMCorrectedValue, Remark)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            tag_number, log_type, priority, from_time, to_time,
            corrected_time,
            actual_value if actual_value is not None else None,
            corrected_value if corrected_value is not None else None,
            full_remark
        ), commit=True)
       
        type_name = log_type_manager.get_type_name(log_type)
        logging.info(f"DATA RECORD [{request_id or 'continuous'}]: Tag {tag_number} | {type_name} | "
                    f"From {from_time} | To {to_time} | "
                    f"Actual: {actual_value} | Corrected: {corrected_value}")
       
    except Exception as e:
        logging.error(f"Error logging data record: {e}")

def log_interval_data_record(tag_number: int, log_type: int, from_time: datetime,
                           to_time: datetime, corrected_time: datetime,
                           actual_value: Optional[float], corrected_value: Optional[float],
                           remark: str, request_id: Optional[str] = None):
    """Log corrections for interval table to separate log table"""
    try:
        full_remark = remark[:200]
        if request_id:
            full_remark = f"REQ_ID:{request_id}|{full_remark}"
       
        priority = PRIORITY_MAP.get(log_type, 1)
       
        execute_query(EVENT_LOG_DATABASE, f"""
            INSERT INTO {DATA_INTERVAL_RECORD_TABLE_LOG}
            (MDMLogTagNo, MDMLogType, Priority, MDMRecFromTime, MDMLogToTime,
             MDMLogCorrectedTime, MDMActualValue, MDMCorrectedValue, Remark)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            tag_number, log_type, priority, from_time, to_time,
            corrected_time,
            actual_value if actual_value is not None else None,
            corrected_value if corrected_value is not None else None,
            full_remark
        ), commit=True)
       
        type_name = log_type_manager.get_type_name(log_type)
        logging.info(f"INTERVAL DATA RECORD [{request_id or 'continuous'}]: Tag {tag_number} | {type_name} | "
                    f"From {from_time} | To {to_time} | "
                    f"Actual: {actual_value} | Corrected: {corrected_value}")
       
    except Exception as e:
        logging.error(f"Error logging interval data record: {e}")