# services/interval_table_service.py
import re
import time
import threading
from datetime import datetime, timedelta
from typing import Optional, Tuple, Dict, List
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed

from config.settings import (
    DATA_DATABASE, DAILY_INTERVAL_TABLE, DATA_INTERVAL_RECORD_TABLE_LOG,
    NullType, EmptyType, TimeCorrectionType, TimeFillingType,
    ZeroType, NegativeType, HighValueType, ValueDecreaseType
)
from services.base_service import execute_query, get_table_columns, table_has_column
from services.event_logging_service import log_event_to_database, log_interval_data_record
from services.concurrency_manager import table_tracker, processing_manager
from services.progress_tracker import analysis_progress_tracker
from utils.date_utils import parse_date
from services.validation_service import (
    process_null_values_interval, check_and_fix_empty_values_interval,
    check_and_fix_timestamp_corrections_interval, fill_missing_time_intervals_interval,
    check_and_fix_zero_values_interval, check_and_fix_negative_values_interval,
    check_and_fix_high_increase_interval_updated, check_sudden_decrease_interval_updated
)

# Global cancellation set
cancelled_analysis_requests = set()

# Interval table processing lock
interval_table_processing_lock = threading.Lock()
interval_table_currently_processing = False

def get_interval_table_columns(database_name: str, table_name: str) -> List[str]:
    """Get all meter columns from the interval table (excludes timestamp column)"""
    try:
        conn = None
        try:
            from config.db_config import get_connection
            conn = get_connection(database_name)
            cursor = conn.cursor()
           
            # Get all column names
            cursor.execute("""
                SELECT COLUMN_NAME
                FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_NAME = ?
                ORDER BY ORDINAL_POSITION
            """, (table_name,))
           
            results = cursor.fetchall()
            conn.close()
           
            all_columns = [row[0] for row in results]
           
            # Filter out non-meter columns
            meter_columns = [
                col for col in all_columns
                if col.startswith('S1N') and col.endswith('_KWH_VAL0')
            ]
           
            logging.info(f"Found {len(meter_columns)} meter columns in {table_name}")
            return meter_columns
           
        except Exception as e:
            logging.error(f"Error getting columns from {table_name}: {e}")
            return []
        finally:
            if conn:
                conn.close()
    except Exception as e:
        logging.error(f"Error in get_interval_table_columns: {e}")
        return []

def extract_tag_number_from_column(column_name: str) -> int:
    """Extract tag number from column name like S1N119_KWH_VAL0"""
    try:
        # Extract numbers from column name
        numbers = re.findall(r'\d+', column_name)
        if numbers:
            return int(numbers[0])
    except Exception as e:
        logging.error(f"Error extracting tag number from {column_name}: {e}")
    return 0

def validate_and_fix_interval_data(database_name: str, table_name: str, column_name: str,
                                   start_time: Optional[datetime] = None,
                                   end_time: Optional[datetime] = None,
                                   request_id: Optional[str] = None) -> Tuple[int, int]:
    """Comprehensive interval data validation with 50% increase/decrease fixing"""
   
    tag_number = extract_tag_number_from_column(column_name)
    if not tag_number:
        logging.error(f"Cannot extract tag number from column {column_name}")
        return 0, 0
   
    logging.info(f"[{table_name}] Processing column {column_name} (Tag {tag_number})")
   
    total_fixed = 0
    total_logs = 0
   
    try:
        # Check for cancellation
        if request_id and request_id in cancelled_analysis_requests:
            logging.info(f"[{table_name}.{column_name}] Processing cancelled before starting")
            return 0, 0
       
        # Step 1: Process NULL values (Type 1)
        logging.info(f"[{table_name}.{column_name}] Phase 1/9: Processing NULL values (Type 1)...")
        null_fixed, null_logs = process_null_values_interval(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        total_fixed += null_fixed
        total_logs += null_logs
       
        # Check for cancellation
        if request_id and request_id in cancelled_analysis_requests:
            logging.info(f"[{table_name}.{column_name}] Processing cancelled after NULL values")
            return total_fixed, total_logs
       
        # Step 2: Process empty values (Type 3)
        logging.info(f"[{table_name}.{column_name}] Phase 2/9: Processing empty values (Type 3)...")
        empty_fixed, empty_logs = check_and_fix_empty_values_interval(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        total_fixed += empty_fixed
        total_logs += empty_logs
       
        # Step 3: Fix timestamp corrections (Type 4)
        logging.info(f"[{table_name}.{column_name}] Phase 3/9: Fixing timestamp corrections (Type 4)...")
        time_corrections, time_logs = check_and_fix_timestamp_corrections_interval(
            database_name, table_name, tag_number,
            start_time=start_time, end_time=end_time, request_id=request_id
        )
        total_fixed += time_corrections
        total_logs += time_logs
       
        # Step 4: Fill missing time intervals (Type 5) - IMPROVED VERSION
        logging.info(f"[{table_name}.{column_name}] Phase 4/9: Filling missing time intervals (Type 5)...")
        time_filled, time_logs = fill_missing_time_intervals_interval(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        total_fixed += time_filled
        total_logs += time_logs
       
        # Step 5: Fix zero values (Type 6)
        logging.info(f"[{table_name}.{column_name}] Phase 5/9: Fixing zero values (Type 6)...")
        zero_fixed, zero_logs = check_and_fix_zero_values_interval(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        total_fixed += zero_fixed
        total_logs += zero_logs
       
        # Step 6: Fix negative values (Type 9)
        logging.info(f"[{table_name}.{column_name}] Phase 6/9: Fixing negative values (Type 9)...")
        negative_fixed, negative_logs = check_and_fix_negative_values_interval(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        total_fixed += negative_fixed
        total_logs += negative_logs
       
        # Step 7: FIX high increase values (>50% increase) - UPDATED TO FIX
        logging.info(f"[{table_name}.{column_name}] Phase 7/9: Fixing high increase values (>50% increase)...")
        high_increase_fixed, high_increase_logs = check_and_fix_high_increase_interval_updated(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        total_fixed += high_increase_fixed
        total_logs += high_increase_logs
       
        # Step 8: FIX sudden decreases (>50% decrease) - UPDATED TO FIX
        logging.info(f"[{table_name}.{column_name}] Phase 8/9: Fixing sudden decreases (>50% decrease)...")
        sudden_decrease_fixed, sudden_decrease_logs = check_sudden_decrease_interval_updated(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        total_fixed += sudden_decrease_fixed
        total_logs += sudden_decrease_logs
       
        logging.info(f"[{table_name}.{column_name}] ✓ Processing complete: "
                    f"Total fixed: {total_fixed}, Total logs: {total_logs}")
       
        return total_fixed, total_logs
       
    except Exception as e:
        logging.error(f"Error in validate_and_fix_interval_data for {table_name}.{column_name}: {e}")
        return total_fixed, total_logs