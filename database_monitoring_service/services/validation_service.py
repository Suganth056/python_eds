# services/validation_service.py
import re
import time
from datetime import datetime, timedelta
from typing import Optional, Tuple
import logging
from config.settings import (
    HIGH_INCREASE_THRESHOLD, SUDDEN_DECREASE_THRESHOLD,
    NullType, HighValueType, EmptyType, TimeCorrectionType,
    TimeFillingType, ZeroType, ValueDecreaseType, NegativeType
)
from services.base_service import execute_query, execute_safe_update
from services.event_logging_service import log_event_to_database, log_data_record
from services.concurrency_manager import row_tracker
from utils.date_utils import parse_date
from utils.data_validation import is_float, round_timestamp_to_interval

def validate_and_fix_data(database_name: str, table_name: str, tag_number: int,
                         column_name: str, start_time: Optional[datetime] = None,
                         end_time: Optional[datetime] = None,
                         request_id: Optional[str] = None) -> Tuple[int, int]:
    """
    Comprehensive data validation with ALL NEW correction types.
    Uses simple version of time interval filling.
    """
    # Initialize totals at the VERY BEGINNING
    total_fixed = 0
    total_logs = 0
   
    try:
        # Step 1: Process NULL values (Type 1)
        logging.info(f"[{table_name}] Phase 1/8: Processing NULL values (Type 1)...")
        null_fixed, null_logs = process_null_values(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        total_fixed += null_fixed
        total_logs += null_logs
       
        # Step 2: Process empty values (Type 3)
        logging.info(f"[{table_name}] Phase 2/8: Processing empty values (Type 3)...")
        empty_fixed, empty_logs = check_and_fix_empty_values(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        total_fixed += empty_fixed
        total_logs += empty_logs
       
        # Step 3: Fix timestamp corrections (Type 4)
        logging.info(f"[{table_name}] Phase 3/8: Fixing timestamp corrections (Type 4)...")
        time_corrections, time_logs = check_and_fix_timestamp_corrections(
            database_name, table_name, tag_number,
            start_time=start_time, end_time=end_time, request_id=request_id
        )
        total_fixed += time_corrections
        total_logs += time_logs
       
        # Step 4: Fill missing time intervals (Type 5) - USING SIMPLE VERSION
        logging.info(f"[{table_name}] Phase 4/8: Filling missing time intervals (Type 5)...")
        time_filled, time_logs = fill_missing_time_intervals_simple(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        total_fixed += time_filled
        total_logs += time_logs
       
        # Step 5: Fix zero values (Type 6)
        logging.info(f"[{table_name}] Phase 5/8: Fixing zero values (Type 6)...")
        zero_fixed, zero_logs = check_and_fix_zero_values(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        total_fixed += zero_fixed
        total_logs += zero_logs
       
        # Step 6: LOG high increase values (Type 2) - LOG ONLY, NO FIX
        logging.info(f"[{table_name}] Phase 6/8: Detecting high increase values (Type 2)...")
        # Function returns (detected_count, log_count) - we only care about logs
        _, high_increase_logs = check_and_fix_high_increase(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        # NO fixes for high increases, only logs
        total_logs += high_increase_logs
       
        # Step 7: Check for sudden decreases (Type 7) - LOG ONLY, NO FIX
        logging.info(f"[{table_name}] Phase 7/8: Detecting sudden decreases (Type 7)...")
        # Function returns (fixed_count, log_count) - we only care about logs
        _, sudden_decrease_logs = check_sudden_decrease(
            database_name, table_name, tag_number, column_name,
            start_time, end_time, request_id
        )
        # NO fixes for sudden decreases, only logs
        total_logs += sudden_decrease_logs
       
        logging.info(f"[{table_name}] ✓ Comprehensive validation complete: "
                    f"Total fixed: {total_fixed}, Total logs: {total_logs}")
       
        return total_fixed, total_logs
       
    except Exception as e:
        logging.error(f"Error in validate_and_fix_data for {table_name}: {e}")
        # Return whatever we have so far
        return total_fixed, total_logs

# Include other validation functions (process_null_values, check_and_fix_empty_values, etc.)
# These would be moved from the original file into this service

def process_null_values(database_name: str, table_name: str, tag_number: int,
                       column_name: str, start_time: Optional[datetime] = None,
                       end_time: Optional[datetime] = None,
                       request_id: Optional[str] = None) -> Tuple[int, int]:
    """Process NULL values - Now uses NullType = 1"""
    logging.info(f"[{table_name}] Starting NULL value processing...")
   
    try:
        # Find ALL NULL values in the date range WITH DATE FILTER
        query = f"""
            SELECT
                sequence_number,
                timestamp,
                {column_name}
            FROM {table_name}
            WHERE {column_name} IS NULL
        """

        params = []
        if start_time and end_time:
            query += " AND timestamp BETWEEN ? AND ?"
            params.extend([start_time, end_time])

        query += " ORDER BY timestamp ASC"

        null_rows = execute_query(database_name, query, params)

        if not null_rows:
            logging.info(f"[{table_name}] No NULL values found")
            return 0, 0

        total_nulls = len(null_rows)
        logging.info(f"[{table_name}] Found {total_nulls} NULL values to process")

        null_fixed = 0
        log_entries = 0
        corrected_time = datetime.now()

        # GET LAST NON-NULL VALUE FROM YESTERDAY (or any previous time)
        # This is for when the first data point of today is NULL
        yesterday_fallback_value = None
        yesterday_fallback_time = None
       
        # Calculate yesterday's date range
        if start_time:
            yesterday_start = start_time - timedelta(days=1)
            yesterday_end = start_time - timedelta(seconds=1)
           
            # Query for the last non-null value from yesterday or before
            yesterday_query = f"""
                SELECT TOP 1 timestamp, {column_name}
                FROM {table_name}
                WHERE {column_name} IS NOT NULL
                AND timestamp < ?
                ORDER BY timestamp DESC
            """
           
            yesterday_params = (start_time,)
            yesterday_result = execute_query(database_name, yesterday_query, yesterday_params)
           
            if yesterday_result:
                yesterday_fallback_time, yesterday_value = yesterday_result[0]
                try:
                    yesterday_fallback_value = float(yesterday_value) if yesterday_value is not None else None
                    logging.info(f"[{table_name}] Found yesterday's last value: {yesterday_fallback_value} at {yesterday_fallback_time}")
                except (ValueError, TypeError):
                    yesterday_fallback_value = None

        # Get all non-null values WITH DATE FILTER
        non_null_query = f"""
            SELECT sequence_number, timestamp, {column_name}
            FROM {table_name}
            WHERE {column_name} IS NOT NULL
        """
       
        if start_time and end_time:
            non_null_query += " AND timestamp BETWEEN ? AND ?"
           
        non_null_query += " ORDER BY sequence_number ASC"
       
        all_non_null_rows = execute_query(database_name, non_null_query, params)
       
        # Create lookup dictionaries for faster access
        non_null_by_seq = {}
        for row in all_non_null_rows:
            try:
                seq_num = row[0]
                timestamp = row[1]
                value = float(row[2]) if row[2] is not None else 0.0
                non_null_by_seq[seq_num] = (timestamp, value)
            except (ValueError, TypeError):
                continue
       
        non_null_sequences = sorted(non_null_by_seq.keys())
       
        # Process ALL NULL values
        for idx, null_row in enumerate(null_rows):
            # Check for cancellation
            if request_id and request_id in cancelled_analysis_requests:
                logging.info(f"[{table_name}] NULL processing cancelled by user. Processed {idx}/{total_nulls}, Fixed {null_fixed}")
                return null_fixed, log_entries

            seq_num = null_row[0]
            timestamp = null_row[1]

            try:
                # Try to acquire row lock
                if not row_tracker.acquire_row_lock(database_name, table_name, seq_num):
                    logging.debug(f"Skipping NULL row {seq_num} - locked")
                    continue

                try:
                    # Find previous non-null value more efficiently
                    corrected_val = 0.0
                    from_time_val = timestamp
                    to_time_val = timestamp
                   
                    # Find previous non-null sequence number in TODAY's data
                    prev_seq = None
                    for ns in reversed(non_null_sequences):
                        if ns < seq_num:
                            prev_seq = ns
                            break
                   
                    # Find next non-null sequence number in TODAY's data
                    next_seq = None
                    for ns in non_null_sequences:
                        if ns > seq_num:
                            next_seq = ns
                            break
                   
                    # Determine corrected value
                    if prev_seq is not None:
                        # Found previous non-null value in TODAY's data
                        from_time_val, corrected_val = non_null_by_seq[prev_seq]
                        to_time_val = timestamp
                        logging.debug(f"[{table_name}] Using today's previous value for NULL at {timestamp}: {corrected_val}")
                       
                    elif yesterday_fallback_value is not None:
                        # Use yesterday's last value as fallback
                        corrected_val = yesterday_fallback_value
                        from_time_val = yesterday_fallback_time if yesterday_fallback_time else timestamp
                        to_time_val = timestamp
                        logging.info(f"[{table_name}] Using YESTERDAY'S value for first NULL of day at {timestamp}: {corrected_val}")
                       
                    elif next_seq is not None:
                        # Use next value in TODAY's data
                        from_time_val = timestamp
                        to_time_val, corrected_val = non_null_by_seq[next_seq]
                        logging.debug(f"[{table_name}] Using today's next value for NULL at {timestamp}: {corrected_val}")
                       
                    else:
                        # No values at all - use 0 as last resort
                        corrected_val = 0.0
                        from_time_val = timestamp
                        to_time_val = timestamp
                        logging.info(f"[{table_name}] No reference values found for NULL at {timestamp}, using 0.0")

                    # Perform safe update
                    success = execute_safe_update(
                        database_name=database_name,
                        table_name=table_name,
                        seq_num=seq_num,
                        column_name=column_name,
                        new_value=corrected_val
                    )

                    if success:
                        null_fixed += 1

                        # Log first event
                        if null_fixed == 1:
                            log_event_to_database(
                                tag_number=tag_number,
                                db_name=database_name,
                                table_name=table_name,
                                rows_updated=total_nulls,
                                remark=f"{table_name}: Processing {total_nulls} NULL values",
                                log_type=NullType,
                                request_id=request_id
                            )

                        # Log data record
                        log_data_record(
                            tag_number=tag_number,
                            log_type=NullType,
                            from_time=from_time_val,
                            to_time=to_time_val,
                            corrected_time=corrected_time,
                            actual_value=None,
                            corrected_value=corrected_val,
                            remark=f"NULL → {corrected_val}",
                            request_id=request_id
                        )
                        log_entries += 1

                finally:
                    row_tracker.release_row_lock(database_name, table_name, seq_num)

            except Exception as e:
                logging.error(f"Error fixing NULL in {table_name} row {seq_num}: {e}")
                row_tracker.release_row_lock(database_name, table_name, seq_num)
                continue

        logging.info(f"[{table_name}] ✓ NULL processing complete: Fixed {null_fixed}/{total_nulls} NULL values")
        return null_fixed, log_entries

    except Exception as e:
        logging.error(f"Error processing NULL values in {table_name}: {e}")
        return 0, 0
    