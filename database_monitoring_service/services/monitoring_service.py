# services/monitoring_service.py
import time
import threading
from datetime import datetime, timedelta
from typing import List, Tuple, Dict
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed

from config.settings import (
    DATABASES, COLUMN_SUFFIX, SCAN_DURATION_MINUTES, SCAN_INTERVAL_MINUTES,
    INTERVAL_TABLE_SCAN_DURATION_MINUTES, INTERVAL_TABLE_SCAN_INTERVAL_MINUTES,
    DATA_DATABASE, DAILY_INTERVAL_TABLE
)
from services.base_service import get_tables_from_database, table_has_column
from services.validation_service import validate_and_fix_data
from services.interval_table_service import (
    process_interval_table_today_only, process_interval_table_on_demand,
    validate_and_fix_interval_data, get_interval_table_columns
)
from services.concurrency_manager import (
    table_tracker, processing_manager, row_tracker
)
from utils.database_utils import extract_tag_number

# Global variables
running = True
is_scan_active = False

def get_all_table_tasks() -> List[Tuple[str, str]]:
    tasks = []
    for db in DATABASES:
        try:
            tables = get_tables_from_database(db)
            for tbl in tables:
                col = f"{tbl}{COLUMN_SUFFIX}"
                if table_has_column(db, tbl, col):
                    tasks.append((db, tbl))
        except Exception as e:
            logging.error(f"Error processing database {db}: {e}")
            continue
    return tasks

def process_table_today_only(database_name: str, table_name: str,
                           is_on_demand: bool = False,
                           request_id: Optional[str] = None) -> Dict:
    """
    Process a table for TODAY'S DATA ONLY.
    Used for continuous monitoring.
    """
    # Check if we can process this table
    can_process, reason = processing_manager.can_process_table(table_name, is_on_demand)
    if not can_process:
        return {
            "table_name": table_name,
            "database_name": database_name,
            "status": "skipped",
            "reason": reason,
            "updates": 0,
            "logs_created": 0,
            "has_changes": False
        }
   
    # Check if table is already being processed at table level
    if not table_tracker.start_processing(table_name):
        return {
            "table_name": table_name,
            "database_name": database_name,
            "status": "skipped",
            "reason": "already being processed",
            "updates": 0,
            "logs_created": 0,
            "has_changes": False
        }
   
    try:
        # Update progress if on-demand
        if is_on_demand and request_id:
            if request_id in cancelled_analysis_requests:
                logging.info(f"Today-only processing for {table_name} cancelled for request [{request_id}].")
                return {
                    "table_name": table_name, "database_name": database_name,
                    "status": "cancelled", "reason": "Analysis was cancelled",
                    "updates": 0, "logs_created": 0, "has_changes": False
                }
            analysis_progress_tracker.update_progress(request_id, f"Processing {table_name}", "processing")
       
        tag_number = extract_tag_number(table_name)
        column_name = f"{table_name}{COLUMN_SUFFIX}"
       
        # TODAY'S DATE RANGE ONLY
        today_start = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        today_end = datetime.now()
       
        # DEBUG: Log the actual date range being used
        logging.info(f"[{table_name}] Continuous scanning: TODAY ONLY ({today_start.date()})")
        logging.info(f"[{table_name}] Date range: {today_start} to {today_end}")
       
        # Run comprehensive validation for TODAY only
        total_fixed, total_logs = validate_and_fix_data(
            database_name, table_name, tag_number, column_name,
            today_start, today_end, request_id
        )
       
        # Check for cancellation after validation
        if request_id and request_id in cancelled_analysis_requests:
            logging.info(f"Today-only processing for {table_name} cancelled after validation for request [{request_id}].")
            return {
                "table_name": table_name, "database_name": database_name,
                "status": "cancelled", "reason": "Analysis was cancelled",
                "updates": 0, "logs_created": 0, "has_changes": False
            }
       
        # Update progress with corrections count
        if is_on_demand and request_id:
            analysis_progress_tracker.update_progress(request_id, f"Completed {table_name}", "processing", total_logs)
       
        return {
            "table_name": table_name,
            "database_name": database_name,
            "status": "completed",
            "updates": total_fixed,
            "logs_created": total_logs,
            "has_changes": total_fixed > 0
        }
       
    except Exception as e:
        logging.error(f"Error in today-only processing table {table_name}: {e}")
        return {
            "table_name": table_name,
            "database_name": database_name,
            "status": "error",
            "error": str(e),
            "updates": 0,
            "logs_created": 0,
            "has_changes": False
        }
    finally:
        table_tracker.finish_processing(table_name)
        # Unregister from on-demand processing if this was an on-demand request
        if is_on_demand:
            processing_manager.unregister_on_demand_table(table_name)

def continuous_monitoring(scan_duration_minutes: int, interval_minutes: int):
    """Continuous monitoring - KEEP SCANNING TABLES FOR FULL SCAN DURATION"""
    global running, is_scan_active
   
    cycle_count = 0
   
    while running:
        cycle_count += 1
        cycle_start_time = datetime.now()
        is_scan_active = True
       
        logging.info("=" * 60)
        logging.info(f"Starting Continuous Scan Cycle #{cycle_count}")
        logging.info(f"Cycle start time: {cycle_start_time.strftime('%Y-%m-%d %H:%M:%S')}")
        logging.info(f"Will CONTINUOUSLY SCAN tables for {scan_duration_minutes} minutes")
        logging.info(f"Will then wait/idle for {interval_minutes} minutes")
        logging.info("=" * 60)
       
        try:
            # Check if on-demand analysis is active
            if processing_manager.should_continuous_wait():
                logging.info("On-demand analysis is active. Continuous scanning will wait.")
                while processing_manager.should_continuous_wait() and running:
                    time.sleep(10)
               
                if not running:
                    break
           
            # Get all tables to scan
            all_tables = get_all_table_tasks()
           
            if not all_tables:
                logging.error("No tables found to monitor!")
                # Still wait for scan duration
                scan_target_end = cycle_start_time + timedelta(minutes=scan_duration_minutes)
                while datetime.now() < scan_target_end and running:
                    time.sleep(10)
                continue
           
            total_tables = len(all_tables)
            logging.info(f"Found {total_tables} tables. Will continuously scan them for {scan_duration_minutes} minutes.")
           
            # Calculate when scan phase should end
            scan_target_end = cycle_start_time + timedelta(minutes=scan_duration_minutes)
           
            # Track statistics
            total_scans = 0
            total_updates = 0
            total_corrections = 0
            tables_processed_count = {}  # Track how many times each table was processed
           
            # CONTINUOUS SCANNING LOOP - for full scan duration
            while running and datetime.now() < scan_target_end:
                time_remaining = (scan_target_end - datetime.now()).total_seconds()
                logging.info(f"Continuous scanning... {time_remaining/60:.1f} minutes remaining in scan phase")
               
                # Process ALL tables in this iteration
                tables_scanned_this_iteration = 0
                updates_this_iteration = 0
                corrections_this_iteration = 0
               
                # Process in parallel batches
                batch_size = min(10, total_tables)
                for i in range(0, total_tables, batch_size):
                    batch = all_tables[i:i + batch_size]
                   
                    with ThreadPoolExecutor(max_workers=len(batch)) as executor:
                        future_to_table = {}
                       
                        for db, table in batch:
                            # Skip if on-demand is processing this table
                            with processing_manager._lock:
                                if table in processing_manager._on_demand_tables:
                                    continue
                           
                            # Track processing count
                            if table not in tables_processed_count:
                                tables_processed_count[table] = 0
                           
                            future = executor.submit(
                                process_table_today_only,
                                db, table, False, None
                            )
                            future_to_table[future] = (db, table)
                       
                        # Process batch results
                        for future in as_completed(future_to_table):
                            try:
                                result = future.result(timeout=300)
                                db, table = future_to_table[future]
                               
                                if result and result.get('status') == 'completed':
                                    tables_scanned_this_iteration += 1
                                    tables_processed_count[table] = tables_processed_count.get(table, 0) + 1
                                    total_scans += 1
                                   
                                    if result.get('has_changes', False):
                                        updates_this_iteration += 1
                                        corrections = result.get('updates', 0)
                                        corrections_this_iteration += corrections
                                        total_updates += 1
                                        total_corrections += corrections
                               
                            except Exception as e:
                                # Log error but continue scanning
                                logging.debug(f"Error processing table: {e}")
                                continue
               
                # Log progress for this iteration
                logging.info(f"Iteration complete: Scanned {tables_scanned_this_iteration} tables, "
                           f"Updates: {updates_this_iteration}, Corrections: {corrections_this_iteration}")
               
                total_scans += tables_scanned_this_iteration
                total_updates += updates_this_iteration
                total_corrections += corrections_this_iteration
               
                # Check if scan phase is over
                if datetime.now() >= scan_target_end:
                    break
               
                # Brief pause before next iteration
                pause_seconds = 2
                logging.debug(f"Brief pause ({pause_seconds}s) before next scan iteration...")
                for _ in range(pause_seconds):
                    if not running or datetime.now() >= scan_target_end:
                        break
                    time.sleep(1)
           
            # SCAN PHASE COMPLETE
            is_scan_active = False
            scan_actual_duration = (datetime.now() - cycle_start_time).total_seconds()
           
            # Log scan phase results
            logging.info("=" * 60)
            logging.info(f"SCAN PHASE #{cycle_count} COMPLETE")
            logging.info(f"Target scan duration: {scan_duration_minutes} minutes")
            logging.info(f"Actual scan duration: {scan_actual_duration/60:.1f} minutes")
            logging.info(f"Total table scans performed: {total_scans}")
           
            # Calculate average scans per table
            if tables_processed_count:
                avg_scans_per_table = sum(tables_processed_count.values()) / len(tables_processed_count)
                max_scans = max(tables_processed_count.values()) if tables_processed_count else 0
                min_scans = min(tables_processed_count.values()) if tables_processed_count else 0
                logging.info(f"Average scans per table: {avg_scans_per_table:.1f}")
                logging.info(f"Most scanned table: {max_scans} times")
                logging.info(f"Least scanned table: {min_scans} times")
           
            logging.info(f"Tables with updates: {total_updates}")
            logging.info(f"Total corrections made: {total_corrections}")
            logging.info("=" * 60)
           
            # INTERVAL/WAIT PHASE
            interval_start = datetime.now()
            interval_target_end = interval_start + timedelta(minutes=interval_minutes)
           
            logging.info(f"Starting {interval_minutes}-minute interval/wait phase...")
            logging.info(f"Will resume scanning at: {interval_target_end.strftime('%H:%M:%S')}")
           
            while running and datetime.now() < interval_target_end:
                time_remaining = (interval_target_end - datetime.now()).total_seconds()
               
                # Sleep in chunks, checking for on-demand analysis
                sleep_chunk = min(30, time_remaining)
                if sleep_chunk > 0:
                    for _ in range(int(sleep_chunk)):
                        if not running:
                            break
                       
                        # Check if on-demand started
                        if processing_manager.should_continuous_wait():
                            logging.info("On-demand analysis started during interval. Extending interval.")
                            while processing_manager.should_continuous_wait() and running:
                                time.sleep(10)
                           
                            if not running:
                                break
                           
                            # Recalculate remaining time
                            interval_target_end = datetime.now() + timedelta(seconds=time_remaining)
                            logging.info(f"Interval extended. New end time: {interval_target_end.strftime('%H:%M:%S')}")
                       
                        time.sleep(1)
               
                # Log progress every minute
                if int(time.time()) % 60 == 0 and time_remaining > 60:
                    logging.info(f"Interval phase: {time_remaining/60:.1f} minutes remaining...")
           
            # Interval phase complete
            interval_actual_duration = (datetime.now() - interval_start).total_seconds()
            logging.info(f"Interval phase complete: {interval_actual_duration/60:.1f} minutes")
           
        except Exception as e:
            logging.error(f"Error in continuous scan cycle #{cycle_count}: {e}")
            is_scan_active = False
            if running:
                time.sleep(interval_minutes * 60)