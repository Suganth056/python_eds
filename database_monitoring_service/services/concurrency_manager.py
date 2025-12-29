# services/concurrency_manager.py
import threading
import time
from typing import Set, Tuple, Dict, Optional
import logging

class RowProcessingTracker:
    def __init__(self):
        self._processing_rows = {}
        self._lock = threading.Lock()
        self._cleanup_interval = 300
        self._last_cleanup = time.time()

    def _generate_key(self, db_name: str, table_name: str, seq_num: int) -> str:
        return f"{db_name}_{table_name}_{seq_num}"

    def acquire_row_lock(self, db_name: str, table_name: str, seq_num: int,
                        timeout_seconds: int = 30) -> bool:
        key = self._generate_key(db_name, table_name, seq_num)
        current_time = time.time()

        with self._lock:
            if current_time - self._last_cleanup > self._cleanup_interval:
                self._cleanup_old_entries()
                self._last_cleanup = current_time

            if key in self._processing_rows:
                lock_time = self._processing_rows[key]
                if current_time - lock_time > timeout_seconds:
                    logging.warning(f"Stale lock detected for {key}, cleaning up")
                    self._processing_rows[key] = current_time
                    return True
                return False

            self._processing_rows[key] = current_time
            return True

    def release_row_lock(self, db_name: str, table_name: str, seq_num: int):
        key = self._generate_key(db_name, table_name, seq_num)
        with self._lock:
            self._processing_rows.pop(key, None)

    def _cleanup_old_entries(self, max_age_seconds: int = 300):
        current_time = time.time()
        stale_keys = []
        for key, lock_time in self._processing_rows.items():
            if current_time - lock_time > max_age_seconds:
                stale_keys.append(key)
        for key in stale_keys:
            del self._processing_rows[key]

class TableProcessingTracker:
    def __init__(self):
        self._processing = set()
        self._lock = threading.Lock()

    def start_processing(self, table_name: str) -> bool:
        with self._lock:
            if table_name in self._processing:
                return False
            self._processing.add(table_name)
            return True

    def finish_processing(self, table_name: str):
        with self._lock:
            self._processing.discard(table_name)

    def is_processing(self, table_name: str) -> bool:
        with self._lock:
            return table_name in self._processing

class ProcessingManager:
    def __init__(self):
        self._on_demand_active = False
        self._on_demand_tables = set()
        self._continuous_should_wait = False
        self._lock = threading.Lock()

    def start_on_demand(self):
        with self._lock:
            self._on_demand_active = True
            self._continuous_should_wait = True
            logging.info("On-demand analysis started. Continuous scanning will wait if it's currently scanning.")

    def end_on_demand(self):
        with self._lock:
            self._on_demand_active = False
            self._continuous_should_wait = False
            self._on_demand_tables.clear()
            logging.info("On-demand analysis completed. Continuous scanning can resume normal operation.")

    def should_continuous_wait(self) -> bool:
        with self._lock:
            return self._continuous_should_wait and self._on_demand_active

    def register_on_demand_table(self, table_name: str):
        with self._lock:
            self._on_demand_tables.add(table_name)

    def unregister_on_demand_table(self, table_name: str):
        with self._lock:
            self._on_demand_tables.discard(table_name)

    def can_process_table(self, table_name: str, is_on_demand: bool) -> Tuple[bool, str]:
        with self._lock:
            if is_on_demand:
                self._on_demand_tables.add(table_name)
                return True, "on-demand"

            if table_name in self._on_demand_tables:
                return False, "table being processed by on-demand analysis"

            return True, "continuous"



# ... after all the class definitions

# ⭐⭐⭐ MISSING LINES ⭐⭐⭐
# These lines create the actual instances that get imported

row_tracker = RowProcessingTracker()
table_tracker = TableProcessingTracker()
processing_manager = ProcessingManager()