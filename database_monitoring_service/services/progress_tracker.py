# services/progress_tracker.py
import threading
from datetime import datetime, timedelta
from typing import Dict, Optional
import logging

class AnalysisProgressTracker:
    def __init__(self):
        self._progress = {}
        self._lock = threading.Lock()

    def start_analysis(self, request_id: str, total_tables: int):
        with self._lock:
            self._progress[request_id] = {
                "total": total_tables,
                "processed": 0,
                "current_table": "",
                "status": "starting",
                "started_at": datetime.now(),
                "last_update": datetime.now(),
                "estimated_completion": None,
                "total_corrections": 0
            }

    def update_progress(self, request_id: str, current_table: str = "", 
                       status: str = "processing", corrections_made: int = 0):
        with self._lock:
            if request_id in self._progress:
                self._progress[request_id]["processed"] += 1
                self._progress[request_id]["current_table"] = current_table
                self._progress[request_id]["status"] = status
                self._progress[request_id]["total_corrections"] += corrections_made
                self._progress[request_id]["last_update"] = datetime.now()

                if self._progress[request_id]["processed"] > 0:
                    elapsed = (datetime.now() - self._progress[request_id]["started_at"]).total_seconds()
                    per_table_time = elapsed / self._progress[request_id]["processed"]
                    remaining_tables = self._progress[request_id]["total"] - self._progress[request_id]["processed"]
                    estimated_seconds = per_table_time * remaining_tables
                    if estimated_seconds > 0:
                        self._progress[request_id]["estimated_completion"] = datetime.now() + timedelta(seconds=estimated_seconds)

    def get_progress(self, request_id: str) -> Optional[Dict]:
        with self._lock:
            return self._progress.get(request_id)

    def complete_analysis(self, request_id: str):
        with self._lock:
            self._progress.pop(request_id, None)

    def is_analysis_active(self, request_id: str) -> bool:
        with self._lock:
            return request_id in self._progress

class TimeIntervalTracker:
    def __init__(self):
        self._processed_intervals = {}
        self._lock = threading.Lock()
       
    def mark_interval_processed(self, table_name: str, column_name: str,
                               start_time: datetime, end_time: datetime):
        key = f"{table_name}_{column_name}_{start_time}_{end_time}"
        with self._lock:
            self._processed_intervals[key] = datetime.now()
           
    def is_interval_processed(self, table_name: str, column_name: str,
                            start_time: datetime, end_time: datetime,
                            time_window_minutes: int = 60) -> bool:
        key = f"{table_name}_{column_name}_{start_time}_{end_time}"
        with self._lock:
            if key in self._processed_intervals:
                last_processed = self._processed_intervals[key]
                time_diff = (datetime.now() - last_processed).total_seconds() / 60
                if time_diff < time_window_minutes:
                    return True
        return False