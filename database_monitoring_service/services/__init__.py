# services/__init__.py
from .concurrency_manager import (
    RowProcessingTracker, TableProcessingTracker, ProcessingManager
)
from .progress_tracker import AnalysisProgressTracker, TimeIntervalTracker
from .log_type_manager import LogTypeManager
from .event_logging_service import (
    log_event_to_database, log_data_record, log_interval_data_record
)
from .validation_service import validate_and_fix_data
from .interval_table_service import (
    process_interval_table_today_only, process_interval_table_on_demand,
    validate_and_fix_interval_data
)
from .monitoring_service import (
    continuous_monitoring, continuous_monitoring_interval_table,
    get_all_table_tasks, process_table_today_only
)

# Global instances
row_tracker = RowProcessingTracker()
table_tracker = TableProcessingTracker()
processing_manager = ProcessingManager()
analysis_progress_tracker = AnalysisProgressTracker()
interval_tracker = TimeIntervalTracker()
log_type_manager = LogTypeManager()

# Global state
running = True
is_scan_active = False
cancelled_analysis_requests = set()
interval_table_currently_processing = False