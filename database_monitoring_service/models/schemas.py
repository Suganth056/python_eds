# models/schemas.py
from pydantic import BaseModel
from typing import Optional, List
from datetime import datetime
from enum import Enum

class AnalysisStatus(str, Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

class AnalysisRequest(BaseModel):
    start_date: str
    end_date: str

class AnalysisRequestWithOptions(BaseModel):
    start_date: str
    end_date: str
    include_150_tables: bool = True
    include_interval_table: bool = True

class DatabaseAccessRequest(BaseModel):
    database_name: str
    tag_no: int

class EditCorrectedValueRequest(BaseModel):
    record_id: int
    new_corrected_value: float
    remark: Optional[str] = None

class LogTypeRequest(BaseModel):
    type_number: int
    name: str
    priority: int = 1
    color: Optional[str] = None

class TableProcessingResult(BaseModel):
    table_name: str
    database_name: str
    status: str
    updates: int = 0
    logs_created: int = 0
    has_changes: bool = False
    type: Optional[str] = None
    reason: Optional[str] = None
    error: Optional[str] = None