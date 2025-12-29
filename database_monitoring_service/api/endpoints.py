# api/endpoints.py
import uuid
import threading
import calendar
import hashlib
from datetime import datetime, date, timedelta
from typing import Optional, Dict, List, Tuple
import logging

from fastapi import FastAPI, BackgroundTasks, HTTPException, Query, APIRouter
from fastapi.responses import JSONResponse
import pyodbc

from config.settings import (
    SERVER_NAME, EVENT_LOG_DATABASE, DATA_RECORD_TABLE, EVENT_LOG_TABLE,
    METER_DATABASE, METER_TABLE, DATA_INTERVAL_RECORD_TABLE_LOG,
    NullType, HighValueType, ValueDecreaseType, MANUAL_EDIT_TYPE
)
from models.schemas import (
    AnalysisRequest, AnalysisRequestWithOptions, DatabaseAccessRequest,
    EditCorrectedValueRequest, LogTypeRequest, AnalysisStatus
)
from models.enums import LogType
from services.monitoring_service import (
    perform_on_demand_analysis, perform_on_demand_analysis_with_interval,
    running, is_scan_active, cancelled_analysis_requests,
    get_all_table_tasks
)
from services.concurrency_manager import processing_manager
from services.progress_tracker import analysis_progress_tracker
from services.log_type_manager import log_type_manager
from services.event_logging_service import log_event_to_database, log_data_record
from utils.database_utils import get_connection, execute_query, extract_tag_number
from utils.date_utils import parse_date
from config.db_config import get_connection as get_db_connection

# Create router
router = APIRouter()

# Global state
analysis_requests: Dict[str, Dict] = {}
analysis_lock = threading.Lock()

@router.get("/")
async def root():
    try:
        all_tables = get_all_table_tasks()
       
        # Get all log types dynamically
        log_types_info = {}
        for type_num in log_type_manager.get_all_types():
            log_types_info[type_num] = {
                "name": log_type_manager.get_type_name(type_num),
                "priority": log_type_manager.type_info.get(type_num, {}).get("priority", 1),
                "color": log_type_manager.get_type_color(type_num)
            }
       
        return {
            "status": "running",
            "service": "Database Monitoring Service",
            "monitoring_active": running,
            "continuous_scan_active": is_scan_active,
            "on_demand_active": processing_manager._on_demand_active,
            "tables_count": len(all_tables),
            "log_types": log_types_info,
            "total_log_types": len(log_types_info),
            "timestamp": datetime.now().isoformat()
        }
    except Exception as e:
        logging.error(f"Error in root endpoint: {e}")
        return {
            "status": "running",
            "service": "Database Monitoring Service",
            "error": str(e),
            "timestamp": datetime.now().isoformat()
        }

@router.post("/analyze-with-options")
async def start_analysis_with_options(request: AnalysisRequestWithOptions, background_tasks: BackgroundTasks):
    try:
        start_dt = parse_date(request.start_date)
        end_dt = parse_date(request.end_date)

        if start_dt >= end_dt:
            raise HTTPException(status_code=400, detail="Start date must be before end date")

        if end_dt > datetime.now() + timedelta(minutes=1):
            raise HTTPException(status_code=400, detail="End date cannot be in the future")

        logging.info(f"Analysis request received: {start_dt} to {end_dt}")
        logging.info(f"Include 150 tables: {request.include_150_tables}")
        logging.info(f"Include interval table: {request.include_interval_table}")

    except ValueError as e:
        raise HTTPException(status_code=400, detail=f"Invalid date format: {str(e)}. Use ISO format (YYYY-MM-DDTHH:MM:SS)")

    if processing_manager._on_demand_active:
        raise HTTPException(status_code=429, detail="Another on-demand analysis is already in progress")

    request_id = str(uuid.uuid4())

    with analysis_lock:
        analysis_requests[request_id] = {
            "status": AnalysisStatus.PENDING,
            "start_date": request.start_date,
            "end_date": request.end_date,
            "parsed_start_date": start_dt.isoformat(),
            "parsed_end_date": end_dt.isoformat(),
            "include_150_tables": request.include_150_tables,
            "include_interval_table": request.include_interval_table,
            "created_at": datetime.now(),
            "started_at": None,
            "completed_at": None,
            "results": None,
            "summary": None,
            "tables_processed": None,
            "updated_tables": None,
            "message": None
        }

    background_tasks.add_task(perform_on_demand_analysis_with_interval,
                             request.start_date, request.end_date, request_id,
                             request.include_150_tables, request.include_interval_table)

    return {
        "status": "queued",
        "request_id": request_id,
        "message": "Analysis request queued. Use /analysis-status/{request_id} to check progress.",
        "progress_endpoint": f"/analysis-progress/{request_id}",
        "parsed_dates": {
            "start": start_dt.isoformat(),
            "end": end_dt.isoformat()
        },
        "options": {
            "include_150_tables": request.include_150_tables,
            "include_interval_table": request.include_interval_table
        }
    }

@router.get("/analysis-progress/{request_id}")
async def get_analysis_progress(request_id: str):
    progress = analysis_progress_tracker.get_progress(request_id)

    if not progress:
        with analysis_lock:
            request_data = analysis_requests.get(request_id)

        if not request_data:
            raise HTTPException(status_code=404, detail="Request not found")

        if request_data["status"] in [AnalysisStatus.COMPLETED, AnalysisStatus.FAILED, AnalysisStatus.CANCELLED]:
            return {
                "request_id": request_id,
                "status": request_data["status"],
                "message": request_data.get("message", "Analysis completed/failed/cancelled."),
                "percentage": 100 if request_data["status"] == AnalysisStatus.COMPLETED else 0,
                "processed": 0, "total": 0, "current_table": "", "total_corrections": 0,
                "estimated_remaining_seconds": 0,
                "started_at": request_data.get("started_at", datetime.now()).isoformat(),
                "last_update": request_data.get("completed_at", datetime.now()).isoformat(),
            }
       
        if request_data["status"] == AnalysisStatus.PENDING:
            return {
                "request_id": request_id,
                "status": "pending",
                "message": "Analysis is queued and will start soon"
            }

        return {
            "request_id": request_id,
            "status": "unknown",
            "message": "No progress information available"
        }

    percentage = 0
    if progress["total"] > 0:
        percentage = int((progress["processed"] / progress["total"]) * 100)

    estimated_remaining = None
    if progress.get("estimated_completion"):
        remaining_seconds = (progress["estimated_completion"] - datetime.now()).total_seconds()
        estimated_remaining = max(0, int(remaining_seconds))

    return {
        "request_id": request_id,
        "status": progress["status"],
        "percentage": percentage,
        "processed": progress["processed"],
        "total": progress["total"],
        "current_table": progress["current_table"],
        "total_corrections": progress.get("total_corrections", 0),
        "estimated_remaining_seconds": estimated_remaining,
        "started_at": progress["started_at"].isoformat(),
        "last_update": progress["last_update"].isoformat()
    }

@router.post("/analyze")
async def start_analysis(request: AnalysisRequest, background_tasks: BackgroundTasks):
    try:
        start_dt = parse_date(request.start_date)
        end_dt = parse_date(request.end_date)

        if start_dt >= end_dt:
            raise HTTPException(status_code=400, detail="Start date must be before end date")

        if end_dt > datetime.now() + timedelta(minutes=1):
            raise HTTPException(status_code=400, detail="End date cannot be in the future")

        logging.info(f"Analysis request received: {start_dt} to {end_dt}")

    except ValueError as e:
        raise HTTPException(status_code=400, detail=f"Invalid date format: {str(e)}. Use ISO format (YYYY-MM-DDTHH:MM:SS)")

    if processing_manager._on_demand_active:
        raise HTTPException(status_code=429, detail="Another on-demand analysis is already in progress")

    request_id = str(uuid.uuid4())

    with analysis_lock:
        analysis_requests[request_id] = {
            "status": AnalysisStatus.PENDING,
            "start_date": request.start_date,
            "end_date": request.end_date,
            "parsed_start_date": start_dt.isoformat(),
            "parsed_end_date": end_dt.isoformat(),
            "created_at": datetime.now(),
            "started_at": None,
            "completed_at": None,
            "results": None,
            "summary": None,
            "tables_processed": None,
            "updated_tables": None,
            "message": None
        }

    background_tasks.add_task(perform_on_demand_analysis,
                             request.start_date, request.end_date, request_id)

    return {
        "status": "queued",
        "request_id": request_id,
        "message": "Analysis request queued. Use /analysis-status/{request_id} to check progress.",
        "progress_endpoint": f"/analysis-progress/{request_id}",
        "parsed_dates": {
            "start": start_dt.isoformat(),
            "end": end_dt.isoformat()
        }
    }

@router.get("/analysis-status/{request_id}")
async def get_analysis_status(request_id: str):
    with analysis_lock:
        request_data = analysis_requests.get(request_id)

    if not request_data:
        raise HTTPException(status_code=404, detail="Request not found")

    response = {
        "request_id": request_id,
        "status": request_data["status"],
        "start_date": request_data["start_date"],
        "end_date": request_data["end_date"],
        "parsed_start_date": request_data.get("parsed_start_date"),
        "parsed_end_date": request_data.get("parsed_end_date"),
        "created_at": request_data["created_at"].isoformat(),
    }

    if request_data["started_at"]:
        response["started_at"] = request_data["started_at"].isoformat()

    if request_data["status"] == AnalysisStatus.COMPLETED:
        response["completed_at"] = request_data["completed_at"].isoformat()
        response["summary"] = request_data["summary"]
        if request_data["updated_tables"]:
            response["updated_tables"] = request_data["updated_tables"]
        response["record_count"] = len(request_data["results"]) if request_data["results"] else 0
        response["message"] = request_data.get("message", "Analysis completed successfully.")

    if request_data["status"] in [AnalysisStatus.FAILED, AnalysisStatus.CANCELLED]:
        response["message"] = request_data["message"]

    return response

@router.get("/get-analysis-results/{request_id}")
async def get_analysis_results(request_id: str):
    with analysis_lock:
        request_data = analysis_requests.get(request_id)

    if not request_data:
        raise HTTPException(status_code=404, detail="Request not found")

    if request_data["status"] != AnalysisStatus.COMPLETED:
        raise HTTPException(status_code=400, detail="Analysis not completed yet")

    corrections_data = request_data.get("results", [])

    if not corrections_data:
        return {
            "status": "success",
            "count": 0,
            "data": [],
            "summary": request_data.get("summary", {}),
            "updated_tables": request_data.get("updated_tables", []),
            "message": "No corrections were made during this analysis - all data was already correct!"
        }

    return {
        "status": "success",
        "count": len(corrections_data),
        "data": corrections_data,
        "summary": request_data.get("summary", {}),
        "updated_tables": request_data.get("updated_tables", [])
    }

@router.post("/cancel-analysis/{request_id}")
async def cancel_analysis(request_id: str):
    with analysis_lock:
        if request_id not in analysis_requests:
            raise HTTPException(status_code=404, detail="Analysis request not found")

        current_status = analysis_requests[request_id]["status"]

        if current_status in [AnalysisStatus.COMPLETED, AnalysisStatus.FAILED, AnalysisStatus.CANCELLED]:
            return JSONResponse(status_code=200, content={"status": "info", "message": f"Analysis already {current_status}, cannot cancel."})

        analysis_requests[request_id]["status"] = AnalysisStatus.CANCELLED
        analysis_requests[request_id]["message"] = "Analysis cancelled by user."
        analysis_requests[request_id]["completed_at"] = datetime.now()

    cancelled_analysis_requests.add(request_id)
    analysis_progress_tracker.update_progress(request_id, "Cancellation requested", "cancelled")
    logging.info(f"Cancellation requested for analysis [{request_id}]")
    return JSONResponse(status_code=200, content={"status": "success", "message": f"Analysis [{request_id}] cancellation requested."})

@router.get("/get-corrections")
async def get_corrections():
    conn = None
   
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        today = date.today()
       
        # Get all log types that exist in today's data
        type_query = f"""
        SELECT DISTINCT MDMLogType
        FROM {DATA_RECORD_TABLE}
        WHERE CAST(MDMLogCorrectedTime AS DATE) = ?
        ORDER BY MDMLogType
        """
        cursor.execute(type_query, (today,))
        existing_types = [row[0] for row in cursor.fetchall()]
       
        # If no types today, get all known types
        if not existing_types:
            existing_types = log_type_manager.get_all_types()
       
        # Build dynamic query
        case_statements = []
        for type_num in existing_types:
            case_statements.append(
                f"SUM(CASE WHEN MDMLogType = {type_num} THEN 1 ELSE 0 END) as type_{type_num}"
            )
       
        if case_statements:
            case_clause = ", " + ", ".join(case_statements)
            select_clause = f"MDMLogType, COUNT(*) AS Count{case_clause}"
        else:
            select_clause = "MDMLogType, COUNT(*) AS Count"
       
        query_today = f"""
        SELECT {select_clause}
        FROM {DATA_RECORD_TABLE}
        WHERE CAST(MDMLogCorrectedTime AS DATE) = ?
        GROUP BY MDMLogType
        ORDER BY MDMLogType
        """
       
        cursor.execute(query_today, (today,))
        rows = cursor.fetchall()
       
        # Process results
        corrections_by_type = []
        total_corrections = 0
       
        for row in rows:
            type_num = row[0]
            count = row[1]
            total_corrections += count
           
            type_info = {
                "type": log_type_manager.get_type_name(type_num),
                "count": count,
                "color": log_type_manager.get_type_color(type_num),
                "MDMLogType": type_num
            }
           
            # Add per-type counts if available
            for i, type_num2 in enumerate(existing_types, start=2):
                if i < len(row):
                    type_info[f"type_{type_num2}"] = row[i]
           
            corrections_by_type.append(type_info)
       
        # Calculate percentages
        for correction in corrections_by_type:
            if total_corrections > 0:
                correction["percentage"] = round((correction["count"] / total_corrections) * 100, 1)
            else:
                correction["percentage"] = 0
       
        # Sort by count descending
        corrections_by_type.sort(key=lambda x: x["count"], reverse=True)
       
        # Add metadata about types
        type_metadata = {}
        for type_num in existing_types:
            type_metadata[type_num] = {
                "name": log_type_manager.get_type_name(type_num),
                "color": log_type_manager.get_type_color(type_num)
            }
       
        return {
            "data": corrections_by_type,
            "totalCorrections": total_corrections,
            "metadata": {
                "types": type_metadata,
                "total_types": len(existing_types)
            },
            "date": today.isoformat(),
            "message": f"Found {len(corrections_by_type)} correction types for {today}"
        }
       
    except Exception as e:
        logging.error(f"Error fetching corrections: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            conn.close()

@router.get("/get-corrections/{tag_no}")
async def get_corrections_by_tag(tag_no: int):
    conn = None
   
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        today = date.today()
        current_month = today.month
        current_year = today.year
       
        month_start = date(current_year, current_month, 1)
        if current_month == 12:
            next_month_start = date(current_year + 1, 1, 1)
        else:
            next_month_start = date(current_year, current_month + 1, 1)
       
        month_end = next_month_start - timedelta(days=1)
       
        if tag_no == 0:
            query_today = f"""
                SELECT COUNT(*)
                FROM {DATA_RECORD_TABLE}
                WHERE CAST(MDMLogCorrectedTime AS DATE) = ?
            """
            today_count = cursor.execute(query_today, (today,)).fetchone()[0]
           
            query_month = f"""
                SELECT COUNT(*)
                FROM {DATA_RECORD_TABLE}
                WHERE CAST(MDMLogCorrectedTime AS DATE) >= ?
                AND CAST(MDMLogCorrectedTime AS DATE) <= ?
            """
            month_count = cursor.execute(query_month, (month_start, month_end)).fetchone()[0]
           
            return {
                "today_count": today_count,
                "this_month_count": month_count,
                "tag_no": tag_no
            }
           
        else:
            query_today = f"""
                SELECT COUNT(*)
                FROM {DATA_RECORD_TABLE}
                WHERE CAST(MDMLogCorrectedTime AS DATE) = ?
                AND MDMLogTagNo = ?
            """
            today_count = cursor.execute(query_today, (today, tag_no)).fetchone()[0]
           
            query_month = f"""
                SELECT COUNT(*)
                FROM {DATA_RECORD_TABLE}
                WHERE CAST(MDMLogCorrectedTime AS DATE) >= ?
                AND CAST(MDMLogCorrectedTime AS DATE) <= ?
                AND MDMLogTagNo = ?
            """
            month_count = cursor.execute(query_month, (month_start, month_end, tag_no)).fetchone()[0]
           
            return {
                "today_count": today_count,
                "this_month_count": month_count,
                "tag_no": tag_no
            }
       
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            conn.close()

@router.get("/get-meter-name")
async def get_meter_name():
    conn = None
    try:
        conn = get_db_connection(METER_DATABASE)
        cursor = conn.cursor()
        today = date.today()
        meter_name = "MeterName"
        meter_id = "TagNo"
       
        query = f"SELECT {meter_id}, {meter_name} FROM {METER_TABLE} ORDER BY {meter_id}"
        cursor.execute(query)
       
        columns = [column[0] for column in cursor.description]
        meter_dict = {}
       
        for row in cursor.fetchall():
            meter_data = dict(zip(columns, row))
            tag_no = meter_data[meter_id]
            meter_dict[tag_no] = meter_data
       
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
        query = f"""SELECT MDMLogTagNo, COUNT(*) as count FROM {DATA_RECORD_TABLE} WHERE CAST(MDMLogCorrectedTime AS DATE) = ? GROUP BY MDMLogTagNo"""
        cursor.execute(query, (today,))
       
        correction_counts = {}
        for row in cursor.fetchall():
            tag_no, count = row
            correction_counts[tag_no] = count
       
        combined_meters = []
        for tag_no, meter_info in meter_dict.items():
            corrections_count = correction_counts.get(tag_no, 0)
            combined_meter = {
                "meterId": tag_no,
                "meterName": meter_info[meter_name],
                "tag": tag_no,
                "corrections": corrections_count
            }
            combined_meters.append(combined_meter)
       
        combined_meters.sort(key=lambda x: x["corrections"], reverse=True)
        top_meters = combined_meters[:10] if len(combined_meters) >= 10 else combined_meters
       
        return {
            "allMeters": combined_meters,
            "topMeters": top_meters,
            "totalMeters": len(combined_meters),
            "totalCorrections": sum(meter["corrections"] for meter in combined_meters)
        }
       
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            conn.close()

@router.get("/get-all-corrections")
async def get_all_corrections():
    conn = None
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        query = f"""
                SELECT
                    MDMRecId,
                    MDMLogTagNo,
                    MDMLogType,
                    MDMRecFromTime,
                    MDMLogCorrectedTime,
                    MDMActualValue,
                    MDMCorrectedValue,
                    Remark,
                    Priority
                FROM {DATA_RECORD_TABLE}
        """
        cursor.execute(query)
       
        headers = [col[0] for col in cursor.description]
        all_corrections = []
        for row in cursor.fetchall():
            all_corrections.append(dict(zip(headers,row)))
       
        return {"allCorrections":all_corrections,"count":len(all_corrections)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            conn.close()

@router.get("/get-monthly-corrections")
async def get_monthly_corrections(
    year: int = Query(2024, description="Year for which to fetch monthly data"),
    meter_tag: Optional[int] = Query(None, description="Filter by specific meter tag (optional)")
):
    conn = None
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        # Get all log types that exist in the database for this year
        type_query = f"""
        SELECT DISTINCT MDMLogType
        FROM {DATA_RECORD_TABLE}
        WHERE YEAR(MDMLogCorrectedTime) = ?
        ORDER BY MDMLogType
        """
        cursor.execute(type_query, (year,))
        existing_types = [row[0] for row in cursor.fetchall()]
       
        # If no types in database, use all known types
        if not existing_types:
            existing_types = log_type_manager.get_all_types()
       
        # Build dynamic CASE statements for each type
        case_statements = []
        for type_num in existing_types:
            case_statements.append(
                f"SUM(CASE WHEN MDMLogType = {type_num} THEN 1 ELSE 0 END) as type_{type_num}"
            )
       
        case_clause = ",\n            ".join(case_statements) if case_statements else ""
       
        # Build query with optional meter tag filter
        where_conditions = ["YEAR(MDMLogCorrectedTime) = ?"]
        params = [year]
       
        if meter_tag:
            where_conditions.append("MDMLogTagNo = ?")
            params.append(meter_tag)
       
        where_clause = " AND ".join(where_conditions)
       
        # Main query
        if case_clause:
            query = f"""
            SELECT
                MONTH(MDMLogCorrectedTime) as month_number,
                DATENAME(MONTH, MDMLogCorrectedTime) as month_name,
                COUNT(*) as total,
                {case_clause}
            FROM {DATA_RECORD_TABLE}
            WHERE {where_clause}
            GROUP BY MONTH(MDMLogCorrectedTime), DATENAME(MONTH, MDMLogCorrectedTime)
            ORDER BY MONTH(MDMLogCorrectedTime)
            """
        else:
            query = f"""
            SELECT
                MONTH(MDMLogCorrectedTime) as month_number,
                DATENAME(MONTH, MDMLogCorrectedTime) as month_name,
                COUNT(*) as total
            FROM {DATA_RECORD_TABLE}
            WHERE {where_clause}
            GROUP BY MONTH(MDMLogCorrectedTime), DATENAME(MONTH, MDMLogCorrectedTime)
            ORDER BY MONTH(MDMLogCorrectedTime)
            """
       
        cursor.execute(query, params)
        rows = cursor.fetchall()
        column_names = [column[0] for column in cursor.description]
       
        # Process results
        monthly_data_dict = {}
        for row in rows:
            row_dict = dict(zip(column_names, row))
            month_num = row_dict['month_number']
            month_name = row_dict['month_name']
           
            month_entry = {
                "month": month_name,
                "month_number": month_num,
                "total": row_dict['total'],
                "month_short": month_name[:3]
            }
           
            # Add dynamic type counts
            for type_num in existing_types:
                col_name = f"type_{type_num}"
                if col_name in row_dict:
                    month_entry[col_name] = row_dict[col_name]
                else:
                    month_entry[col_name] = 0
           
            monthly_data_dict[month_num] = month_entry
       
        # Fill in missing months
        month_names = ["January", "February", "March", "April", "May", "June",
                      "July", "August", "September", "October", "November", "December"]
       
        full_year_data = []
        for i in range(1, 13):
            if i in monthly_data_dict:
                full_year_data.append(monthly_data_dict[i])
            else:
                month_entry = {
                    "month": month_names[i-1],
                    "month_number": i,
                    "total": 0,
                    "month_short": month_names[i-1][:3]
                }
                for type_num in existing_types:
                    month_entry[f"type_{type_num}"] = 0
                full_year_data.append(month_entry)
       
        # Get total statistics
        total_case_statements = []
        for type_num in existing_types:
            total_case_statements.append(
                f"SUM(CASE WHEN MDMLogType = {type_num} THEN 1 ELSE 0 END) as total_type_{type_num}"
            )
       
        total_case_clause = ",\n            ".join(total_case_statements) if total_case_statements else ""
       
        if total_case_clause:
            total_query = f"""
            SELECT
                COUNT(*) as total_corrections,
                {total_case_clause}
            FROM {DATA_RECORD_TABLE}
            WHERE {where_clause}
            """
        else:
            total_query = f"""
            SELECT
                COUNT(*) as total_corrections
            FROM {DATA_RECORD_TABLE}
            WHERE {where_clause}
            """
       
        cursor.execute(total_query, params)
        stats_row = cursor.fetchone()
        stats_dict = dict(zip(["total_corrections"] + [f"total_type_{t}" for t in existing_types], stats_row)) if stats_row else {}
       
        # Build statistics
        stats = {
            "year": year,
            "total_corrections": stats_dict.get('total_corrections', 0),
            "filter_meter_tag": meter_tag
        }
       
        for type_num in existing_types:
            stats[f"total_type_{type_num}"] = stats_dict.get(f'total_type_{type_num}', 0)
       
        # Get type metadata
        type_metadata = {}
        for type_num in existing_types:
            type_metadata[type_num] = {
                "name": log_type_manager.get_type_name(type_num),
                "color": log_type_manager.get_type_color(type_num)
            }
       
        return {
            "data": full_year_data,
            "statistics": stats,
            "metadata": {
                "types": type_metadata,
                "year": year,
                "total_types": len(existing_types)
            },
            "year": year,
            "count": len(full_year_data)
        }
       
    except Exception as e:
        logging.error(f"Error fetching monthly corrections: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            conn.close()

@router.get("/get-daily-corrections")
async def get_daily_corrections(
    year: int = Query(2024, description="Year"),
    month: Optional[int] = Query(None, description="Month (1-12), if not provided returns current month"),
    week: Optional[int] = Query(None, description="Week number (1-52), for weekly view"),
    meter_tag: Optional[int] = Query(None, description="Filter by specific meter tag")
):
    conn = None
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        today = date.today()
       
        if month:
            _, last_day = calendar.monthrange(year, month)
            start_date = date(year, month, 1)
            end_date = date(year, month, last_day)
            view_type = "monthly"
        elif week:
            jan1 = date(year, 1, 1)
            days_to_add = (week - 1) * 7 - jan1.weekday()
            start_date = jan1 + timedelta(days=days_to_add)
            end_date = start_date + timedelta(days=6)
            view_type = "weekly"
            if end_date.year != year:
                end_date = date(year, 12, 31)
        else:
            start_date = today.replace(day=1)
            _, last_day = calendar.monthrange(today.year, today.month)
            end_date = today.replace(day=last_day)
            view_type = "current_month"
            month = today.month
       
        # Get log types that exist in this date range
        type_query = f"""
        SELECT DISTINCT MDMLogType
        FROM {DATA_RECORD_TABLE}
        WHERE CAST(MDMLogCorrectedTime AS DATE) >= ? AND CAST(MDMLogCorrectedTime AS DATE) <= ?
        ORDER BY MDMLogType
        """
        cursor.execute(type_query, (start_date, end_date))
        existing_types = [row[0] for row in cursor.fetchall()]
       
        # If no types, use all known types
        if not existing_types:
            existing_types = log_type_manager.get_all_types()
       
        # Build dynamic CASE statements
        case_statements = []
        for type_num in existing_types:
            case_statements.append(
                f"SUM(CASE WHEN MDMLogType = {type_num} THEN 1 ELSE 0 END) as type_{type_num}"
            )
       
        case_clause = ",\n            ".join(case_statements) if case_statements else ""
       
        # Build query
        where_conditions = ["CAST(MDMLogCorrectedTime AS DATE) >= ? AND CAST(MDMLogCorrectedTime AS DATE) <= ?"]
        params = [start_date, end_date]
       
        if meter_tag:
            where_conditions.append("MDMLogTagNo = ?")
            params.append(meter_tag)
       
        where_clause = " AND ".join(where_conditions)
       
        if case_clause:
            query = f"""
            SELECT
                CAST(MDMLogCorrectedTime AS DATE) as date,
                DATEPART(WEEKDAY, MDMLogCorrectedTime) as day_of_week,
                DATENAME(WEEKDAY, MDMLogCorrectedTime) as day_name,
                DAY(MDMLogCorrectedTime) as day_number,
                COUNT(*) as total,
                {case_clause}
            FROM {DATA_RECORD_TABLE}
            WHERE {where_clause}
            GROUP BY CAST(MDMLogCorrectedTime AS DATE), DATEPART(WEEKDAY, MDMLogCorrectedTime),
                     DATENAME(WEEKDAY, MDMLogCorrectedTime), DAY(MDMLogCorrectedTime)
            ORDER BY date
            """
        else:
            query = f"""
            SELECT
                CAST(MDMLogCorrectedTime AS DATE) as date,
                DATEPART(WEEKDAY, MDMLogCorrectedTime) as day_of_week,
                DATENAME(WEEKDAY, MDMLogCorrectedTime) as day_name,
                DAY(MDMLogCorrectedTime) as day_number,
                COUNT(*) as total
            FROM {DATA_RECORD_TABLE}
            WHERE {where_clause}
            GROUP BY CAST(MDMLogCorrectedTime AS DATE), DATEPART(WEEKDAY, MDMLogCorrectedTime),
                     DATENAME(WEEKDAY, MDMLogCorrectedTime), DAY(MDMLogCorrectedTime)
            ORDER BY date
            """
       
        cursor.execute(query, params)
        rows = cursor.fetchall()
        column_names = [column[0] for column in cursor.description]
       
        date_to_data = {}
        for row in rows:
            row_dict = dict(zip(column_names, row))
            date_val = row_dict['date']
           
            date_to_data[date_val] = {
                "date": date_val.isoformat(),
                "date_display": date_val.strftime("%d %b"),
                "day_number": row_dict['day_number'],
                "day_of_week": row_dict['day_of_week'],
                "day_name": row_dict['day_name'],
                "day_short": row_dict['day_name'][:3],
                "total": row_dict['total']
            }
           
            # Add dynamic type counts
            for type_num in existing_types:
                col_name = f"type_{type_num}"
                if col_name in row_dict:
                    date_to_data[date_val][col_name] = row_dict[col_name]
                else:
                    date_to_data[date_val][col_name] = 0
       
        # Fill in all dates
        full_range_data = []
        current_date = start_date
       
        while current_date <= end_date:
            if current_date in date_to_data:
                full_range_data.append(date_to_data[current_date])
            else:
                dow_name = current_date.strftime("%A")
                day_entry = {
                    "date": current_date.isoformat(),
                    "date_display": current_date.strftime("%d %b"),
                    "day_number": current_date.day,
                    "day_of_week": current_date.isoweekday(),
                    "day_name": dow_name,
                    "day_short": dow_name[:3],
                    "total": 0
                }
                for type_num in existing_types:
                    day_entry[f"type_{type_num}"] = 0
                full_range_data.append(day_entry)
           
            current_date += timedelta(days=1)
       
        # Get summary statistics
        total_case_statements = []
        for type_num in existing_types:
            total_case_statements.append(
                f"SUM(CASE WHEN MDMLogType = {type_num} THEN 1 ELSE 0 END) as total_type_{type_num}"
            )
       
        total_case_clause = ",\n            ".join(total_case_statements) if total_case_statements else ""
       
        if total_case_clause:
            summary_query = f"""
            SELECT
                COUNT(*) as total_corrections,
                {total_case_clause}
            FROM {DATA_RECORD_TABLE}
            WHERE {where_clause}
            """
        else:
            summary_query = f"""
            SELECT
                COUNT(*) as total_corrections
            FROM {DATA_RECORD_TABLE}
            WHERE {where_clause}
            """
       
        cursor.execute(summary_query, params)
        stats_row = cursor.fetchone()
       
        if stats_row:
            total_corrections = stats_row[0]
            days_with_data = len([d for d in full_range_data if d["total"] > 0])
           
            stats = {
                "total_corrections": total_corrections,
                "daily_avg": round(total_corrections / len(full_range_data), 2) if full_range_data else 0,
                "peak_day": max([d["total"] for d in full_range_data]) if full_range_data else 0,
                "days_with_data": days_with_data,
                "total_days": len(full_range_data)
            }
           
            # Add type totals
            for i, type_num in enumerate(existing_types, start=1):
                if i < len(stats_row):
                    stats[f"total_type_{type_num}"] = stats_row[i] if stats_row[i] else 0
                else:
                    stats[f"total_type_{type_num}"] = 0
        else:
            stats = {
                "total_corrections": 0,
                "daily_avg": 0,
                "peak_day": 0,
                "days_with_data": 0,
                "total_days": len(full_range_data)
            }
            for type_num in existing_types:
                stats[f"total_type_{type_num}"] = 0
       
        # Type metadata
        type_metadata = {}
        for type_num in existing_types:
            type_metadata[type_num] = {
                "name": log_type_manager.get_type_name(type_num),
                "color": log_type_manager.get_type_color(type_num)
            }
       
        return {
            "data": full_range_data,
            "statistics": stats,
            "metadata": {
                "types": type_metadata,
                "total_types": len(existing_types)
            },
            "date_range": {
                "start": start_date.isoformat(),
                "end": end_date.isoformat(),
                "view_type": view_type,
                "year": year,
                "month": month,
                "week": week
            },
            "count": len(full_range_data)
        }
       
    except Exception as e:
        logging.error(f"Error fetching daily corrections: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            conn.close()

@router.get("/get-corrections-summary")
async def get_corrections_summary():
    conn = None
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        today = date.today()
       
        # Get all log types that exist in today's data
        type_query = f"""
        SELECT DISTINCT MDMLogType
        FROM {DATA_RECORD_TABLE}
        WHERE CAST(MDMLogCorrectedTime AS DATE) = ?
        ORDER BY MDMLogType
        """
        cursor.execute(type_query, (today,))
        existing_types = [row[0] for row in cursor.fetchall()]
       
        # If no types today, use all known types
        if not existing_types:
            existing_types = log_type_manager.get_all_types()
       
        # Build dynamic CASE statements for today
        case_statements = []
        for type_num in existing_types:
            case_statements.append(
                f"SUM(CASE WHEN MDMLogType = {type_num} THEN 1 ELSE 0 END) as type_{type_num}"
            )
       
        case_clause = ",\n            ".join(case_statements) if case_statements else ""
       
        if case_clause:
            query_today = f"""
            SELECT
                COUNT(*) as total,
                {case_clause}
            FROM {DATA_RECORD_TABLE}
            WHERE CAST(MDMLogCorrectedTime AS DATE) = ?
            """
        else:
            query_today = f"""
            SELECT
                COUNT(*) as total
            FROM {DATA_RECORD_TABLE}
            WHERE CAST(MDMLogCorrectedTime AS DATE) = ?
            """
       
        cursor.execute(query_today, (today,))
        today_row = cursor.fetchone()
       
        if today_row:
            today_dict = dict(zip(["total"] + [f"type_{t}" for t in existing_types], today_row))
        else:
            today_dict = {"total": 0}
            for type_num in existing_types:
                today_dict[f"type_{type_num}"] = 0
       
        # Build today summary dynamically
        today_summary = {"total": today_dict.get('total', 0)}
        for type_num in existing_types:
            today_summary[f"type_{type_num}"] = today_dict.get(f"type_{type_num}", 0)
       
        # Check for high priority corrections (Priority 1 or 2)
        query_high_priority = f"""
        SELECT COUNT(*) as high_priority_count
        FROM {DATA_RECORD_TABLE}
        WHERE CAST(MDMLogCorrectedTime AS DATE) = ?
        AND Priority IN (1, 2)
        """
        cursor.execute(query_high_priority, (today,))
        high_priority_row = cursor.fetchone()
        high_priority_count = high_priority_row[0] if high_priority_row else 0
       
        # This week's corrections
        start_of_week = today - timedelta(days=today.weekday())
        end_of_week = start_of_week + timedelta(days=6)
       
        query_week = f"""
        SELECT COUNT(*) as week_count
        FROM {DATA_RECORD_TABLE}
        WHERE CAST(MDMLogCorrectedTime AS DATE) >= ? AND CAST(MDMLogCorrectedTime AS DATE) <= ?
        """
       
        cursor.execute(query_week, (start_of_week, end_of_week))
        week_stats = cursor.fetchone()
       
        # This month's corrections
        start_of_month = today.replace(day=1)
        query_month = f"""
        SELECT COUNT(*) as month_count
        FROM {DATA_RECORD_TABLE}
        WHERE CAST(MDMLogCorrectedTime AS DATE) >= ?
        """
       
        cursor.execute(query_month, (start_of_month,))
        month_stats = cursor.fetchone()
       
        # Total corrections
        query_total = f"SELECT COUNT(*) as total_count FROM {DATA_RECORD_TABLE}"
        cursor.execute(query_total)
        total_stats = cursor.fetchone()
       
        # Meters with most corrections today
        query_top_meters_today = f"""
        SELECT TOP 10
            MDMLogTagNo,
            COUNT(*) as corrections_count
        FROM {DATA_RECORD_TABLE}
        WHERE CAST(MDMLogCorrectedTime AS DATE) = ?
        GROUP BY MDMLogTagNo
        ORDER BY corrections_count DESC
        """
       
        cursor.execute(query_top_meters_today, (today,))
        top_meters_today = cursor.fetchall()
       
        # Type metadata
        type_metadata = {}
        for type_num in existing_types:
            type_metadata[type_num] = {
                "name": log_type_manager.get_type_name(type_num),
                "color": log_type_manager.get_type_color(type_num)
            }
       
        summary = {
            "today": today_summary,
            "this_week": {
                "total": week_stats[0] if week_stats else 0,
                "start_date": start_of_week.isoformat(),
                "end_date": end_of_week.isoformat()
            },
            "this_month": {
                "total": month_stats[0] if month_stats else 0,
                "start_date": start_of_month.isoformat()
            },
            "all_time": {
                "total": total_stats[0] if total_stats else 0
            },
            "top_meters_today": [
                {"tag_no": row[0], "corrections": row[1]} for row in top_meters_today
            ],
            "priority_alarm": {
                "has_alarm": high_priority_count > 0,
                "high_priority_count": high_priority_count,
                "message": f"⚠️ {high_priority_count} high priority corrections today!" if high_priority_count > 0 else "✅ No high priority corrections"
            },
            "metadata": {
                "log_types": type_metadata,
                "total_types": len(existing_types)
            },
            "last_updated": datetime.now().isoformat()
        }
       
        return summary
       
    except Exception as e:
        logging.error(f"Error fetching corrections summary: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            conn.close()

@router.get("/get-priority-alarms")
async def get_priority_alarms():
    conn = None
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        today = date.today()
       
        query = f"""
        SELECT
            MDMRecId,
            MDMLogTagNo,
            MDMLogType,
            MDMRecFromTime,
            MDMLogCorrectedTime,
            MDMActualValue,
            MDMCorrectedValue,
            Remark,
            Priority,
            CASE
                WHEN Priority = 1 THEN 'CRITICAL'
                WHEN Priority = 2 THEN 'HIGH'
                ELSE 'NORMAL'
            END as PriorityLevel
        FROM {DATA_RECORD_TABLE}
        WHERE CAST(MDMLogCorrectedTime AS DATE) = ?
        AND Priority IN (1, 2)
        ORDER BY Priority, MDMLogCorrectedTime DESC
        """
       
        cursor.execute(query, (today,))
       
        headers = [col[0] for col in cursor.description]
        alarms = []
       
        for row in cursor.fetchall():
            alarm_data = dict(zip(headers, row))
            # Add type name and color
            alarm_data["type_name"] = log_type_manager.get_type_name(alarm_data["MDMLogType"])
            alarm_data["type_color"] = log_type_manager.get_type_color(alarm_data["MDMLogType"])
            alarms.append(alarm_data)
       
        # Count by priority level
        critical_count = sum(1 for alarm in alarms if alarm["Priority"] == 1)
        high_count = sum(1 for alarm in alarms if alarm["Priority"] == 2)
       
        return {
            "alarms": alarms,
            "summary": {
                "total_alarms": len(alarms),
                "critical_count": critical_count,
                "high_count": high_count,
                "has_alarms": len(alarms) > 0,
                "date": today.isoformat()
            },
            "count": len(alarms)
        }
       
    except Exception as e:
        logging.error(f"Error fetching priority alarms: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            conn.close()

@router.get("/get-history-records")
async def get_history_records(
    start_date: Optional[str] = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(None, description="End date (YYYY-MM-DD)"),
    log_type: Optional[int] = Query(None, description="Filter by log type (1-4)"),
    tag_no: Optional[int] = Query(None, description="Filter by tag number"),
    page: int = Query(1, ge=1, description="Page number (starts from 1)"),
    limit: int = Query(100, ge=1, le=1000, description="Records per page (max 1000)"),
    search: Optional[str] = Query(None, description="Search term"),
    sort_by: str = Query("MDMRecFromTime", description="Field to sort by"),
    sort_order: str = Query("desc", description="Sort order (asc or desc)")
):
    conn = None
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        # Build WHERE conditions
        where_conditions = []
        params = []
       
        # Date range filter
        if start_date and end_date:
            try:
                start_dt = parse_date(start_date).date()
                end_dt = parse_date(end_date).date()
                where_conditions.append("CAST(MDMLogCorrectedTime AS DATE) BETWEEN ? AND ?")
                params.extend([start_dt, end_dt])
            except ValueError:
                raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD")
        elif not start_date and not end_date:
            # Default: top 100 records (most recent)
            pass
        else:
            raise HTTPException(status_code=400, detail="Both start_date and end_date must be provided together")
       
        # Log type filter
        if log_type is not None:
            where_conditions.append("MDMLogType = ?")
            params.append(log_type)
       
        # Tag number filter
        if tag_no is not None:
            where_conditions.append("MDMLogTagNo = ?")
            params.append(tag_no)
       
        # Search filter
        if search:
            search_term = f"%{search}%"
            where_conditions.append("""
                (CAST(MDMLogTagNo AS VARCHAR) LIKE ? OR
                 CAST(MDMLogType AS VARCHAR) LIKE ? OR
                 Remark LIKE ?)
            """)
            params.extend([search_term, search_term, search_term])
       
        # Build WHERE clause
        where_clause = ""
        if where_conditions:
            where_clause = "WHERE " + " AND ".join(where_conditions)
       
        # Validate sort field
        valid_sort_fields = [
            "MDMRecId", "MDMLogTagNo", "MDMLogType", "MDMLogDate",
            "MDMRecFromTime", "MDMLogToTime", "MDMLogCorrectedTime",
            "MDMActualValue", "MDMCorrectedValue", "Remark"
        ]
       
        if sort_by not in valid_sort_fields:
            sort_by = "MDMRecFromTime"
       
        # Validate sort order
        if sort_order.lower() not in ["asc", "desc"]:
            sort_order = "desc"
       
        # Get total count
        count_query = f"""
        SELECT COUNT(*)
        FROM {DATA_RECORD_TABLE}
        {where_clause}
        """
       
        cursor.execute(count_query, params)
        total_records = cursor.fetchone()[0]
       
        # Calculate pagination
        offset = (page - 1) * limit
       
        # Main query with pagination
        query = f"""
        SELECT
            MDMRecId,
            MDMLogTagNo,
            MDMLogType,
            MDMRecFromTime,
            MDMLogToTime,
            MDMLogCorrectedTime,
            MDMActualValue,
            MDMCorrectedValue,
            Remark,
            Priority
        FROM {DATA_RECORD_TABLE}
        {where_clause}
        ORDER BY {sort_by} {sort_order}
        OFFSET ? ROWS
        FETCH NEXT ? ROWS ONLY
        """
       
        # Add pagination parameters
        query_params = params + [offset, limit]
       
        cursor.execute(query, query_params)
        rows = cursor.fetchall()
       
        # Get column names
        columns = [column[0] for column in cursor.description]
       
        # Convert rows to dictionaries
        records = []
        for row in rows:
            record = dict(zip(columns, row))
           
            # Format dates for JSON serialization
            date_fields = ["MDMRecFromTime", "MDMLogToTime", "MDMLogCorrectedTime"]
            for field in date_fields:
                if record.get(field) and isinstance(record[field], datetime):
                    record[field] = record[field].isoformat()
           
            records.append(record)
       
        # Get unique tag numbers for filter dropdown
        tag_query = f"""
        SELECT DISTINCT MDMLogTagNo
        FROM {DATA_RECORD_TABLE}
        WHERE MDMLogTagNo IS NOT NULL
        ORDER BY MDMLogTagNo
        """
        cursor.execute(tag_query)
        unique_tags = [row[0] for row in cursor.fetchall()]
       
        # Get unique log types for filter dropdown
        type_query = f"""
        SELECT DISTINCT MDMLogType
        FROM {DATA_RECORD_TABLE}
        WHERE MDMLogType IS NOT NULL
        ORDER BY MDMLogType
        """
        cursor.execute(type_query)
        unique_types = [row[0] for row in cursor.fetchall()]
       
        # Calculate pagination info
        total_pages = (total_records + limit - 1) // limit
       
        return {
            "success": True,
            "data": records,
            "pagination": {
                "current_page": page,
                "per_page": limit,
                "total_records": total_records,
                "total_pages": total_pages,
                "has_next": page < total_pages,
                "has_prev": page > 1
            },
            "filters": {
                "available_tags": unique_tags,
                "available_types": unique_types
            },
            "query_info": {
                "date_range": {
                    "start_date": start_date,
                    "end_date": end_date
                } if start_date and end_date else None,
                "applied_filters": {
                    "log_type": log_type,
                    "tag_no": tag_no,
                    "search": search
                }
            }
        }
       
    except Exception as e:
        logging.error(f"Error fetching history records: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            conn.close()

@router.get("/get-history-stats")
async def get_history_stats():
    """
    Get statistics for the history table.
    """
    conn = None
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        # Total records count
        total_query = f"SELECT COUNT(*) FROM {DATA_RECORD_TABLE}"
        cursor.execute(total_query)
        total_records = cursor.fetchone()[0]
       
        # Records today
        today = date.today()
        today_query = f"""
        SELECT COUNT(*)
        FROM {DATA_RECORD_TABLE}
        WHERE CAST(MDMLogCorrectedTime AS DATE) = ?
        """
        cursor.execute(today_query, (today,))
        today_records = cursor.fetchone()[0]
       
        # Records this week
        start_of_week = today - timedelta(days=today.weekday())
        week_query = f"""
        SELECT COUNT(*)
        FROM {DATA_RECORD_TABLE}
        WHERE CAST(MDMLogCorrectedTime AS DATE) >= ?
        """
        cursor.execute(week_query, (start_of_week,))
        week_records = cursor.fetchone()[0]
       
        # Records by type
        type_query = f"""
        SELECT
            MDMLogType,
            COUNT(*) as count
        FROM {DATA_RECORD_TABLE}
        GROUP BY MDMLogType
        ORDER BY MDMLogType
        """
        cursor.execute(type_query)
        type_stats = {row[0]: row[1] for row in cursor.fetchall()}
       
        # Earliest and latest records
        date_range_query = f"""
        SELECT
            MIN(MDMLogCorrectedTime) as earliest,
            MAX(MDMLogCorrectedTime) as latest
        FROM {DATA_RECORD_TABLE}
        """
        cursor.execute(date_range_query)
        date_range = cursor.fetchone()
       
        return {
            "success": True,
            "stats": {
                "total_records": total_records,
                "today_records": today_records,
                "week_records": week_records,
                "by_type": type_stats,
                "date_range": {
                    "earliest": date_range[0].isoformat() if date_range[0] else None,
                    "latest": date_range[1].isoformat() if date_range[1] else None
                }
            }
        }
       
    except Exception as e:
        logging.error(f"Error fetching history stats: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            conn.close()

@router.get("/get-available-dates")
async def get_available_dates():
    """
    Get available date ranges for the date picker.
    """
    conn = None
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        # Get min and max dates
        query = f"""
        SELECT
            MIN(CAST(MDMLogCorrectedTime AS DATE)) as min_date,
            MAX(CAST(MDMLogCorrectedTime AS DATE)) as max_date
        FROM {DATA_RECORD_TABLE}
        """
        cursor.execute(query)
        result = cursor.fetchone()
       
        if not result or not result[0] or not result[1]:
            return {
                "success": True,
                "available_dates": {
                    "min_date": date.today().isoformat(),
                    "max_date": date.today().isoformat()
                }
            }
       
        return {
            "success": True,
            "available_dates": {
                "min_date": result[0].isoformat() if result[0] else date.today().isoformat(),
                "max_date": result[1].isoformat() if result[1] else date.today().isoformat()
            }
        }
       
    except Exception as e:
        logging.error(f"Error fetching available dates: {e}")
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        if conn:
            conn.close()

@router.get("/get-log-types")
async def get_log_types():
    """Get information about all available log types"""
    types_info = {}
    for type_num in log_type_manager.get_all_types():
        types_info[type_num] = {
            "name": log_type_manager.get_type_name(type_num),
            "color": log_type_manager.get_type_color(type_num),
            "priority": log_type_manager.type_info.get(type_num, {}).get("priority", 1)
        }
   
    return {
        "types": types_info,
        "total_types": len(types_info),
        "timestamp": datetime.now().isoformat()
    }

@router.post("/add-log-type")
async def add_log_type(request: LogTypeRequest):
    """Add or update a log type"""
    try:
        log_type_manager.add_type(
            type_num=request.type_number,
            name=request.name,
            priority=request.priority,
            color=request.color
        )
       
        return {
            "status": "success",
            "message": f"Log type {request.type_number} added/updated successfully",
            "type_info": {
                "number": request.type_number,
                "name": request.name,
                "priority": request.priority,
                "color": log_type_manager.get_type_color(request.type_number)
            }
        }
    except Exception as e:
        logging.error(f"Error adding log type: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/edit-corrected-value")
async def edit_corrected_value(request: EditCorrectedValueRequest):
    conn = None
    data_conn = None
    test_conn = None
   
    try:
        # 1. Get the history record - Use a fresh connection
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        # Fetch the record details
        cursor.execute(f"""
            SELECT
                MDMRecId,
                MDMLogTagNo,
                MDMLogType,
                MDMRecFromTime,
                MDMLogToTime,
                MDMCorrectedValue,
                Remark
            FROM {DATA_RECORD_TABLE}
            WHERE MDMRecId = ?
        """, (request.record_id,))
       
        record = cursor.fetchone()
       
        if not record:
            raise HTTPException(status_code=404, detail="Record not found")
       
        record_id, tag_no, log_type, from_time, to_time, old_corrected_value, old_remark = record
       
        # 2. Calculate database and table name
        try:
            db_index = (tag_no - 1) // 10 + 1
            database_name = f"DTVS_HISTORY{db_index}"
            table_name = f"S1N{tag_no}"
            column_name = f"{table_name}_KWH_VAL0"
           
            logging.info(f"[Edit Value] Tag {tag_no} → Database: {database_name}, Table: {table_name}, Column: {column_name}")
           
        except Exception as calc_error:
            logging.error(f"Error calculating database/table for tag {tag_no}: {calc_error}")
            raise HTTPException(
                status_code=400,
                detail=f"Cannot determine database for tag {tag_no}"
            )
       
        # 3. Verify database and table exist - Use a SEPARATE connection
        try:
            test_conn = get_db_connection(database_name)
            test_cursor = test_conn.cursor()
           
            # Check if table exists
            test_cursor.execute("""
                SELECT COUNT(*)
                FROM INFORMATION_SCHEMA.TABLES
                WHERE TABLE_NAME = ?
            """, (table_name,))
           
            table_exists = test_cursor.fetchone()[0] > 0
           
            if not table_exists:
                raise HTTPException(
                    status_code=404,
                    detail=f"Table '{table_name}' not found in database '{database_name}'"
                )
           
            # Check if column exists
            test_cursor.execute("""
                SELECT COUNT(*)
                FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_NAME = ? AND COLUMN_NAME = ?
            """, (table_name, column_name))
           
            column_exists = test_cursor.fetchone()[0] > 0
           
            if not column_exists:
                raise HTTPException(
                    status_code=404,
                    detail=f"Column '{column_name}' not found in table '{table_name}'"
                )
           
            # Close test connection BEFORE opening data connection
            test_conn.close()
            test_conn = None
           
        except pyodbc.Error as db_error:
            error_msg = str(db_error)
            logging.error(f"Database access error for {database_name}: {error_msg}")
           
            if "Cannot open database" in error_msg or "Login failed" in error_msg:
                raise HTTPException(
                    status_code=403,
                    detail=f"Access denied to database '{database_name}'. Please check permissions."
                )
            elif "connection" in error_msg.lower() or "closed" in error_msg.lower():
                # Connection issue - retry once
                try:
                    if test_conn:
                        test_conn.close()
                    test_conn = get_db_connection(database_name)
                    # If we get here, the retry worked
                    test_conn.close()
                    test_conn = None
                except Exception as retry_error:
                    raise HTTPException(
                        status_code=500,
                        detail=f"Database connection error: {str(retry_error)}"
                    )
            else:
                raise HTTPException(
                    status_code=500,
                    detail=f"Database error: {error_msg}"
                )
        except Exception as verify_error:
            logging.error(f"Error verifying database/table: {verify_error}")
            raise HTTPException(
                status_code=500,
                detail=f"Error verifying database structure: {str(verify_error)}"
            )
        finally:
            # Ensure test connection is closed
            if test_conn:
                try:
                    test_conn.close()
                except:
                    pass
       
        # 4. Update the original data table - Use a FRESH connection
        try:
            data_conn = get_db_connection(database_name)
            data_cursor = data_conn.cursor()
           
            # Find the sequence_number for the row at or closest to MDMLogToTime
            data_cursor.execute(f"""
                SELECT TOP 1 sequence_number, timestamp, {column_name}
                FROM {table_name}
                WHERE timestamp <= ?
                ORDER BY timestamp DESC
            """, (to_time,))
           
            result = data_cursor.fetchone()
           
            if not result:
                # Try with a wider time range (±5 minutes)
                time_window_start = to_time - timedelta(minutes=5)
                time_window_end = to_time + timedelta(minutes=5)
               
                data_cursor.execute(f"""
                    SELECT TOP 1 sequence_number, timestamp, {column_name}
                    FROM {table_name}
                    WHERE timestamp BETWEEN ? AND ?
                    ORDER BY ABS(DATEDIFF(SECOND, timestamp, ?))
                """, (time_window_start, time_window_end, to_time))
               
                result = data_cursor.fetchone()
               
                if not result:
                    raise HTTPException(
                        status_code=404,
                        detail=f"No data found for tag {tag_no} around time {to_time}"
                    )
           
            seq_num, found_timestamp, current_value = result
           
            logging.info(f"[Edit Value] Found row: seq={seq_num}, timestamp={found_timestamp}, current_value={current_value}")
           
            # Update the value in the data table
            update_query = f"""
                UPDATE {table_name}
                SET {column_name} = ?
                WHERE sequence_number = ?
            """
           
            data_cursor.execute(update_query, (request.new_corrected_value, seq_num))
           
            if data_cursor.rowcount == 0:
                logging.error(f"No rows updated for seq {seq_num} in {database_name}.{table_name}")
                raise HTTPException(
                    status_code=500,
                    detail=f"Failed to update data table {database_name}.{table_name}"
                )
           
            data_conn.commit()
            logging.info(f"[Edit Value] Successfully updated row {seq_num} in {database_name}.{table_name}")
           
        except pyodbc.Error as db_error:
            logging.error(f"Database error updating data table: {db_error}")
            if data_conn:
                try:
                    data_conn.rollback()
                except:
                    pass
           
            error_msg = str(db_error)
            if "permission" in error_msg.lower() or "denied" in error_msg.lower():
                raise HTTPException(
                    status_code=403,
                    detail=f"Permission denied to update {database_name}.{table_name}."
                )
            elif "connection" in error_msg.lower() or "closed" in error_msg.lower():
                raise HTTPException(
                    status_code=503,
                    detail=f"Database connection error. Please try again."
                )
            else:
                raise HTTPException(
                    status_code=500,
                    detail=f"Database update error: {error_msg}"
                )
        except Exception as update_error:
            logging.error(f"Error updating data table: {update_error}")
            if data_conn:
                try:
                    data_conn.rollback()
                except:
                    pass
            raise HTTPException(
                status_code=500,
                detail=f"Error updating data table: {str(update_error)}"
            )
        finally:
            # Ensure data connection is closed
            if data_conn:
                try:
                    data_conn.close()
                except:
                    pass
       
        # 5. Update the history record
        try:
            # Create new remark
            old_remark_str = old_remark if old_remark else ""
            new_remark = request.remark if request.remark else f"Manual edit: {old_corrected_value} → {request.new_corrected_value}"
           
            # Update the history record
            update_history_query = f"""
                UPDATE {DATA_RECORD_TABLE}
                SET
                    MDMCorrectedValue = ?,
                    MDMLogCorrectedTime = ?,
                    Remark = CONCAT(?, CASE WHEN ? != '' THEN ' | ' + ? ELSE '' END)
                WHERE MDMRecId = ?
            """
           
            current_time = datetime.now()
            cursor.execute(
                update_history_query,
                (
                    request.new_corrected_value,
                    current_time,
                    old_remark_str,
                    new_remark, new_remark,
                    record_id
                )
            )
           
            if cursor.rowcount == 0:
                raise HTTPException(
                    status_code=500,
                    detail="Failed to update history record"
                )
           
            # 6. Log the edit event in EVENT_LOG_TABLE
            log_event_query = f"""
                INSERT INTO {EVENT_LOG_TABLE}
                (MDMLogDate, MDMLogTagNo, MDMLogType, MDMLogStDate, MDMLogEndDate, Remark)
                VALUES (?, ?, ?, ?, ?, ?)
            """
           
            cursor.execute(
                log_event_query,
                (
                    current_time,
                    tag_no,
                    MANUAL_EDIT_TYPE,
                    current_time,
                    current_time,
                    f"Manual edit: Record {record_id} updated from {old_corrected_value} to {request.new_corrected_value}"
                )
            )
           
            conn.commit()
           
            return {
                "success": True,
                "message": "Value updated successfully",
                "details": {
                    "record_id": record_id,
                    "tag_no": tag_no,
                    "database": database_name,
                    "table": table_name,
                    "old_value": float(old_corrected_value) if old_corrected_value else None,
                    "new_value": request.new_corrected_value,
                    "updated_at": current_time.isoformat()
                }
            }
           
        except Exception as history_error:
            logging.error(f"Error updating history record: {history_error}")
            if conn:
                try:
                    conn.rollback()
                except:
                    pass
            raise HTTPException(
                status_code=500,
                detail=f"Error updating history record: {str(history_error)}"
            )
       
    except HTTPException:
        raise
    except Exception as e:
        logging.error(f"Unexpected error editing corrected value: {e}")
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")
    finally:
        # Clean up ALL connections
        for connection in [conn, data_conn, test_conn]:
            if connection:
                try:
                    connection.close()
                except:
                    pass

@router.get("/test-database-connection")
async def test_database_connection():
    """
    Test connection to all configured databases
    """
    results = {}
   
    # Test connection to EVENT_LOG_DATABASE first
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
        cursor.execute("SELECT 1 as test")
        result = cursor.fetchone()
        results[EVENT_LOG_DATABASE] = {
            "success": True,
            "message": f"Successfully connected to {EVENT_LOG_DATABASE}"
        }
        conn.close()
    except Exception as e:
        results[EVENT_LOG_DATABASE] = {
            "success": False,
            "message": str(e)
        }
   
    # Test connection to all history databases
    for i in range(1, 10):  # Adjust range based on how many DTVS_HISTORY databases you expect
        db_name = f"DTVS_HISTORY{i}"
        try:
            conn = get_db_connection(db_name)
            cursor = conn.cursor()
            cursor.execute("SELECT 1 as test")
            result = cursor.fetchone()
           
            # Try to get table count
            cursor.execute("""
                SELECT COUNT(*) as table_count
                FROM INFORMATION_SCHEMA.TABLES
                WHERE TABLE_TYPE = 'BASE TABLE'
            """)
            table_count = cursor.fetchone()[0]
           
            results[db_name] = {
                "success": True,
                "message": f"Successfully connected to {db_name}",
                "table_count": table_count
            }
            conn.close()
        except Exception as e:
            results[db_name] = {
                "success": False,
                "message": str(e)
            }
   
    # Test METER_DATABASE
    try:
        conn = get_db_connection(METER_DATABASE)
        cursor = conn.cursor()
        cursor.execute("SELECT 1 as test")
        result = cursor.fetchone()
        results[METER_DATABASE] = {
            "success": True,
            "message": f"Successfully connected to {METER_DATABASE}"
        }
        conn.close()
    except Exception as e:
        results[METER_DATABASE] = {
            "success": False,
            "message": str(e)
        }
   
    return {
        "timestamp": datetime.now().isoformat(),
        "server_name": SERVER_NAME,
        "results": results
    }

@router.get("/check-databases")
async def check_databases():
    """
    Check what databases exist on the server and their permissions
    """
    try:
        # Connect to master database to list all databases
        conn = pyodbc.connect(
            f'DRIVER={{ODBC Driver 17 for SQL Server}};'
            f'SERVER={SERVER_NAME};'
            f'DATABASE=master;'
            f'Trusted_Connection=yes;'
        )
        cursor = conn.cursor()
       
        # Get all database names
        cursor.execute("""
            SELECT name, database_id, create_date
            FROM sys.databases
            WHERE name LIKE 'DTVS_HISTORY%' OR name IN (?, ?, ?)
            ORDER BY name
        """, (EVENT_LOG_DATABASE, METER_DATABASE, 'DTVS_HISTORY1'))
       
        databases = []
        for row in cursor.fetchall():
            db_name = row[0]
           
            # Try to connect to each database
            try:
                db_conn = get_db_connection(db_name)
                db_cursor = db_conn.cursor()
                db_cursor.execute("SELECT COUNT(*) FROM sys.tables")
                table_count = db_cursor.fetchone()[0]
                db_conn.close()
               
                databases.append({
                    "name": db_name,
                    "status": "accessible",
                    "table_count": table_count,
                    "database_id": row[1],
                    "created": row[2].isoformat() if row[2] else None
                })
            except Exception as e:
                databases.append({
                    "name": db_name,
                    "status": "inaccessible",
                    "error": str(e)
                })
       
        conn.close()
       
        # Check current user permissions
        try:
            master_conn = get_db_connection("master")
            master_cursor = master_conn.cursor()
            master_cursor.execute("SELECT SUSER_NAME() as current_user")
            current_user = master_cursor.fetchone()[0]
            master_conn.close()
        except:
            current_user = "Unknown"
       
        return {
            "current_user": current_user,
            "server": SERVER_NAME,
            "databases": databases,
            "configured_databases": {
                "EVENT_LOG_DATABASE": EVENT_LOG_DATABASE,
                "METER_DATABASE": METER_DATABASE,
                "DATABASES": getattr(__import__('config.settings'), 'DATABASES', [])
            }
        }
       
    except Exception as e:
        logging.error(f"Error checking databases: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@router.api_route("/check-database-access", methods=["GET", "POST"])
async def check_database_access(
    request: Optional[DatabaseAccessRequest] = None,
    database_name: Optional[str] = Query(None, description="Database name to check"),
    tag_no: Optional[int] = Query(None, description="Tag number to check")
    ):
    """
    Check if the current user has access to a specific database
    Accepts both GET (with query parameters) and POST (with JSON body)
    """
    try:
        # Determine parameters based on method
        if request:
            # POST request with JSON body
            db_name = request.database_name
            tag_num = request.tag_no
        else:
            # GET request with query parameters
            db_name = database_name
            tag_num = tag_no
           
            # If no database name provided but tag_no is provided, calculate database
            if not db_name and tag_num:
                db_index = (tag_num - 1) // 10 + 1
                db_name = f"DTVS_HISTORY{db_index}"
       
        logging.info(f"Checking access to database: {db_name} for tag {tag_num}")
       
        if not db_name:
            # If still no database name, check all configured databases
            return await check_all_databases_access()
       
        # Try to connect to the database
        conn = None
        try:
            conn = get_db_connection(db_name)
            cursor = conn.cursor()
           
            # Try a simple query to check access
            cursor.execute("SELECT 1 as test")
            result = cursor.fetchone()
           
            # Get database info
            cursor.execute("SELECT DB_NAME() as db_name, SUSER_NAME() as user_name")
            db_info = cursor.fetchone()
           
            if result:
                return {
                    "success": True,
                    "has_access": True,
                    "database": db_name,
                    "tag_no": tag_num,
                    "message": f"Access granted to {db_name}",
                    "db_info": {
                        "database_name": db_info[0] if db_info else db_name,
                        "current_user": db_info[1] if db_info else "Unknown"
                    }
                }
            else:
                return {
                    "success": False,
                    "has_access": False,
                    "database": db_name,
                    "tag_no": tag_num,
                    "message": "Could not execute test query"
                }
               
        except pyodbc.Error as e:
            error_msg = str(e)
            logging.error(f"Database access error: {error_msg}")
           
            if "Cannot open database" in error_msg:
                return {
                    "success": False,
                    "has_access": False,
                    "database": db_name,
                    "tag_no": tag_num,
                    "message": f"Cannot open database '{db_name}'. It may not exist or you don't have access.",
                    "error": error_msg
                }
            elif "Login failed" in error_msg:
                return {
                    "success": False,
                    "has_access": False,
                    "database": db_name,
                    "tag_no": tag_num,
                    "message": f"Login failed for user 'INFOEDS2\\Admin'. Please check permissions.",
                    "error": error_msg
                }
            else:
                return {
                    "success": False,
                    "has_access": False,
                    "database": db_name,
                    "tag_no": tag_num,
                    "message": f"Database error: {error_msg}",
                    "error": error_msg
                }
        except Exception as e:
            return {
                "success": False,
                "has_access": False,
                "database": db_name,
                "tag_no": tag_num,
                "message": f"Error checking access: {str(e)}",
                "error": str(e)
            }
        finally:
            if conn:
                conn.close()
               
    except Exception as e:
        logging.error(f"Unexpected error in check-database-access: {e}")
        raise HTTPException(status_code=500, detail=str(e))

async def check_all_databases_access():
    """Check access to all configured databases"""
    from config.settings import DATABASES, EVENT_LOG_DATABASE, METER_DATABASE
    
    results = {}
   
    # Check EVENT_LOG_DATABASE
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
        cursor.execute("SELECT 1 as test")
        result = cursor.fetchone()
        results[EVENT_LOG_DATABASE] = {
            "success": True,
            "has_access": True,
            "message": f"Access granted to {EVENT_LOG_DATABASE}"
        }
        conn.close()
    except Exception as e:
        results[EVENT_LOG_DATABASE] = {
            "success": False,
            "has_access": False,
            "message": str(e)
        }
   
    # Check all databases in DATABASES list
    for db_name in DATABASES:
        try:
            conn = get_db_connection(db_name)
            cursor = conn.cursor()
            cursor.execute("SELECT 1 as test")
            result = cursor.fetchone()
           
            # Get table count
            cursor.execute("""
                SELECT COUNT(*) as table_count
                FROM INFORMATION_SCHEMA.TABLES
                WHERE TABLE_TYPE = 'BASE TABLE'
            """)
            table_count = cursor.fetchone()[0]
           
            results[db_name] = {
                "success": True,
                "has_access": True,
                "message": f"Access granted to {db_name}",
                "table_count": table_count
            }
            conn.close()
        except Exception as e:
            results[db_name] = {
                "success": False,
                "has_access": False,
                "message": str(e)
            }
   
    # Check METER_DATABASE
    try:
        conn = get_db_connection(METER_DATABASE)
        cursor = conn.cursor()
        cursor.execute("SELECT 1 as test")
        result = cursor.fetchone()
        results[METER_DATABASE] = {
            "success": True,
            "has_access": True,
            "message": f"Access granted to {METER_DATABASE}"
        }
        conn.close()
    except Exception as e:
        results[METER_DATABASE] = {
            "success": False,
            "has_access": False,
            "message": str(e)
        }
   
    # Calculate summary
    total = len(results)
    accessible = sum(1 for r in results.values() if r.get("has_access", False))
    inaccessible = total - accessible
   
    return {
        "summary": {
            "total_databases": total,
            "accessible": accessible,
            "inaccessible": inaccessible,
            "access_percentage": round((accessible / total) * 100, 2) if total > 0 else 0
        },
        "results": results,
        "timestamp": datetime.now().isoformat()
    }

@router.get("/get-history-record/{record_id}")
async def get_history_record(record_id: int):
    """
    Get detailed information about a specific history record
    """
    conn = None
    try:
        conn = get_db_connection(EVENT_LOG_DATABASE)
        cursor = conn.cursor()
       
        cursor.execute(f"""
            SELECT
                MDMRecId,
                MDMLogTagNo,
                MDMLogType,
                MDMRecFromTime,
                MDMLogToTime,
                MDMLogCorrectedTime,
                MDMActualValue,
                MDMCorrectedValue,
                Remark,
                Priority
            FROM {DATA_RECORD_TABLE}
            WHERE MDMRecId = ?
        """, (record_id,))
       
        record = cursor.fetchone()
       
        if not record:
            raise HTTPException(status_code=404, detail="Record not found")
       
        # Convert to dictionary
        columns = [column[0] for column in cursor.description]
        record_dict = dict(zip(columns, record))
       
        # Format dates
        date_fields = ["MDMRecFromTime", "MDMLogToTime", "MDMLogCorrectedTime"]
        for field in date_fields:
            if record_dict.get(field) and isinstance(record_dict[field], datetime):
                record_dict[field] = record_dict[field].isoformat()
       
        # Add meter name
        tag_no = record_dict.get("MDMLogTagNo")
        meter_name = "Unknown Meter"
        if tag_no:
            try:
                meter_conn = get_db_connection(METER_DATABASE)
                meter_cursor = meter_conn.cursor()
                meter_cursor.execute(f"""
                    SELECT MeterName
                    FROM {METER_TABLE}
                    WHERE TagNo = ?
                """, (tag_no,))
                meter_result = meter_cursor.fetchone()
                if meter_result:
                    meter_name = meter_result[0]
                meter_conn.close()
            except:
                meter_name = f"Tag {tag_no}"
       
        record_dict["meter_name"] = meter_name
       
        # Add log type name
        log_type = record_dict.get("MDMLogType")
        if log_type:
            record_dict["log_type_name"] = log_type_manager.get_type_name(log_type)
       
        return {
            "success": True,
            "data": record_dict
        }
       
    except HTTPException:
        raise
    except Exception as e:
        logging.error(f"Error fetching history record: {e}")
        raise HTTPException(status_code=500, detail=f"Error fetching record: {str(e)}")
    finally:
        if conn:
            conn.close()

@router.get("/get-table-info/{tag_no}")
async def get_table_info(tag_no: int):
    try:
        # Calculate database and table based on tag number
        db_index = (tag_no - 1) // 10 + 1
        database_name = f"DTVS_HISTORY{db_index}"
        table_name = f"S1N{tag_no}"
        column_name = f"{table_name}_KWH_VAL0"
       
        # Check if database and table exist
        try:
            conn = get_db_connection(database_name)
            cursor = conn.cursor()
           
            # Check if table exists
            cursor.execute("""
                SELECT COUNT(*)
                FROM INFORMATION_SCHEMA.TABLES
                WHERE TABLE_NAME = ?
            """, (table_name,))
           
            table_exists = cursor.fetchone()[0] > 0
           
            # Check if column exists
            column_exists = False
            if table_exists:
                cursor.execute("""
                    SELECT COUNT(*)
                    FROM INFORMATION_SCHEMA.COLUMNS
                    WHERE TABLE_NAME = ? AND COLUMN_NAME = ?
                """, (table_name, column_name))
                column_exists = cursor.fetchone()[0] > 0
           
            # Get column information
            columns_info = []
            if table_exists:
                cursor.execute("""
                    SELECT
                        COLUMN_NAME,
                        DATA_TYPE,
                        IS_NULLABLE,
                        CHARACTER_MAXIMUM_LENGTH,
                        COLUMN_DEFAULT
                    FROM INFORMATION_SCHEMA.COLUMNS
                    WHERE TABLE_NAME = ?
                    ORDER BY ORDINAL_POSITION
                """, (table_name,))
               
                for row in cursor.fetchall():
                    columns_info.append({
                        "name": row[0],
                        "data_type": row[1],
                        "is_nullable": row[2],
                        "max_length": row[3],
                        "default_value": row[4]
                    })
           
            conn.close()
           
            return {
                "success": True,
                "tag_no": tag_no,
                "database": database_name,
                "table": table_name,
                "column": column_name,
                "table_exists": table_exists,
                "column_exists": column_exists,
                "columns": columns_info,
                "description": f"Tag {tag_no} belongs to {database_name}.{table_name}"
            }
           
        except Exception as e:
            logging.error(f"Error checking table info: {e}")
            return {
                "success": False,
                "error": str(e),
                "tag_no": tag_no,
                "database": database_name,
                "table": table_name,
                "column": column_name
            }
       
    except Exception as e:
        logging.error(f"Error getting table info: {e}")
        raise HTTPException(status_code=500, detail=f"Error getting table info: {str(e)}")

# Helper functions
def calculate_database_for_tag(tag_no: int) -> str:
    """
    Calculate which database a tag belongs to.
    Adjust this logic based on your actual database structure.
    """
    # Example: If you have 10 tags per database
    db_index = (tag_no - 1) // 10 + 1
    database_name = f"DTVS_HISTORY{db_index}"
   
    # Log for debugging
    logging.info(f"Tag {tag_no} → Database {database_name}")
   
    return database_name

def calculate_table_for_tag(tag_no: int) -> str:
    """Calculate table name for a tag"""
    return f"S1N{tag_no}"

def calculate_column_for_tag(tag_no: int) -> str:
    """Calculate column name for a tag"""
    table_name = calculate_table_for_tag(tag_no)
    return f"{table_name}_KWH_VAL0"

def generate_event_hash(tag_number: int, event_type: int, from_time: datetime,
                       to_time: datetime, prev_value: float, curr_value: float) -> str:
    """
    Generate a unique hash for an event to prevent duplicates.
    Rounds time to nearest 15 minutes and values to 2 decimal places.
    """
    # Round times to nearest 15 minutes
    from_rounded = from_time.replace(minute=(from_time.minute // 15) * 15, second=0, microsecond=0)
    to_rounded = to_time.replace(minute=(to_time.minute // 15) * 15, second=0, microsecond=0)
   
    # Round values to 2 decimal places
    prev_rounded = round(prev_value, 2)
    curr_rounded = round(curr_value, 2)
   
    # Create hash key
    hash_input = f"{tag_number}|{event_type}|{from_rounded}|{to_rounded}|{prev_rounded}|{curr_rounded}"
    return hashlib.md5(hash_input.encode()).hexdigest()