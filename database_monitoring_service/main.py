# main.py (updated)
import uvicorn
import threading
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from config.settings import (
    SCAN_DURATION_MINUTES, SCAN_INTERVAL_MINUTES,
    INTERVAL_TABLE_SCAN_DURATION_MINUTES, INTERVAL_TABLE_SCAN_INTERVAL_MINUTES
)
from services.monitoring_service import (
    continuous_monitoring, continuous_monitoring_interval_table
)
from api.endpoints import router
from utils.logging_utils import setup_logging

# Global state
running = True

@asynccontextmanager
async def lifespan(app: FastAPI):
    global running
    running = True
   
    # Start continuous monitoring for 150 tables
    monitoring_thread = threading.Thread(
        target=continuous_monitoring,
        args=(SCAN_DURATION_MINUTES, SCAN_INTERVAL_MINUTES),
        name="ContinuousMonitoringThread",
        daemon=True
    )
    monitoring_thread.start()
   
    # Start continuous monitoring for interval table
    interval_monitoring_thread = threading.Thread(
        target=continuous_monitoring_interval_table,
        args=(INTERVAL_TABLE_SCAN_DURATION_MINUTES, INTERVAL_TABLE_SCAN_INTERVAL_MINUTES),
        name="IntervalTableMonitoringThread",
        daemon=True
    )
    interval_monitoring_thread.start()
   
    logging.info("Database Monitoring Service started")
    logging.info(f"150 Tables Monitoring: Scan {SCAN_DURATION_MINUTES} min, Interval {SCAN_INTERVAL_MINUTES} min")
    logging.info(f"Interval Table Monitoring: Scan {INTERVAL_TABLE_SCAN_DURATION_MINUTES} min, Interval {INTERVAL_TABLE_SCAN_INTERVAL_MINUTES} min")
   
    yield
   
    running = False
    logging.info("Database Monitoring Service stopped")

def create_app():
    """Create and configure the FastAPI application"""
    # Setup logging
    setup_logging()
    
    # Create FastAPI app with lifespan
    app = FastAPI(
        title="Database Monitoring Service",
        description="Service for monitoring and validating database data quality",
        version="1.0.0",
        lifespan=lifespan
    )
    
    # Configure CORS
    origins = ["*"]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    
    # Include router with all endpoints
    app.include_router(router)
    
    return app

if __name__ == "__main__":
    app = create_app()
    
    logging.info("=" * 60)
    logging.info("DATABASE MONITORING SERVICE")
    logging.info("FastAPI running on http://localhost:8000")
    logging.info("=" * 60)
   
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        log_level="info"
    )