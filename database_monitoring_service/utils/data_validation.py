# utils/data_validation.py

def is_float(value):
    """Check if a value can be converted to float"""
    try:
        float(value)
        return True
    except (ValueError, TypeError):
        return False

def check_duplicate_interval_log(tag_number: int, log_type: int, from_time: datetime,
                               to_time: datetime, corrected_value: float,
                               request_id: Optional[str] = None) -> bool:
    """Check if an interval correction has already been logged"""
    try:
        from utils.database_utils import execute_query
        from config.settings import EVENT_LOG_DATABASE, DATA_INTERVAL_RECORD_TABLE_LOG
        
        conn = None
        try:
            from config.db_config import get_connection
            conn = get_connection(EVENT_LOG_DATABASE)
            cursor = conn.cursor()
           
            # Check within a 5-minute window for similar corrections
            time_window = 5  # minutes
           
            query = f"""
                SELECT COUNT(*)
                FROM {DATA_INTERVAL_RECORD_TABLE_LOG}
                WHERE MDMLogTagNo = ?
                AND MDMLogType = ?
                AND ABS(DATEDIFF(MINUTE, MDMRecFromTime, ?)) <= ?
                AND ABS(DATEDIFF(MINUTE, MDMLogToTime, ?)) <= ?
                AND ABS(CAST(MDMCorrectedValue AS FLOAT) - ?) < 0.01
            """
           
            if request_id:
                query += " AND Remark LIKE ?"
                cursor.execute(query, (tag_number, log_type, from_time, time_window,
                                     to_time, time_window, corrected_value, f"%REQ_ID:{request_id}%"))
            else:
                cursor.execute(query, (tag_number, log_type, from_time, time_window,
                                     to_time, time_window, corrected_value))
           
            result = cursor.fetchone()
            conn.close()
           
            return result[0] > 0 if result else False
           
        except Exception as e:
            logging.error(f"Error checking duplicate interval log: {e}")
            return False
        finally:
            if conn:
                conn.close()
    except Exception as e:
        logging.error(f"Error in check_duplicate_interval_log: {e}")
        return False