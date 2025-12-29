# utils/database_utils.py
import re
import pyodbc
from typing import List, Tuple, Optional
import logging

from config.db_config import get_connection

def execute_query(database_name: str, query: str, params: Tuple = (), commit: bool = False):
    conn = None
    try:
        conn = get_connection(database_name)
        cursor = conn.cursor()
        cursor.execute("SET LOCK_TIMEOUT 5000")
        cursor.execute(query, params)

        if query.strip().upper().startswith("SELECT"):
            results = cursor.fetchall()
        else:
            results = cursor.rowcount

        if commit:
            conn.commit()
        else:
            conn.rollback()

        return results

    except Exception as e:
        logging.error(f"Database error in {database_name}: {e}")
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()

def execute_safe_update(database_name: str, table_name: str, seq_num: int,
                       column_name: str, new_value: float,
                       expected_old_value: float = None) -> bool:
    conn = None
    try:
        conn = get_connection(database_name)
        cursor = conn.cursor()

        if expected_old_value is not None:
            query = f"""
                UPDATE {table_name} WITH (UPDLOCK, ROWLOCK, NOWAIT)
                SET {column_name} = ?
                WHERE sequence_number = ?
                AND {column_name} = ?
            """
            params = (new_value, seq_num, expected_old_value)
        else:
            query = f"""
                UPDATE {table_name} WITH (UPDLOCK, ROWLOCK, NOWAIT)
                SET {column_name} = ?
                WHERE sequence_number = ?
            """
            params = (new_value, seq_num)

        cursor.execute(query, params)
        rows_updated = cursor.rowcount
        conn.commit()

        if rows_updated == 0:
            return False

        logging.debug(f"Successfully updated row {seq_num} in {table_name}")
        return True

    except pyodbc.OperationalError as e:
        if "Lock request timeout" in str(e) or "deadlocked" in str(e).lower():
            logging.debug(f"Row {seq_num} in {table_name} is locked by another transaction")
            if conn:
                conn.rollback()
            return False
        else:
            logging.error(f"Database error updating {table_name} row {seq_num}: {e}")
            if conn:
                conn.rollback()
            raise
    except Exception as e:
        logging.error(f"Error updating {table_name} row {seq_num}: {e}")
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            conn.close()

def get_tables_from_database(database_name: str) -> List[str]:
    try:
        conn = get_connection(database_name)
        cursor = conn.cursor()
       
        cursor.execute("""
            SELECT TABLE_NAME
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_TYPE = 'BASE TABLE'
            AND TABLE_SCHEMA = 'dbo'
            AND TABLE_NAME NOT LIKE 'sys%'
            AND TABLE_NAME NOT LIKE 'MS%'
            ORDER BY TABLE_NAME
        """)
       
        results = cursor.fetchall()
        conn.close()
       
        tables = [row[0] for row in results]
        return tables
       
    except Exception as e:
        logging.error(f"Error getting tables from {database_name}: {e}")
        return []

def table_has_column(database_name: str, table_name: str, column_name: str) -> bool:
    try:
        conn = get_connection(database_name)
        cursor = conn.cursor()
       
        cursor.execute("""
            SELECT COUNT(*)
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_NAME = ? AND COLUMN_NAME = ?
        """, (table_name, column_name))
       
        result = cursor.fetchone()
        conn.close()
       
        has_column = result[0] > 0
        return has_column
       
    except Exception as e:
        logging.error(f"Error checking column {column_name} in {table_name}: {e}")
        return False

def extract_tag_number(table_name: str) -> int:
    numbers = re.findall(r'\d+', table_name)
    return int(numbers[-1]) if numbers else None

def get_table_columns(database_name: str, table_name: str) -> List[str]:
    """Get all column names for a table"""
    try:
        conn = get_connection(database_name)
        cursor = conn.cursor()
       
        cursor.execute("""
            SELECT COLUMN_NAME
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_NAME = ?
            ORDER BY ORDINAL_POSITION
        """, (table_name,))
       
        results = cursor.fetchall()
        conn.close()
       
        columns = [row[0] for row in results]
        return columns
       
    except Exception as e:
        logging.error(f"Error getting columns for {table_name}: {e}")
        return []

def get_column_data_type(database_name: str, table_name: str, column_name: str) -> str:
    """Get the data type of a column"""
    try:
        conn = get_connection(database_name)
        cursor = conn.cursor()
       
        cursor.execute("""
            SELECT DATA_TYPE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_NAME = ? AND COLUMN_NAME = ?
        """, (table_name, column_name))
       
        result = cursor.fetchone()
        conn.close()
       
        if result:
            return result[0].lower()
        return 'unknown'
       
    except Exception as e:
        logging.error(f"Error getting data type for column {column_name} in {table_name}: {e}")
        return 'unknown'