# config/db_config.py
import pyodbc
from config.settings import SERVER_NAME

def get_connection(database_name: str) -> pyodbc.Connection:
    """
    Establish a database connection using Windows Authentication.
    """
    try:
        connection_string = (
            f"DRIVER={{ODBC Driver 17 for SQL Server}};"
            f"SERVER={SERVER_NAME};"
            f"DATABASE={database_name};"
            f"Trusted_Connection=yes;"
        )
        
        conn = pyodbc.connect(connection_string)
        return conn
        
    except Exception as e:
        raise Exception(f"Failed to connect to database {database_name}: {str(e)}")