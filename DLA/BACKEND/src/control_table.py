from src.custom_logger import get_logger
from datetime import datetime

logger = get_logger()

# ---------------------------------------------------
# SAFE SQL VALUE
# ---------------------------------------------------
def safe_sql_value(value):
    if value is None:
        return "NULL"

    if isinstance(value, datetime):
        return f"'{value.strftime('%Y-%m-%d %H:%M:%S')}'"

    if isinstance(value, str):
        value = value.replace("'", "''")  # escape quotes
        return f"'{value}'"

    return value


# ===================================================
# SNOWFLAKE FUNCTIONS
# ===================================================

def create_control_table_snowflake(conn):
    cursor = conn.cursor()
    try:
        query = """
        CREATE TABLE IF NOT EXISTS EH6.EXT_STAGE_SCHEMA.PipelineRunControl (
            run_id STRING,
            run_timestamp TIMESTAMP,
            source_system STRING,
            cloud STRING,
            target_system STRING,
            database_name STRING,
            schema_name STRING,
            table_name STRING,
            source_row_count INTEGER,
            target_row_count INTEGER,
            load_type STRING,
            s3_path STRING,
            start_time TIMESTAMP,
            end_time TIMESTAMP,
            duration_seconds FLOAT,
            status STRING,
            error_message STRING
        )
        """
        cursor.execute(query)
        logger.info("Snowflake control table ready")

    finally:
        cursor.close()


def insert_table_log_snowflake(conn, log):
    cursor = conn.cursor()
    try:
        query = f"""
        INSERT INTO EH6.EXT_STAGE_SCHEMA.PipelineRunControl (
            run_id, run_timestamp, source_system, cloud, target_system,
            database_name, schema_name, table_name,
            source_row_count, target_row_count,load_type, s3_path,
            start_time, end_time, duration_seconds,
            status, error_message
        )
        VALUES (
            {safe_sql_value(log.get("run_id"))},
            {safe_sql_value(log.get("run_timestamp"))},
            {safe_sql_value(log.get("source_system"))},
            {safe_sql_value(log.get("cloud"))},
            {safe_sql_value(log.get("target_system"))},
            {safe_sql_value(log.get("database_name"))},
            {safe_sql_value(log.get("schema_name"))},
            {safe_sql_value(log.get("table_name"))},
            {safe_sql_value(log.get("source_row_count"))},
            {safe_sql_value(log.get("target_row_count"))},
            {safe_sql_value(log.get("load_type"))},
            {safe_sql_value(log.get("s3_path"))},
            {safe_sql_value(log.get("start_time"))},
            {safe_sql_value(log.get("end_time"))},
            {safe_sql_value(log.get("duration_seconds"))},
            {safe_sql_value(log.get("status"))},
            {safe_sql_value(log.get("error_message"))}
        )
        """
        cursor.execute(query)
        logger.info(f"Inserted into Snowflake control table: {log['table_name']}")

    finally:
        cursor.close()


# ===================================================
# DATABRICKS FUNCTIONS
# ===================================================

def create_control_table_databricks(conn):
    cursor = conn.cursor()
    try:
        cursor.execute("USE CATALOG eh6")
        cursor.execute("USE SCHEMA ext_stage_schema")

        query = """
        CREATE TABLE IF NOT EXISTS eh6.ext_stage_schema.PipelineRunControl (
            run_id STRING,
            run_timestamp TIMESTAMP,
            source_system STRING,
            cloud STRING,
            target_system STRING,
            database_name STRING,
            schema_name STRING,
            table_name STRING,
            source_row_count BIGINT,
            target_row_count BIGINT,
            load_type STRING,
            s3_path STRING,
            start_time TIMESTAMP,
            end_time TIMESTAMP,
            duration_seconds DOUBLE,
            status STRING,
            error_message STRING
        )
        USING DELTA
        """
        cursor.execute(query)
        logger.info("Databricks control table ready")

    finally:
        cursor.close()


def insert_table_log_databricks(conn, log):
    cursor = conn.cursor()
    try:
        cursor.execute("USE CATALOG eh6")
        cursor.execute("USE SCHEMA ext_stage_schema")

        query = f"""
        INSERT INTO eh6.ext_stage_schema.PipelineRunControl (
            run_id, run_timestamp, source_system, cloud, target_system,
            database_name, schema_name, table_name,
            source_row_count, target_row_count,load_type, s3_path,
            start_time, end_time, duration_seconds,
            status, error_message
        )
        VALUES (
            {safe_sql_value(log.get("run_id"))},
            {safe_sql_value(log.get("run_timestamp"))},
            {safe_sql_value(log.get("source_system"))},
            {safe_sql_value(log.get("cloud"))},
            {safe_sql_value(log.get("target_system"))},
            {safe_sql_value(log.get("database_name"))},
            {safe_sql_value(log.get("schema_name"))},
            {safe_sql_value(log.get("table_name"))},
            {safe_sql_value(log.get("source_row_count"))},
            {safe_sql_value(log.get("target_row_count"))},
            {safe_sql_value(log.get("load_type"))},
            {safe_sql_value(log.get("s3_path"))},
            {safe_sql_value(log.get("start_time"))},
            {safe_sql_value(log.get("end_time"))},
            {safe_sql_value(log.get("duration_seconds"))},
            {safe_sql_value(log.get("status"))},
            {safe_sql_value(log.get("error_message"))}
        )
        """
        cursor.execute(query)
        logger.info(f"Inserted into Databricks control table: {log['table_name']}")

    finally:
        cursor.close()