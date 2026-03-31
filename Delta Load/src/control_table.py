import snowflake.connector
from datetime import datetime
from typing import Any as any
from pyspark.sql import SparkSession  # type: ignore

from elt.src.parse_config import parse_config
from elt.src.connections import (
    query_execution,
    execute_ddl_sql,
    snow_conn,
    data_conn,
    get_target_type
)

import logging

logger = logging.getLogger("data_accelerator")


def _get_target_db_schema(config_path: str, configfile: str, src_db_type: str, target_type: str):
    parsed_config = parse_config(
        config_path,
        configfile=configfile,
        src_db_type=src_db_type,
        cloud_type=None,
        target_type=target_type
    )

    if target_type == 'snowflake':
        trg_database = parsed_config['snowflake']['database']
        trg_schema = parsed_config['snowflake']['schema']
        stg_database = parsed_config['snowflake'].get('stg_database', trg_database)
        stg_schema = parsed_config['snowflake'].get('stg_schema', trg_schema)
        return trg_database, trg_schema, stg_database, stg_schema

    elif target_type == 'databricks':
        trg_database = parsed_config['databricks']['database']
        trg_schema = parsed_config['databricks']['schema']
        if trg_database is None:
            raise ValueError("Catalog must be specified in databricks config as 'database' key.")
        return trg_database, trg_schema, trg_database, trg_schema

    else:
        raise ValueError(f"Unsupported target type: {target_type}")


def _get_target_connection(target_type: str, config_path: str, configfile: str):
    if target_type.lower() == "snowflake":
        return snow_conn(config_path, configfile)
    elif target_type.lower() == "databricks":
        return data_conn(config_path, configfile)
    else:
        raise ValueError(f"Unsupported target type: {target_type}")


def control_tbl(conn, src_db_type: str, target_type: str, config_path: str, configfile: str) -> None:
    """
    Creates PIPELINE_CONTROL_TABLE in target if it doesn't already exist.
    """
    trg_database, trg_schema, stg_database, stg_schema = _get_target_db_schema(
        config_path, configfile, src_db_type, target_type
    )

    cursor = conn.cursor()

    try:
        if target_type == 'databricks':
            cursor.execute(f"CREATE CATALOG IF NOT EXISTS {trg_database}")
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {trg_database}.{trg_schema}")
            logger.info(f"Catalog/schema ensured in Databricks: {trg_database}.{trg_schema}")

            check_table_sql = f"SHOW TABLES IN {trg_database}.{trg_schema} LIKE 'PIPELINE_CONTROL_TABLE'"
            cursor.execute(check_table_sql)
            table_exists = len(cursor.fetchall())

        elif target_type == 'snowflake':
            cursor.execute(f"CREATE DATABASE IF NOT EXISTS {trg_database}")
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {trg_database}.{trg_schema}")
            cursor.execute(f"CREATE DATABASE IF NOT EXISTS {stg_database}")
            cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {stg_database}.{stg_schema}")
            logger.info(f"Database/schema ensured in Snowflake target and staging.")

            check_table_sql = f"""
                SELECT COUNT(*)
                FROM {trg_database}.INFORMATION_SCHEMA.TABLES
                WHERE TABLE_SCHEMA = '{trg_schema.upper()}'
                  AND TABLE_NAME = 'PIPELINE_CONTROL_TABLE'
            """
            cursor.execute(check_table_sql)
            table_exists = cursor.fetchone()[0]

        else:
            raise ValueError(f"Unsupported target type: {target_type}")

        if table_exists == 0:
            if target_type == 'databricks':
                create_table_sql = f"""
                CREATE TABLE {trg_database}.{trg_schema}.PIPELINE_CONTROL_TABLE (
                    RUN_ID BIGINT GENERATED ALWAYS AS IDENTITY,
                    RUN_START TIMESTAMP,
                    RUN_END TIMESTAMP,
                    DURATION_IN_SEC DOUBLE,
                    SOURCE_DATABASE_NAME STRING,
                    SOURCE_SCHEMA_NAME STRING,
                    SOURCE_OBJECT_NAME STRING,
                    TARGET_DATABASE_NAME STRING,
                    TARGET_SCHEMA_NAME STRING,
                    TARGET_TABLE_NAME STRING,
                    TRIGGERED_BY STRING,
                    STATUS STRING,
                    ERROR_MESSAGE STRING,
                    ROWS_INSERTED BIGINT,
                    ROWS_UPDATED BIGINT,
                    MAX_TIMESTAMP TIMESTAMP,
                    CREATED_TIMESTAMP TIMESTAMP,
                    CREATED_BY STRING
                )
                """
            else:
                create_table_sql = f"""
                CREATE TABLE {trg_database}.{trg_schema}.PIPELINE_CONTROL_TABLE (
                    RUN_ID NUMBER NOT NULL autoincrement start 1 increment 1 order,
                    RUN_START TIMESTAMP_NTZ,
                    RUN_END TIMESTAMP_NTZ,
                    DURATION_IN_SEC FLOAT,
                    SOURCE_DATABASE_NAME VARCHAR,
                    SOURCE_SCHEMA_NAME VARCHAR,
                    SOURCE_OBJECT_NAME VARCHAR,
                    TARGET_DATABASE_NAME VARCHAR,
                    TARGET_SCHEMA_NAME VARCHAR,
                    TARGET_TABLE_NAME VARCHAR,
                    TRIGGERED_BY VARCHAR,
                    STATUS VARCHAR,
                    ERROR_MESSAGE VARCHAR,
                    ROWS_INSERTED NUMBER,
                    ROWS_UPDATED NUMBER,
                    MAX_TIMESTAMP TIMESTAMP_NTZ,
                    CREATED_TIMESTAMP TIMESTAMP_NTZ,
                    CREATED_BY VARCHAR
                )
                """
            cursor.execute(create_table_sql)
            logger.info("PIPELINE_CONTROL_TABLE created in target.")
        else:
            logger.info("PIPELINE_CONTROL_TABLE already exists in target.")
    finally:
        cursor.close()


def insrt_into_ctrl_tbl(
    target_conn,
    target_type: str,
    run_start: datetime,
    run_end: datetime,
    src_db_type: str,
    src_database_name: str,
    src_schema_name: str,
    src_tbl_name: str,
    trg_tbl_name: str,
    rows_upserted: list,
    error: str,
    status: str,
    max_timestamp: any,
    config_path: str,
    configfile: str
) -> None:
    """
    Inserts metadata about a pipeline run into target PIPELINE_CONTROL_TABLE.
    """
    parsed_config = parse_config(config_path, configfile, src_db_type, cloud_type=None, target_type=target_type)

    if target_type == 'snowflake':
        trg_database = parsed_config['snowflake']['database']
        trg_schema = parsed_config['snowflake']['schema']
    elif target_type == 'databricks':
        trg_database = parsed_config['databricks']['database']
        trg_schema = parsed_config['databricks']['schema']
    else:
        raise ValueError(f"Unsupported target type: {target_type}")

    cursor = target_conn.cursor()

    duration = run_end - run_start
    duration_in_sec = duration.total_seconds()

    rows_inserted = 0
    rows_updated = 0

    if rows_upserted and len(rows_upserted[0]) > 0:
        rows_inserted = rows_upserted[0][0]
        if len(rows_upserted[0]) > 1:
            rows_updated = rows_upserted[0][1]

    error_message = str(error).replace("'", "''") if error else ""
    max_timestamp = f"{max_timestamp}" if max_timestamp is not None else None

    if target_type == "snowflake":
        insrt_qry = f"""
            INSERT INTO {trg_database}.{trg_schema}.PIPELINE_CONTROL_TABLE
            (
                RUN_START, RUN_END, DURATION_IN_SEC, SOURCE_DATABASE_NAME, SOURCE_SCHEMA_NAME,
                SOURCE_OBJECT_NAME, TARGET_DATABASE_NAME, TARGET_SCHEMA_NAME, TARGET_TABLE_NAME,
                TRIGGERED_BY, STATUS, ERROR_MESSAGE, ROWS_INSERTED, ROWS_UPDATED,
                MAX_TIMESTAMP, CREATED_TIMESTAMP, CREATED_BY
            )
            VALUES (
                '{run_start}', '{run_end}', {duration_in_sec}, '{src_database_name}',
                '{src_schema_name}', '{src_tbl_name}', '{trg_database.upper()}', '{trg_schema.upper()}',
                '{trg_tbl_name.upper()}', CURRENT_ROLE(), '{status}', '{error_message}', {rows_inserted},
                {rows_updated}, {f"'{max_timestamp}'" if max_timestamp else 'NULL'}, CURRENT_TIMESTAMP, CURRENT_USER()
            )
        """
    else:
        insrt_qry = f"""
            INSERT INTO {trg_database}.{trg_schema}.PIPELINE_CONTROL_TABLE
            (
                RUN_START, RUN_END, DURATION_IN_SEC, SOURCE_DATABASE_NAME, SOURCE_SCHEMA_NAME,
                SOURCE_OBJECT_NAME, TARGET_DATABASE_NAME, TARGET_SCHEMA_NAME, TARGET_TABLE_NAME,
                TRIGGERED_BY, STATUS, ERROR_MESSAGE, ROWS_INSERTED, ROWS_UPDATED,
                MAX_TIMESTAMP, CREATED_TIMESTAMP, CREATED_BY
            )
            VALUES (
                '{run_start}', '{run_end}', {duration_in_sec}, '{src_database_name}',
                '{src_schema_name}', '{src_tbl_name}', '{trg_database}', '{trg_schema}',
                '{trg_tbl_name}', CURRENT_USER(), '{status}', '{error_message}', {rows_inserted},
                {rows_updated}, {f"TIMESTAMP('{max_timestamp}')" if max_timestamp else 'NULL'}, CURRENT_TIMESTAMP, CURRENT_USER()
            )
        """

    cursor.execute(insrt_qry)
    logger.info("Inserted row into PIPELINE_CONTROL_TABLE.")

    cursor.close()


def src_control_tbl(spark: SparkSession, src_db_type: str, target_type: str, config_path: str, configfile: str):
    """
    Old source control table creation retained only for backward compatibility.
    No-op now because control tables should live in target.
    """
    logger.info("src_control_tbl skipped. Control tables are maintained in target now.")


def insrt_into_src_ctrl_tbl(
    spark, src_db_type, run_id, run_start, run_end,
    duration_in_sec, source_database_name, source_schema_name, source_object_name,
    target_database_name, target_collection_name,
    status, error_message, rows_inserted,
    config_path, configfile
):
    """
    Backward-compatible wrapper retained to avoid breaking calls.
    Writes nothing to source. Control logging should happen in target.
    """
    logger.info("insrt_into_src_ctrl_tbl skipped. Source control table is no longer used.")


# ------------------------------------------------------------------
# PIPELINERUNCONTROL IN TARGET
# ------------------------------------------------------------------

def check_table_exists_target(table_name: str, config_path: str, configfile: str, target_type: str = None) -> bool:
    target_type = target_type or get_target_type(config_path, configfile)
    conn = _get_target_connection(target_type, config_path, configfile)
    cur = conn.cursor()

    try:
        trg_database, trg_schema, _, _ = _get_target_db_schema(config_path, configfile, "sqlserver", target_type)

        if target_type.lower() == "snowflake":
            cur.execute(f"""
                SELECT 1
                FROM {trg_database}.INFORMATION_SCHEMA.TABLES
                WHERE TABLE_SCHEMA = '{trg_schema.upper()}'
                  AND TABLE_NAME = '{table_name.upper()}'
            """)
            return cur.fetchone() is not None

        elif target_type.lower() == "databricks":
            cur.execute(f"SHOW TABLES IN {trg_database}.{trg_schema} LIKE '{table_name}'")
            return len(cur.fetchall()) > 0

        else:
            raise ValueError(f"Unsupported target type: {target_type}")
    finally:
        cur.close()
        conn.close()


def create_pipeline_run_control_table(config_path: str, configfile: str, target_type: str = None):
    """
    Create PipelineRunControl table in target instead of SQL Server source.
    """
    target_type = target_type or get_target_type(config_path, configfile)
    conn = _get_target_connection(target_type, config_path, configfile)
    cur = conn.cursor()

    try:
        trg_database, trg_schema, _, _ = _get_target_db_schema(config_path, configfile, "sqlserver", target_type)

        if target_type.lower() == "snowflake":
            cur.execute(f"CREATE DATABASE IF NOT EXISTS {trg_database}")
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {trg_database}.{trg_schema}")
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {trg_database}.{trg_schema}.PipelineRunControl (
                    RunId BIGINT AUTOINCREMENT START 1 INCREMENT 1,
                    PipelineRunId VARCHAR(100),
                    PipelineId VARCHAR(100),
                    PipelineName VARCHAR(200),
                    SourceType VARCHAR(50),
                    SourceDatabase VARCHAR(100),
                    SourceSchema VARCHAR(100),
                    SourceTable VARCHAR(100),
                    LoadType VARCHAR(30),
                    Status VARCHAR(30),
                    StartTime TIMESTAMP_NTZ,
                    EndTime TIMESTAMP_NTZ,
                    DurationSeconds INT,
                    RowsProcessed BIGINT,
                    LastRunTimestamp TIMESTAMP_NTZ,
                    Cloud VARCHAR(50),
                    CloudLocation VARCHAR(500),
                    ErrorMessage VARCHAR
                )
            """)
        else:
            cur.execute(f"CREATE CATALOG IF NOT EXISTS {trg_database}")
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {trg_database}.{trg_schema}")
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {trg_database}.{trg_schema}.PipelineRunControl (
                    RunId BIGINT GENERATED ALWAYS AS IDENTITY,
                    PipelineRunId STRING,
                    PipelineId STRING,
                    PipelineName STRING,
                    SourceType STRING,
                    SourceDatabase STRING,
                    SourceSchema STRING,
                    SourceTable STRING,
                    LoadType STRING,
                    Status STRING,
                    StartTime TIMESTAMP,
                    EndTime TIMESTAMP,
                    DurationSeconds INT,
                    RowsProcessed BIGINT,
                    LastRunTimestamp TIMESTAMP,
                    Cloud STRING,
                    CloudLocation STRING,
                    ErrorMessage STRING
                )
            """)
        logger.info("PipelineRunControl ensured in target.")
    finally:
        cur.close()
        conn.close()


def insert_pipeline_run_start(
    PipelineRunId,
    pipeline_id,
    source_type,
    database,
    schema,
    table,
    load_type,
    cloud,
    cloud_location,
    pipeline_name=None,
    config_path=None,
    configfile=None,
    target_type=None
) -> int:
    """
    Insert run-start record into target PipelineRunControl and return RunId.
    """
    target_type = target_type or get_target_type(config_path, configfile)
    create_pipeline_run_control_table(config_path, configfile, target_type)

    conn = _get_target_connection(target_type, config_path, configfile)
    cur = conn.cursor()

    try:
        trg_database, trg_schema, _, _ = _get_target_db_schema(config_path, configfile, source_type, target_type)

        if target_type.lower() == "snowflake":
            cur.execute(f"""
                INSERT INTO {trg_database}.{trg_schema}.PipelineRunControl (
                    PipelineRunId, PipelineId, PipelineName, SourceType, SourceDatabase,
                    SourceSchema, SourceTable, LoadType, Status, StartTime, Cloud, CloudLocation
                )
                VALUES (
                    '{PipelineRunId}', '{pipeline_id}', {f"'{pipeline_name}'" if pipeline_name else 'NULL'},
                    '{source_type}', '{database}', '{schema}', '{table}', '{load_type}',
                    'STARTED', CURRENT_TIMESTAMP(), '{cloud}', '{cloud_location}'
                )
            """)
            cur.execute("SELECT LAST_QUERY_ID()")
            query_id = cur.fetchone()[0]
            cur.execute(f"""
                SELECT RunId
                FROM {trg_database}.{trg_schema}.PipelineRunControl
                ORDER BY StartTime DESC
                LIMIT 1
            """)
            row = cur.fetchone()
            return int(row[0]) if row else 0

        else:
            cur.execute(f"""
                INSERT INTO {trg_database}.{trg_schema}.PipelineRunControl (
                    PipelineRunId, PipelineId, PipelineName, SourceType, SourceDatabase,
                    SourceSchema, SourceTable, LoadType, Status, StartTime, Cloud, CloudLocation
                )
                VALUES (
                    '{PipelineRunId}', '{pipeline_id}', {f"'{pipeline_name}'" if pipeline_name else 'NULL'},
                    '{source_type}', '{database}', '{schema}', '{table}', '{load_type}',
                    'STARTED', CURRENT_TIMESTAMP(), '{cloud}', '{cloud_location}'
                )
            """)
            cur.execute(f"""
                SELECT RunId
                FROM {trg_database}.{trg_schema}.PipelineRunControl
                ORDER BY StartTime DESC
                LIMIT 1
            """)
            row = cur.fetchone()
            return int(row[0]) if row else 0

    finally:
        cur.close()
        conn.close()



def update_pipeline_run_end(
    run_id,
    status,
    rows_processed,
    last_run_ts,
    error_message,
    config_path,
    configfile,
    target_type=None
):
    target_type = target_type or get_target_type(config_path, configfile)
    conn = _get_target_connection(target_type, config_path, configfile)
    cur = conn.cursor()

    try:
        trg_database, trg_schema, _, _ = _get_target_db_schema(
            config_path, configfile, "sqlserver", target_type
        )

        if error_message:
            escaped_error = str(error_message).replace("'", "''")
            error_sql = f"'{escaped_error}'"
        else:
            error_sql = "NULL"

        if last_run_ts:
            ts_sql = f"'{last_run_ts}'"
        else:
            ts_sql = "NULL"
        control_tbl_name = "PipelineRunControl"
        cur.execute(f"""
            UPDATE {trg_database}.{trg_schema}.{control_tbl_name}
            SET
                Status = '{status}',
                EndTime = CURRENT_TIMESTAMP(),
                DurationSeconds = DATEDIFF(SECOND, StartTime, CURRENT_TIMESTAMP()),
                RowsProcessed = {rows_processed if rows_processed is not None else 0},
                LastRunTimestamp = {ts_sql},
                ErrorMessage = {error_sql}
            WHERE RunId = {run_id}
        """)
        logger.info(f"Updated PipelineRunControl for RunId={run_id}")
    finally:
        cur.close()
        conn.close()


def get_last_success_run_timestamp(
    pipeline_id: str,
    source_type: str,
    database: str,
    schema: str,
    table: str,
    config_path: str,
    configfile: str,
    target_type: str = None
) -> str:
    """
    Return LastRunTimestamp from latest SUCCESS run in target.
    """
    target_type = target_type or get_target_type(config_path, configfile)
    create_pipeline_run_control_table(config_path, configfile, target_type)

    conn = _get_target_connection(target_type, config_path, configfile)
    cur = conn.cursor()

    try:
        trg_database, trg_schema, _, _ = _get_target_db_schema(config_path, configfile, source_type, target_type)

        query = f"""
            SELECT LastRunTimestamp
            FROM {trg_database}.{trg_schema}.PipelineRunControl
            WHERE PipelineId = '{pipeline_id}'
              AND SourceType = '{source_type}'
              AND SourceDatabase = '{database}'
              AND SourceSchema = '{schema}'
              AND SourceTable = '{table}'
              AND LoadType = 'TIMESTAMP'
              AND Status = 'SUCCESS'
              AND LastRunTimestamp IS NOT NULL
            ORDER BY EndTime DESC
            LIMIT 1
        """

        cur.execute(query)
        row = cur.fetchone()

        if row and row[0]:
            try:
                return row[0].strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            except Exception:
                return str(row[0])

        return "1900-01-01 00:00:00.000"

    finally:
        cur.close()
        conn.close()


# backward compatibility alias
def check_table_exists_sqlserver(
    table_name: str,
    config_path: str,
    configfile: str,
    target_type: str = None
) -> bool:
    """
        Old function name retained.
        Now checks in target instead of SQL Server source.
        """

    return check_table_exists_target(
        table_name,
        config_path,
        configfile,
        target_type=target_type
    )
