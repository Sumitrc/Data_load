from typing import Any as any, Tuple
from pyspark.sql import SparkSession, DataFrame  # type: ignore[import]
from pyspark.sql.utils import AnalysisException  # type: ignore[import]
import boto3
from botocore.client import BaseClient
from botocore.exceptions import BotoCoreError, ClientError

import snowflake.connector
from snowflake.connector.connection import SnowflakeConnection
from snowflake.connector.errors import Error
import pyodbc


from elt.src.parse_config import parse_config

import logging

# Set up the global logger
# logger = logging.getLogger(__name__)
logger = logging.getLogger("data_accelerator")

from databricks import sql
from databricks.sql.exc import OperationalError


def data_conn(config_path: str, configfile: str):
    """
    Creates a Databricks SQL connection.

    Params:
        config_path (str): The path to the configuration file.

    Returns:
        databricks.sql.client.Connection: A Databricks SQL connection object.

    Raises:
        Exception: If any error occurs during the creation of the Databricks connection.
    """
    try:
        # Parse the configuration file
        parsed_config = parse_config(config_path, configfile=configfile, src_db_type=None, cloud_type=None,
                                     target_type='databricks')

        # Extract Databricks parameters
        server_hostname = parsed_config['databricks']['server_hostname']
        http_path = parsed_config['databricks']['http_path']
        access_token = parsed_config['databricks']['access_token']

        # Establish Databricks connection
        conn = sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=access_token
        )

        logger.info("Databricks connection established.")
        return conn

    except OperationalError as error:
        logger.exception(f"Error occurred while establishing Databricks connection: {error}")
        raise Exception(f"Error occurred while establishing Databricks connection: {error}")


def snow_conn(config_path: str, configfile: str) -> SnowflakeConnection:
    """
    Creates a Snowflake connection.

    Params:
        config_path (str): The path to the configuration file.

    Returns:
        SnowflakeConnection: A Snowflake connection object.

    Raises:
        Exception: If any error occurs during the creation of the Snowflake connection.
    """
    try:
        # Parse the configuration file to get Snowflake connection parameters
        parsed_config = parse_config(config_path, configfile=configfile, src_db_type=None, cloud_type=None,
                                     target_type='snowflake')

        # Extracting Snowflake parameters from parsed_config dictionary
        snowflake_account = parsed_config['snowflake']['account']
        snowflake_user = parsed_config['snowflake']['user']
        snowflake_password = parsed_config['snowflake']['password']
        snowflake_role = parsed_config['snowflake']['role']
        snowflake_warehouse = parsed_config['snowflake']['warehouse']
        snowflake_database = parsed_config['snowflake']['database']

        # rsa_private_key = parsed_config['rsa']['rsa_private_key']
        # rsa_password = parsed_config['rsa']['rsa_password']

        from cryptography.hazmat.backends import default_backend
        from cryptography.hazmat.primitives import serialization



        # Establishing Snowflake connection using extracted Snowflake parameters
        snowflake_conn = snowflake.connector.connect(
            account=snowflake_account,
            user=snowflake_user,
            # private_key=private_key_bytes,
            password=snowflake_password,
            role=snowflake_role,
            warehouse=snowflake_warehouse,
            database=snowflake_database
        )

        # Print a message indicating successful connection
        logger.info("Snowflake connection established.")

        # Return the Snowflake connection object
        return snowflake_conn

    except Error as error:
        # Raise an exception if any error occurs
        logger.exception(f"Error occurred while establishing Snowflake connection: {error}")
        raise Exception(f"Error occurred while establishing Snowflake connection: {error}")


def query_execution(spark: SparkSession, src_db_type: str, query: str, config_path: str, configfile: str) -> DataFrame:
    """
    Executes a query on a specified source database and returns the result as a Spark DataFrame.

    Params:
        spark: SparkSession object
        src_db_type (str): The name of the source database (e.g., "sqlserver", "postgresql", "mongodb", "mysql").
        query (str): The SQL query.
        config_path (str): The path to the configuration file.

    Returns:
        DataFrame: A DataFrame containing the query results.

    Raises:
        ValueError: If the source database name is not supported.
        Exception: If any error occurs during the execution of the query.
    """
    print('query execution started')
    try:
        # Parse the configuration file to get database connection parameters

        parsed_config = parse_config(config_path, configfile=configfile, src_db_type=src_db_type)

        if src_db_type.lower() == "sqlserver":
            # Extract parameters for SQL Server
            sql_server_name = parsed_config[src_db_type.lower()]['server_name']
            sql_server_user = parsed_config[src_db_type.lower()]['user']
            sql_server_password = parsed_config[src_db_type.lower()]['password']
            sql_server_database = parsed_config[src_db_type.lower()]['database_name']

            print('SQL Server query execution started')

            base_jdbc_url = f"jdbc:sqlserver://{sql_server_name}:1433;databaseName={sql_server_database}"

            try:
                # 🔹 Try secure TLS connection first
                sql_server_options = {
                    "url": f"{base_jdbc_url};encrypt=true;trustServerCertificate=true;",
                    "user": sql_server_user,
                    "password": sql_server_password,
                    "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
                }

                print("Attempting secure (TLS) connection...")
                result = spark.read \
                    .format("jdbc") \
                    .options(**sql_server_options) \
                    .option("query", query) \
                    .load()

            except Exception as e:
                error_msg = str(e)
                if "TLS10" in error_msg or "SSLHandshakeException" in error_msg:
                    print("⚠️ Secure connection failed due to TLS version mismatch. Retrying with encrypt=false...")
                    sql_server_options["url"] = f"{base_jdbc_url};encrypt=false;trustServerCertificate=true;"
                    result = spark.read \
                        .format("jdbc") \
                        .options(**sql_server_options) \
                        .option("query", query) \
                        .load()
                else:
                    # Raise other exceptions normally
                    raise

            print("✅ SQL Server connection successful.")



        else:
            # Handle invalid database type
            logger.error(f"Unsupported source database: {src_db_type}")
            raise ValueError(f"Unsupported source database: {src_db_type}")

        return result

    except (AnalysisException, Exception) as error:
        # Raise an exception if any error occurs
        logger.exception(f"Error executing query: {error}")
        raise Exception(f"Error executing query: {error}")


def sqlserver_conn(config_path: str, configfile: str):
    parsed_config = parse_config(config_path, configfile=configfile, src_db_type='sqlserver')

    server = parsed_config['sqlserver']['server_name']
    database = parsed_config['sqlserver']['database_name']
    username = parsed_config['sqlserver']['user']
    password = parsed_config['sqlserver']['password']

    conn_str = (
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={server};"
        f"DATABASE={database};"
        f"UID={username};"
        f"PWD={password};"
        "Encrypt=yes;TrustServerCertificate=yes"
    )

    try:
        connection = pyodbc.connect(conn_str)
        logger.info("SQL Server connection established for DDL operations.")
        return connection
    except Exception as e:
        logger.exception(f"Failed to establish SQL Server connection for DDL: {e}")
        raise


def execute_ddl_sql(sql_text: str, config_path: str, configfile: str) -> None:
    """
    Helper function to execute arbitrary DDL SQL using pyodbc for SQL Server.
    """
    parsed_config = parse_config(config_path, configfile=configfile, src_db_type='sqlserver')
    server = parsed_config['sqlserver']['server_name']
    database = parsed_config['sqlserver']['database_name']
    username = parsed_config['sqlserver']['user']
    password = parsed_config['sqlserver']['password']

    connection_string = (
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={server};DATABASE={database};UID={username};PWD={password};"
        "Encrypt=yes;TrustServerCertificate=yes"
    )

    try:
        with pyodbc.connect(connection_string) as conn, conn.cursor() as cursor:
            cursor.execute(sql_text)
            conn.commit()
        logger.info("DDL executed successfully.")
    except Exception as e:
        logger.error(f"Failed to execute DDL: {e}")
        raise



def aws_s3_client(config_path: str, configfile: str) -> Tuple[BaseClient, str]:
    """
    Creates an AWS S3 client.

    Params:
        config_path (str): The path to the configuration file.

    Returns:
        (BaseClient, str): A tuple containing the S3 client and the bucket name.

    Raises:
        Exception: If any error occurs during the creation of the S3 client.
    """
    try:
        # Parse the configuration file to get S3 connection parameters
        parsed_config = parse_config(config_path, configfile=configfile, cloud_type='aws')

        # Extracting S3 parameters from parsed_config dictionary
        aws_access_key_id = parsed_config['aws']['aws_access_key_id']
        aws_secret_access_key = parsed_config['aws']['aws_secret_access_key']
        bucket_name = parsed_config['aws']['s3_bucket_name']
        aws_region = parsed_config['aws']['aws_region']

        # Create the S3 client using the retrieved configuration parameters
        client = boto3.client(
            service_name="s3",
            aws_access_key_id=aws_access_key_id,
            aws_secret_access_key=aws_secret_access_key,
            region_name=aws_region
        )

        return client, bucket_name

    except (BotoCoreError, ClientError) as error:
        # Raise an exception if any error occurs
        logger.exception(f"Error creating S3 client: {error}")
        raise Exception(f"Error creating S3 client: {error}")


def query_execution_raw(sql, src_db_type, config_path, configfile):
    """
    Executes raw SQL (UPDATE/INSERT/DELETE) on SQL Server.
    Used for IncrementalControl table updates.
    """

    from elt.src.parse_config import parse_config
    parsed = parse_config(config_path, configfile, src_db_type)

    server = parsed["sqlserver"]["server_name"]
    user = parsed["sqlserver"]["user"]
    password = parsed["sqlserver"]["password"]
    database = parsed["sqlserver"]["database_name"]
    port = parsed["sqlserver"]["port"]

    conn_str = (
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={server},{port};"
        f"DATABASE={database};"
        f"UID={user};"
        f"PWD={password}"
    )

    conn = pyodbc.connect(conn_str)
    cursor = conn.cursor()

    cursor.execute(sql)
    conn.commit()

    cursor.close()
    conn.close()

    return True

# ------------------------------------------------------------------
# TARGET CONTROL TABLE HELPERS
# ------------------------------------------------------------------
def get_target_type(config_path: str, configfile: str) -> str:
    """
    Determine target type from config file.
    Tries explicit target parses first, then fallback detection.
    """

    # Try Databricks explicitly
    try:
        parsed_config = parse_config(
            config_path,
            configfile=configfile,
            src_db_type=None,
            cloud_type=None,
            target_type="databricks"
        )
        if "databricks" in parsed_config:
            return "databricks"
    except Exception:
        pass

    # Try Snowflake explicitly
    try:
        parsed_config = parse_config(
            config_path,
            configfile=configfile,
            src_db_type=None,
            cloud_type=None,
            target_type="snowflake"
        )
        if "snowflake" in parsed_config:
            return "snowflake"
    except Exception:
        pass

    # Final fallback
    try:
        parsed_config = parse_config(config_path, configfile=configfile)
        if "databricks" in parsed_config:
            return "databricks"
        if "snowflake" in parsed_config:
            return "snowflake"
    except Exception:
        pass

    raise ValueError(f"Unable to determine target type from config file: {configfile}")

# ------------------------

def ensure_incremental_control_table_target(config_path: str, configfile: str, target_type: str = None):
    """
    Create IncrementalControl table in target if it does not exist.
    """
    target_type = target_type or get_target_type(config_path, configfile)

    if target_type.lower() == "snowflake":
        conn = snow_conn(config_path, configfile)
        cur = conn.cursor()
        try:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS IncrementalControl (
                    TableName STRING,
                    LastRunTimestamp TIMESTAMP_NTZ,
                    Status STRING,
                    LastRunLSN STRING,
                    FullLoadDone INTEGER
                )
            """)
            conn.commit()
            logger.info("IncrementalControl ensured in Snowflake target.")
        finally:
            cur.close()
            conn.close()

    elif target_type.lower() == "databricks":
        conn = data_conn(config_path, configfile)
        cur = conn.cursor()
        try:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS IncrementalControl (
                    TableName STRING,
                    LastRunTimestamp TIMESTAMP,
                    Status STRING,
                    LastRunLSN STRING,
                    FullLoadDone INT
                )
            """)
            logger.info("IncrementalControl ensured in Databricks target.")
        finally:
            cur.close()
            conn.close()

    else:
        raise ValueError(f"Unsupported target type for control table creation: {target_type}")


def get_last_run_timestamp_target(
    table_name: str,
    config_path: str,
    configfile: str,
    target_type: str = None
) -> str:
    """
    Read LastRunTimestamp from target IncrementalControl table.
    Returns default backdated timestamp when record not found.
    """
    target_type = target_type or get_target_type(config_path, configfile)
    ensure_incremental_control_table_target(config_path, configfile, target_type)

    if target_type.lower() == "snowflake":
        conn = snow_conn(config_path, configfile)
        cur = conn.cursor()
        try:
            cur.execute("""
                SELECT LastRunTimestamp
                FROM IncrementalControl
                WHERE TableName = %s
            """, (table_name,))
            row = cur.fetchone()
            if row and row[0]:
                return row[0].strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            return "1900-01-01 00:00:00.000"
        finally:
            cur.close()
            conn.close()

    elif target_type.lower() == "databricks":
        conn = data_conn(config_path, configfile)
        cur = conn.cursor()
        try:
            cur.execute(f"""
                SELECT LastRunTimestamp
                FROM IncrementalControl
                WHERE TableName = '{table_name}'
            """)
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

    else:
        raise ValueError(f"Unsupported target type: {target_type}")


def update_last_run_timestamp_target(
    table_name: str,
    timestamp_value: str,
    status: str,
    config_path: str,
    configfile: str,
    target_type: str = None,
    full_load_done: int = 1,
    last_run_lsn: str = None
):
    """
    Upsert control record in target IncrementalControl table.
    """
    target_type = target_type or get_target_type(config_path, configfile)
    ensure_incremental_control_table_target(config_path, configfile, target_type)

    if target_type.lower() == "snowflake":
        conn = snow_conn(config_path, configfile)
        cur = conn.cursor()
        try:
            merge_sql = f"""
                MERGE INTO IncrementalControl tgt
                USING (
                    SELECT
                        '{table_name}' AS TableName,
                        TO_TIMESTAMP_NTZ('{timestamp_value}') AS LastRunTimestamp,
                        '{status}' AS Status,
                        {f"'{last_run_lsn}'" if last_run_lsn else "NULL"} AS LastRunLSN,
                        {full_load_done} AS FullLoadDone
                ) src
                ON tgt.TableName = src.TableName
                WHEN MATCHED THEN UPDATE SET
                    tgt.LastRunTimestamp = src.LastRunTimestamp,
                    tgt.Status = src.Status,
                    tgt.LastRunLSN = src.LastRunLSN,
                    tgt.FullLoadDone = src.FullLoadDone
                WHEN NOT MATCHED THEN INSERT (
                    TableName, LastRunTimestamp, Status, LastRunLSN, FullLoadDone
                )
                VALUES (
                    src.TableName, src.LastRunTimestamp, src.Status, src.LastRunLSN, src.FullLoadDone
                )
            """
            cur.execute(merge_sql)
            conn.commit()
            logger.info(f"IncrementalControl updated in Snowflake for {table_name}.")
        finally:
            cur.close()
            conn.close()

    elif target_type.lower() == "databricks":
        conn = data_conn(config_path, configfile)
        cur = conn.cursor()
        try:
            merge_sql = f"""
                MERGE INTO IncrementalControl tgt
                USING (
                    SELECT
                        '{table_name}' AS TableName,
                        TIMESTAMP('{timestamp_value}') AS LastRunTimestamp,
                        '{status}' AS Status,
                        {f"'{last_run_lsn}'" if last_run_lsn else "NULL"} AS LastRunLSN,
                        {full_load_done} AS FullLoadDone
                ) src
                ON tgt.TableName = src.TableName
                WHEN MATCHED THEN UPDATE SET
                    tgt.LastRunTimestamp = src.LastRunTimestamp,
                    tgt.Status = src.Status,
                    tgt.LastRunLSN = src.LastRunLSN,
                    tgt.FullLoadDone = src.FullLoadDone
                WHEN NOT MATCHED THEN INSERT (
                    TableName, LastRunTimestamp, Status, LastRunLSN, FullLoadDone
                )
                VALUES (
                    src.TableName, src.LastRunTimestamp, src.Status, src.LastRunLSN, src.FullLoadDone
                )
            """
            cur.execute(merge_sql)
            logger.info(f"IncrementalControl updated in Databricks for {table_name}.")
        finally:
            cur.close()
            conn.close()

    else:
        raise ValueError(f"Unsupported target type: {target_type}")


# ------------------------------------------------------------------
# BACKWARD-COMPATIBILITY WRAPPERS
# ------------------------------------------------------------------

def update_last_run_timestamp_sqlserver(
    table_name: str,
    timestamp_value: str,
    status: str,
    config_path: str,
    configfile: str
):
    """
    Backward-compatible wrapper.
    Now updates target control table instead of source SQL Server.
    """
    update_last_run_timestamp_target(
        table_name=table_name,
        timestamp_value=timestamp_value,
        status=status,
        config_path=config_path,
        configfile=configfile
    )


def get_last_run_timestamp_sqlserver(table_name: str, config_path: str, configfile: str) -> str:
    """
    Backward-compatible wrapper.
    Now reads from target control table instead of source SQL Server.
    """
    return get_last_run_timestamp_target(
        table_name=table_name,
        config_path=config_path,
        configfile=configfile
    )
