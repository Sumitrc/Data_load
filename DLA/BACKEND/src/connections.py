import pyodbc
from src.parse_config import parse_config
from databricks import sql
import configparser
from src.custom_logger import get_logger
import snowflake.connector
from google.cloud import bigquery
logger = get_logger()


def sap_sapsqlserver_connection(config_path):
    """
    Creates a connection to SAP SQL Server using credentials from config.

    Parameters
    ----------
    config_path : str
        Path to configuration file

    Returns
    -------
    pyodbc.Connection
        Active SQL Server connection
    """

    try:
        # Load configuration
        parsed_config = parse_config(filename=config_path)

        # Retrieve SQL Server credentials
        sql_config = parsed_config["sapsqlserver"]

        server = sql_config["server_name"]
        user = sql_config["user"]
        password = sql_config["password"]
        database = sql_config["database"]
        port = sql_config.get("port", "1433")

        # Build ODBC connection string
        conn_str = (
            f"DRIVER={{ODBC Driver 17 for SQL Server}};"
            f"SERVER={server},{port};"
            f"DATABASE={database};"
            f"UID={user};"
            f"PWD={password};"
            f"TrustServerCertificate=yes;"
        )
        logger.info("Connecting to SAP SQL Server...")
        print("Connecting to SAP SQL Server...")

        conn = pyodbc.connect(conn_str)

        logger.info("Connected to SAP SQL Server.")
        print("Connected to SAP SQL Server.")

        return conn

    except KeyError as e:
        logger.info(f"Missing SQL Server config key: {e}")
        raise KeyError(f"Missing SQL Server config key: {e}")

    except pyodbc.Error as e:
        logger.info(f"SQL Server connection failed: {str(e)}")
        raise Exception(f"SQL Server connection failed: {str(e)}")

    except Exception as e:
        logger.info(f"Unexpected error connecting to SQL Server: {str(e)}")
        raise Exception(f"Unexpected error connecting to SQL Server: {str(e)}")


def databricks_connection(config_path):
    """
    Creates a connection to Databricks SQL warehouse.

    Parameters
    ----------
    config_path : str
        Path to configuration file

    Returns
    -------
    databricks.sql.Connection
        Active Databricks connection
    """

    try:
        config = configparser.ConfigParser()
        config.read(config_path)

        server_hostname = config["databricks"]["server_hostname"]
        http_path = config["databricks"]["http_path"]
        access_token = config["databricks"]["access_token"]

        conn = sql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=access_token
        )

        logger.info("Connected to databricks")
        print("Connected to databricks")

        return conn

    except KeyError as e:
        logger.info(f"Missing Databricks config key: {e}")
        raise KeyError(f"Missing Databricks config key: {e}")

    except Exception as e:
        logger.info(f"Failed to connect to Databricks: {str(e)}")
        raise Exception(f"Failed to connect to Databricks: {str(e)}")

def snowflake_connection(config_path):
    """
    Creates a connection to Snowflake.
    """

    try:
        config = configparser.ConfigParser()
        config.read(config_path)

        sf = config["snowflake"]
        account = sf["account"].strip()
        user = sf["user"].strip()
        password = sf["password"].strip()
        warehouse = sf["warehouse"].strip()
        database = sf["database"].strip()
        schema = sf["stage_schema"].strip()

        conn = snowflake.connector.connect(
            account=account,
            user=user,
            password=password,
            warehouse=warehouse,
            database=database,
            schema=schema
        )

        return conn

    except KeyError as e:
        raise KeyError(f"Missing Snowflake config key: {e}")

    except Exception as e:
        raise Exception(f"Failed to connect to Snowflake: {str(e)}")

def bigquery_connection(config_path):
    """    Creates a connection to BigQuery.
"""

    config = parse_config(config_path)
    bq_cfg = config["bigquery"]

    client = bigquery.Client.from_service_account_json(
        bq_cfg["service_account_json"],
        project=bq_cfg["project"]
    )

    return client

def get_Source_connection(config_path, source_type):
    """
    Returns connection object for the specified source system.
    """

    try:
        if source_type == "sapsqlserver":
            Source_Conn = sap_sapsqlserver_connection(config_path)
            return Source_Conn
        else:
            logger.info(f"Unsupported source type: {source_type}")
            raise ValueError(f"Unsupported source type: {source_type}")

    except Exception as e:
        logger.info(f"Error creating source connection: {str(e)}")
        raise Exception(f"Error creating source connection: {str(e)}")


def get_Target_connection(config_path, Target_type):
    """
    Returns connection object for the specified target system.
    """

    try:
        if Target_type == "databricks":
            Target_conn = databricks_connection(config_path)
            return Target_conn
        elif Target_type == "snowflake":
            Target_conn = snowflake_connection(config_path)
            return Target_conn
        elif Target_type == "bigquery":
            Target_conn = bigquery_connection(config_path)
            return Target_conn
        else:
            logger.info(f"Unsupported target type: {Target_type}")
            raise ValueError(f"Unsupported target type: {Target_type}")

    except Exception as e:
        logger.info(f"Error creating target connection: {str(e)}")
        raise Exception(f"Error creating target connection: {str(e)}")