import pyodbc
from src.parse_config import parse_config
from databricks import sql
import configparser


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

        print("Connecting to SAP SQL Server...")

        conn = pyodbc.connect(conn_str)

        print("Connection successful")

        return conn

    except KeyError as e:
        raise KeyError(f"Missing SQL Server config key: {e}")

    except pyodbc.Error as e:
        raise Exception(f"SQL Server connection failed: {str(e)}")

    except Exception as e:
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

        return conn

    except KeyError as e:
        raise KeyError(f"Missing Databricks config key: {e}")

    except Exception as e:
        raise Exception(f"Failed to connect to Databricks: {str(e)}")


def get_Source_connection(config_path, source_type):
    """
    Returns connection object for the specified source system.
    """

    try:
        if source_type == "sapsqlserver":
            Source_Conn = sap_sapsqlserver_connection(config_path)
            return Source_Conn
        else:
            raise ValueError(f"Unsupported source type: {source_type}")

    except Exception as e:
        raise Exception(f"Error creating source connection: {str(e)}")


def get_Target_connection(config_path, Target_type):
    """
    Returns connection object for the specified target system.
    """

    try:
        if Target_type == "databricks":
            Target_conn = databricks_connection(config_path)
            return Target_conn
        else:
            raise ValueError(f"Unsupported target type: {Target_type}")

    except Exception as e:
        raise Exception(f"Error creating target connection: {str(e)}")