import pyodbc
from src.parse_config import parse_config
from databricks import sql
import configparser

def sap_sapsqlserver_connection(config_path):

    # Load config
    parsed_config = parse_config(
        filename=config_path
    )

    # Since section becomes lowercase
    sql_config = parsed_config["sapsqlserver"]

    server = sql_config["server_name"]
    user = sql_config["user"]
    password = sql_config["password"]
    database = sql_config["database"]
    port = sql_config.get("port", "1433")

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


def databricks_connection(config_path):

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


def get_Source_connection(config_path, source_type):

    if source_type == "sapsqlserver":
        Source_Conn = sap_sapsqlserver_connection(config_path)
        return Source_Conn
    
def get_Target_connection(config_path, Target_type):

    if Target_type == "databricks":
        Target_conn = databricks_connection(config_path)
        return Target_conn
