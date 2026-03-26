import pandas as pd
from src.connections import databricks_connection
from src.connections import sap_sapsqlserver_connection
from src.parse_config import parse_config
from src.custom_logger import get_logger
logger = get_logger()


def create_databricks_objects(
        Source_Conn,
        target_conn, 
        config_path, 
        mapping_path, 
        database, 
        schema, 
        table
):
    """
    Creates a Databricks Delta table based on the schema of a SQL Server table.

    Parameters
    ----------
    Source_Conn : SQL Server connection
    target_conn : Databricks connection
    config_path : Path to configuration file
    mapping_path : Path to datatype mapping CSV
    database : Source database name
    schema : Source schema name
    table : Source table name
    """

    try:
        
        # Load configuration and get Databricks catalog
        config = parse_config(config_path)
        db_cfg = config["databricks"]
        catalog = db_cfg["catalog"]

        # Query to fetch column metadata from SQL Server
        query = f"""
        SELECT 
            COLUMN_NAME,
            DATA_TYPE
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_CATALOG = '{database}'
        AND TABLE_SCHEMA = '{schema}'
        AND TABLE_NAME = '{table}'
        ORDER BY ORDINAL_POSITION
        """

        # Retrieve schema information
        columns_df = pd.read_sql(query, Source_Conn)

        logger.info(f"Retrieved source table schema:\n{columns_df}")
        print("Retrieved source table schema:")
        print(columns_df)

        print("\n===== SOURCE SCHEMA (SQL SERVER) =====")
        for _, row in columns_df.iterrows():
            print(f"{row['COLUMN_NAME']}  -->  {row['DATA_TYPE']}")

        
        # Load datatype mapping file
        mapping = pd.read_csv(mapping_path)

        # Create datatype mapping dictionary
        mapping_dict = dict(
            zip(
                mapping["SQLSERVER"].str.lower(),
                mapping["DATABRICKS"]
            )
        )   
        # print("\n===== DATATYPE MAPPING (SQL -> DATABRICKS) =====")
        # for k, v in mapping_dict.items():
        #     print(f"{k}  -->  {v}")

        columns = []

        # Build column definitions for Databricks
        for _, col in columns_df.iterrows():
            col_name = col["COLUMN_NAME"].replace("/", "_")
            dtype = col["DATA_TYPE"].lower()

            # Default to STRING if datatype mapping not found
            db_type = mapping_dict.get(dtype, "STRING")

            # print(f"[TRANSFORM] {col['COLUMN_NAME']} ({dtype}) --> {col_name} ({db_type})")
            # logger.info(f"[TRANSFORM] {col['COLUMN_NAME']} ({dtype}) --> {col_name} ({db_type})")
            columns.append(f"{col_name} {db_type}")

        column_sql = ",\n".join(columns)

        # print("\n===== FINAL DATABRICKS TABLE SCHEMA =====")
        # print(column_sql)
        # logger.info("===== FINAL DATABRICKS TABLE SCHEMA =====")
        # logger.info(column_sql)

        # Replace invalid characters in table name
        safe_table = table.replace("/", "_")

        # SQL statements for creating catalog, schema, and table
        managed_location = db_cfg["managed_location"]
        

        Create_catalog = f"""
        CREATE CATALOG IF NOT EXISTS {catalog}
        MANAGED LOCATION '{managed_location}'
        """     
        Create_Schema = f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema};"

        create_Table = f"""
        CREATE TABLE IF NOT EXISTS {catalog}.{schema}.{safe_table} (
        {column_sql}
        )
        USING DELTA
        """

        # Execute table creation in Databricks
        cursor = target_conn.cursor()

        cursor.execute(Create_catalog)
        cursor.execute(f"USE CATALOG {catalog}")
        cursor.execute(Create_Schema)

        logger.info(f"Creating Databricks table for {table}")
        print(f"Creating Table {table}")
        cursor.execute(create_Table)

        cursor.close()

        logger.info(f"Databricks table created: {catalog}.{schema}.{table}")
        print(f"Table created: {catalog}.{schema}.{table}")

        return True

    except FileNotFoundError:
        logger.info(f"Mapping file not found: {mapping_path}")
        raise FileNotFoundError(f"Mapping file not found: {mapping_path}")

    except pd.errors.DatabaseError as e:
        logger.info(f"SQL Server query failed: {str(e)}")
        raise Exception(f"SQL Server query failed: {str(e)}")

    except Exception as e:
        logger.info(f"Error creating Databricks table: {str(e)}")
        raise Exception(f"Error creating Databricks table: {str(e)}")
    

def create_snowflake_objects(
    Source_Conn,
    target_conn,
    config_path,
    mapping_path,
    database,
    schema,
    table
):
    """
    Creates Snowflake objects:
    - Database
    - Schema
    - Table
    - External Stage (using storage integration)
    """
 
    try:
        # Load config
        config = parse_config(config_path)
        sf_cfg = config["snowflake"]
 
        sf_database = sf_cfg["database"]
        sf_schema = sf_cfg["stage_schema"]

        aws_key = sf_cfg["aws_key"]
        aws_secret = sf_cfg["aws_secret"]
        s3_bucket = sf_cfg["s3_bucket"]

        s3_url = f"s3://{s3_bucket}/"
        stage_name = "external_s3_stage"
        
        # Fetch SQL Server schema
        query = f"""
        SELECT 
            COLUMN_NAME,
            DATA_TYPE
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_CATALOG = '{database}'
        AND TABLE_SCHEMA = '{schema}'
        AND TABLE_NAME = '{table}'
        ORDER BY ORDINAL_POSITION
        """
 
        columns_df = pd.read_sql(query, Source_Conn)
 
        logger.info(f"Retrieved source schema:\n{columns_df}")
        print(columns_df)
 
        # Load mapping
        mapping = pd.read_csv(mapping_path)

        # 🔥 CLEAN DATA (VERY IMPORTANT)
        mapping["SQLSERVER"] = mapping["SQLSERVER"].astype(str).str.strip().str.lower()
        mapping["SNOWFLAKE"] = mapping["SNOWFLAKE"].astype(str).str.strip()
 
        mapping_dict = dict(
            zip(
                mapping["SQLSERVER"],
                mapping["SNOWFLAKE"]
            )
        )
 
        columns = []
 
        for _, col in columns_df.iterrows():
            col_name = col["COLUMN_NAME"].replace("/", "_")
            dtype = col["DATA_TYPE"].lower()
 
            sf_type = mapping_dict.get(dtype, "STRING")

            # 🚨 FAIL FAST (IMPORTANT)
            if sf_type is None or sf_type.lower() == "nan":
                logger.warning(f"Missing mapping for {dtype}, defaulting to STRING")
                raise Exception(f"Missing datatype mapping for: {dtype}")
 
            columns.append(f"{col_name} {sf_type}")
 
        column_sql = ",\n".join(columns)
 
        safe_table = table.replace("/", "_")
 
        cursor = target_conn.cursor()

        logger.info(f"Creating snwoflake Database {sf_database} ")
        
        # ✅ Create DB 
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {sf_database}")

        cursor.execute(f"USE DATABASE {sf_database}")

        # ✅ Create staging schema
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {sf_database}.{sf_schema}")

        stage_full_name = f"{sf_database}.{sf_schema}.{stage_name}"

        create_stage_sql = f"""
        CREATE OR REPLACE STAGE {stage_full_name}
        URL = '{s3_url}'
        CREDENTIALS = (
            AWS_KEY_ID = '{aws_key}'
            AWS_SECRET_KEY = '{aws_secret}'
        )
        FILE_FORMAT = (TYPE = PARQUET)
        """
        logger.info(f"Creating Stage {stage_name} at {s3_url}")
        print(f"Creating Stage {stage_name}")
        
               

        cursor.execute(f"SHOW STAGES LIKE '{stage_name}' IN SCHEMA {sf_database}.{sf_schema}")
        result = cursor.fetchall()

        if not result:
            cursor.execute(create_stage_sql)
            logger.info(f"Stage {stage_name} created")
            print(f"Stage {stage_name} created")
        # else:
        #     logger.info(f"Stage {stage_name} already exists")
        #     print(f"Stage {stage_name} already exists, skipping")

        # ✅ Create target schema (from metadata)
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {sf_database}.{schema}")
        
 
        # ✅ Create Table
        create_table_sql = f"""
        CREATE OR REPLACE TABLE {sf_database}.{schema}.{safe_table} (
        {column_sql}
        )
        """
 
        logger.info(f"Creating Snowflake table {safe_table}")
        print(f"Creating Table {safe_table}")
 
        cursor.execute(create_table_sql)
 
 
        cursor.close()
 
        logger.info("Snowflake objects created successfully")
        print("Snowflake objects created successfully")
 
        return True
 
    except Exception as e:
        logger.info(f"Error creating Snowflake objects: {str(e)}")
        raise Exception(f"Error creating Snowflake objects: {str(e)}")