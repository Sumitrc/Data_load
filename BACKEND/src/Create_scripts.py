import pandas as pd
from src.parse_config import parse_config
from src.custom_logger import get_logger
from google.cloud import bigquery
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

        #For Azure Databricks Use MANAGED Location
        # managed_location = db_cfg["managed_location"]
        

        # Create_catalog = f"""
        # CREATE CATALOG IF NOT EXISTS {catalog}
        # MANAGED LOCATION '{managed_location}'
        # """     

        # SQL statements for creating catalog, schema, and table
        Create_catalog = f"""
        CREATE CATALOG IF NOT EXISTS {catalog}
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
    
    finally:
        cursor.close()
        logger.info("Cursor closed successfully")
    

def create_snowflake_objects(
    Source_Conn,
    cloud,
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

        # Fix 2: Safety check
        if columns_df.empty:
            raise Exception(f"Schema not found for {schema}.{table}")

        # -------------------------------
        # DB Names
        # -------------------------------
        raw_db = f"{sf_database}_RAW".upper()
        tgt_db = f"{sf_database}_TGT".upper()
        schema = schema.upper()
        safe_table = table.replace("/", "_").upper()

        stage_name = f"external_{cloud}_stage"
        stage_full_name = f"{raw_db}.{sf_schema}.{stage_name}"

        if cloud == "aws":
            aws_cfg = config["aws"]
            aws_key = aws_cfg["aws_access_key_id"]
            aws_secret = aws_cfg["aws_secret_access_key"]
            s3_bucket = aws_cfg["s3_bucket_name"]

            s3_url = f"s3://{s3_bucket}/"
            

            create_stage_sql = f"""
                    CREATE STAGE IF NOT EXISTS {stage_full_name}
                    URL = '{s3_url}'
                    CREDENTIALS = (
                        AWS_KEY_ID = '{aws_key}'
                        AWS_SECRET_KEY = '{aws_secret}'
                    )
                    FILE_FORMAT = (TYPE = PARQUET)
                    """

        elif cloud == "azure":
            azure_cfg = config["azure"]
            AZURE_SAS_TOKEN = azure_cfg["azure_sas_token"]
            container_name = azure_cfg["container_name"]
            storage_account = azure_cfg["storage_account"]

            create_stage_sql = f"""
                    CREATE STAGE IF NOT EXISTS {stage_full_name}
                    URL = 'azure://{storage_account}.blob.core.windows.net/{container_name}'
                    CREDENTIALS = (
                        AZURE_SAS_TOKEN = '?{AZURE_SAS_TOKEN}'
                    )
                    FILE_FORMAT = (TYPE = PARQUET);
                    """
            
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
                logger.info(f"Missing mapping for {dtype}, defaulting to STRING")
                raise Exception(f"Missing datatype mapping for: {dtype}")
 
            columns.append(f"{col_name} {sf_type}")
 
        column_sql = ",\n".join(columns)

        # -------------------------------
        # RAW Columns
        # -------------------------------
        raw_columns = columns + [
            "SOFT_DELETE NUMBER(1) DEFAULT 0",
            "LOAD_TS TIMESTAMP DEFAULT CURRENT_TIMESTAMP"
        ]
        raw_columns_sql = ",\n".join(raw_columns)

        # -------------------------------
        # TGT Columns
        # -------------------------------
        tgt_columns = columns + [
            "INSERT_TIMESTAMP TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
            "UPDATE_TIMESTAMP TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
            "DELETE_TIMESTAMP TIMESTAMP DEFAULT NULL",
            "IS_DELETED NUMBER(1) DEFAULT 0"
        ]
        tgt_columns_sql = ",\n".join(tgt_columns)

 
        cursor = target_conn.cursor()

        logger.info(f"Creating snwoflake Database {sf_database} ")
        
        # -------------------------------
        # Create Databases
        # -------------------------------
        logger.info(f"Creating RAW DB: {raw_db}")
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {raw_db}")

        logger.info(f"Creating TGT DB: {tgt_db}")
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {tgt_db}")

        # -------------------------------
        # Create Schemas
        # -------------------------------
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {raw_db}.{sf_schema}")
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {raw_db}.{schema}")
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {tgt_db}.{schema}")

        
        # -------------------------------
        # Create Stage (in RAW DB)
        # -------------------------------
        logger.info(f"Creating Stage: {stage_full_name}")
        cursor.execute(create_stage_sql)

        # -------------------------------
        # Create RAW Table
        # -------------------------------
        create_raw_sql = f"""
        CREATE TABLE IF NOT EXISTS {raw_db}.{schema}.{safe_table} (
        {raw_columns_sql}
        )
        """

        logger.info(f"Creating RAW table {raw_db}.{schema}.{safe_table}")
        cursor.execute(create_raw_sql)

        # -------------------------------
        # Create TGT Table
        # -------------------------------
        create_tgt_sql = f"""
        CREATE TABLE IF NOT EXISTS {tgt_db}.{schema}.{safe_table} (
        {tgt_columns_sql}
        )
        """

        logger.info(f"Creating TGT table {tgt_db}.{schema}.{safe_table}")
        cursor.execute(create_tgt_sql)

        cursor.close()

        logger.info("RAW & TGT objects created successfully")

        return True

 
    except Exception as e:
        logger.info(f"Error creating Snowflake objects: {str(e)}")
        raise Exception(f"Error creating Snowflake objects: {str(e)}")
    
    


def create_bigquery_objects(
    source_conn,
    bq_client,
    config_path,
    mapping_path,
    database,
    schema,
    table
):

    try:

        logger.info(f"Creating BigQuery objects for {schema}.{table}")

        # ---------------------------------------------
        # STEP 1 — Get Source Column Metadata
        # ---------------------------------------------
        query = f"""
        SELECT COLUMN_NAME, DATA_TYPE
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_CATALOG='{database}'
        AND TABLE_SCHEMA='{schema}'
        AND TABLE_NAME='{table}'
        """

        df = pd.read_sql(query, source_conn)

        # ---------------------------------------------
        # STEP 2 — Load Datatype Mapping
        # ---------------------------------------------
        mapping = pd.read_csv(mapping_path)

        mapping_dict = dict(
            zip(
                mapping["SQLSERVER"].str.lower(),
                mapping["BIGQUERY"]
            )
        )

        # ---------------------------------------------
        # STEP 3 — Build BigQuery Schema
        # ---------------------------------------------
        fields = []

        for _, row in df.iterrows():
            col = row["COLUMN_NAME"]
            dtype = str(row["DATA_TYPE"]).lower()

            bq_type = mapping_dict.get(dtype, "STRING")

            fields.append(
                bigquery.SchemaField(col, bq_type)
            )

        # ---------------------------------------------
        # STEP 4 — CREATE DATASET IF NOT EXISTS
        # ---------------------------------------------
        config = parse_config(config_path)
        bq_cfg = config["bigquery"]

        dataset_id = schema
        dataset_ref = f"{bq_client.project}.{dataset_id}"

        dataset = bigquery.Dataset(dataset_ref)
        dataset.location = bq_cfg.get("dataset_location", "US")

        bq_client.create_dataset(dataset, exists_ok=True)

        logger.info(f"Dataset ready: {dataset_ref}")

        # ---------------------------------------------
        # STEP 5 — CREATE TABLE IF NOT EXISTS
        # ---------------------------------------------
        table_id = f"{bq_client.project}.{dataset_id}.{table}"

        table_obj = bigquery.Table(
            table_id,
            schema=fields
        )

        bq_client.create_table(table_obj, exists_ok=True)

        logger.info(f"BigQuery table ready: {table_id}")

    except Exception as e:
        logger.error(f"BigQuery object creation failed: {str(e)}")
        raise