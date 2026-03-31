"""
Data Load Module

Handles loading parquet data from cloud storage into:
    - Databricks Delta Tables
    - Snowflake Tables
"""

from src.parse_config import parse_config
from src.custom_logger import get_logger
from google.cloud import bigquery

logger = get_logger()


# -------------------------------------------------------------------
# Load from S3 to Databricks
# -------------------------------------------------------------------

def load_s3_to_databricks(
    target_conn,
    config_path: str,
    s3_path: str,
    schema: str,
    table_name: str,
    primary_keys 
) -> bool:
    """
    Load Parquet data from S3 into Databricks Delta table using COPY INTO.

    Args:
        config_path (str): Path to config file
        s3_path (str): S3 folder path
        schema (str): Databricks schema
        table_name (str): Table name

    Returns:
        bool: True if load successful
    """
    try:
        config = parse_config(config_path)
        catalog = config["databricks"]["catalog"]

        aws_cfg = config["aws"]
        s3_bucket = aws_cfg["s3_bucket_name"]
        s3_url = f"s3://{s3_bucket}/"

        safe_table = table_name.replace("/", "_")
        full_table = f"{catalog}.{schema}.{safe_table}"

        copy_sql = f"""
        COPY INTO {full_table}
        FROM '{s3_url}{s3_path}'
        FILEFORMAT = PARQUET
        FORMAT_OPTIONS ('mergeSchema' = 'true')
        COPY_OPTIONS ('force' = 'true')
        """

        logger.info(f"Loading data into Databricks table {full_table}")

        conn = target_conn

        with conn.cursor() as cursor:
            cursor.execute(copy_sql)
            result = cursor.fetchall()

        # 🔥 VALIDATION (CRITICAL)
        if not result:
            logger.info("COPY INTO returned no result")
            raise Exception("COPY INTO returned no result")

        total_rows = 0

        for row in result:
            # Databricks COPY INTO returns:
            # (file, rows_loaded, ...)
            file_name = row[0]
            rows_loaded = row[1]

            logger.info(f"File: {file_name}, Rows Loaded: {rows_loaded}")

            if rows_loaded == 0:
                logger.error(f"No rows loaded for file: {file_name}")
                raise Exception(f"No rows loaded for file: {file_name}")

            total_rows += rows_loaded

        logger.info({
            "event": "databricks_load_complete",
            "table": full_table,
            "rows_loaded": total_rows,
            "status": "SUCCESS"
        })
        logger.info("Databricks COPY INTO completed successfully")
        return True

    except Exception as e:
        logger.error(f"Databricks load failed: {str(e)}")
        raise


# -------------------------------------------------------------------
# Load from S3 to Snowflake
# -------------------------------------------------------------------

def load_s3_to_snowflake(
    target_conn,
    config_path: str,
    s3_path: str,
    schema: str,
    table_name: str,
    primary_keys
) -> bool:
    """
    Load Parquet data from S3 into Snowflake using COPY INTO.

    Args:
        config_path (str)
        s3_path (str)
        schema (str)
        table_name (str)

    Returns:
        bool
    """
    try:
        config = parse_config(config_path)
        sf_cfg = config["snowflake"]

        database = sf_cfg["database"]
        stg_schema = sf_cfg["stage_schema"]
        stage = f"{database}_raw.{stg_schema}.EXTERNAL_AWS_STAGE"

        safe_table = table_name.replace("/", "_")
        full_table = f"{database}_raw.{schema}.{safe_table}"

        copy_sql = f"""
        COPY INTO {full_table}
        FROM @{stage}/{s3_path}
        FILE_FORMAT = (TYPE = PARQUET)
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        """

        logger.info(f"Loading data into Snowflake table {full_table}")

               

        conn = target_conn
        

        with conn.cursor() as cursor:
            cursor.execute(copy_sql)
            result = cursor.fetchall()

        

        # 🔥 VALIDATION BLOCK (CRITICAL)
        if not result:
            logger.info("COPY INTO returned no result")
            raise Exception("COPY INTO returned no result")

        total_rows_loaded = 0

        for row in result:
            # Snowflake COPY result structure:
            # (file, status, rows_parsed, rows_loaded, errors_seen, ...)
            file_name = row[0]
            status = row[1]
            rows_parsed = row[2]
            rows_loaded = row[3]
            errors_seen = row[4]

            logger.info(
                f"File: {file_name}, Status: {status}, "
                f"Parsed: {rows_parsed}, Loaded: {rows_loaded}, Errors: {errors_seen}"
            )

            if rows_loaded == 0:
                logger.error(f"Critical failure: No rows loaded for {file_name}")
                raise Exception(f"Critical failure: No rows loaded for {file_name}")

            if errors_seen > 0:
                logger.info(
                    f"Non-critical issues: {errors_seen} errors in {file_name}"
                )

            total_rows_loaded += rows_loaded

        columns = get_table_columns(conn, database, schema, safe_table)


        merge_raw_to_target(conn,database, schema, safe_table, primary_keys, columns) 

        
        logger.info({
            "event": "snowflake_load_complete",
            "table": full_table,
            "rows_loaded": total_rows_loaded,
            "status": "SUCCESS"
        })
        logger.info("Snowflake COPY INTO completed successfully")
        return True

    except Exception as e:
        logger.error(f"Snowflake load failed: {str(e)}")
        raise

def get_table_columns(conn, database, schema, table):

    """
    Fetch column names for a given table from Snowflake RAW database.

    This function retrieves column metadata from INFORMATION_SCHEMA
    and filters out internal/metadata columns used by the pipeline.

    Args:
        conn: Snowflake connection object
        database (str): Base database name (without _RAW suffix)
        schema (str): Schema name
        table (str): Table name

    Returns:
        list: List of column names excluding metadata columns
    """
    raw_db = f"{database}_RAW"
 
    query = f"""
    SELECT COLUMN_NAME
    FROM {raw_db}.INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = '{schema.upper()}'
    AND TABLE_NAME = '{table.upper()}'
    ORDER BY ORDINAL_POSITION
    """
 
    print("Executing column retrieval query:\n", query)
 
    cur = conn.cursor()
    cur.execute(query)
    cols = [row[0] for row in cur.fetchall()]
 
    # Remove metadata columns
    cols = [c for c in cols if c not in ['LOAD_TS']]
 
    print("Columns Found:", cols)
    return cols

def merge_raw_to_target(conn,database, schema, table, primary_keys, columns):

    """
    Merges data from RAW table to TGT table using MERGE.

    This function performs:
    - Deduplication using ROW_NUMBER (latest record per primary key)
    - MERGE operation (INSERT + UPDATE)
    - RAW table cleanup (truncate after successful merge)

    Args:
        conn: Snowflake connection object
        database (str): Base database name
        schema (str): Schema name
        table (str): Table name
        primary_keys (list or str): Primary key columns
        columns (list): List of table columns

    Returns:
        tuple: (rows_inserted, rows_updated)
    """

    if isinstance(primary_keys, str):
        primary_keys = [pk.strip() for pk in primary_keys.split(",")]

    print(primary_keys)
    print("pk in merge")
    raw_db = f"{database}_RAW"
    tgt_db = f"{database}_TGT"
 
    tgt = f'{tgt_db}.{schema}.{table}'
    raw = f'{raw_db}.{schema}.{table}'
 
    # Columns to exclude from target
    exclude_cols = ['SOFT_DELETE', 'LOAD_TS', 'FILE_NAME']
 
    target_columns = [col for col in columns if col not in exclude_cols]
 
    # Update columns (exclude primary keys)
    update_cols = [col for col in target_columns if col not in primary_keys]
    update_set = ", ".join([f"t.{col}=r.{col}" for col in update_cols])
 
    insert_cols = ", ".join(target_columns)
    insert_vals = ", ".join([f"r.{col}" for col in target_columns])
 
    pk_condition = " AND ".join([f"t.{pk}=r.{pk}" for pk in primary_keys])
    merge_sql = f"""
                MERGE INTO {tgt} t
                USING (
                    SELECT *
                    FROM (
                        SELECT *,
                            ROW_NUMBER() OVER (
                                PARTITION BY {','.join(primary_keys)}
                                ORDER BY LOAD_TS DESC
                            ) rn
                        FROM {raw}
                    )
                    WHERE rn = 1
                ) r
                ON {pk_condition}

                WHEN MATCHED THEN
                    UPDATE SET
                        {update_set},
                        t.UPDATE_TIMESTAMP = CURRENT_TIMESTAMP

                WHEN NOT MATCHED THEN
                    INSERT ({insert_cols})
                    VALUES ({insert_vals});
                """
    
    # print(merge_sql)
    merge_success = False
    with conn.cursor() as cursor:
        try:
            cursor.execute(merge_sql)
            result = cursor.fetchone()


            # ✅ DEBUG — print raw result first
            print(f"RAW MERGE RESULT: {result}")
            logger.info(f"RAW MERGE RESULT: {result}")

            if result is None:
                raise Exception("MERGE returned no result")


            # ✅ Safe indexing based on actual length
            rows_inserted = result[0] 
            rows_updated  = result[1] 


            logger.info(f"MERGE complete — Inserted: {rows_inserted}, Updated: {rows_updated}")
            print(f"Rows Inserted: {rows_inserted}, Updated: {rows_updated}")
            merge_success = True

        except Exception as e:
            logger.error(f"❌ MERGE FAILED for {table}: {str(e)}")
            print(f"❌ MERGE FAILED for {table}: {str(e)}")
            raise
        

        if merge_success:

            truncate_raw_table = truncate_raw_query(database, schema, table)    

            try:
                cursor.execute(truncate_raw_table)
                
                logger.info(f"Truncated Table {table} in {raw_db}")
                print(f"Truncated Table {table} in {raw_db}")

            except Exception as e:
                logger.error(f"Failed to truncate table {table} in {raw_db}: {str(e)}")
                print(f"❌ Truncate failed for {table}: {str(e)}")

            
    return result
 
def truncate_raw_query(database, schema, table):
    """
    Build TRUNCATE SQL query for RAW table.

    Args:
        database (str): Base database name
        schema (str): Schema name
        table (str): Table name

    Returns:
        str: SQL query string
    """
    query = f"""
            TRUNCATE TABLE {database}_RAW.{schema}.{table};
            """
    return query

# -------------------------------------------------------------------
# Load from Azure to Databricks
# -------------------------------------------------------------------

def load_azure_to_databricks(
    target_conn,
    config_path: str,
    schema: str,
    table_name: str,
    folder_structure: str,
    primary_keys
) -> bool:
    """
    Load Parquet data from Azure ADLS into Databricks Delta table.

    Args:
        config_path (str)
        schema (str)
        table_name (str)
        folder_structure (str)

    Returns:
        bool
    """
    try:
        config = parse_config(config_path)

        catalog = config["databricks"]["catalog"]
        container = config["azure"]["container_name"]
        storage_account = config["azure"]["storage_account"]

        safe_table = table_name.replace("/", "_")
        full_table = f"{catalog}.{schema}.{safe_table}"

        azure_path = (
            f"abfss://{container}@{storage_account}.dfs.core.windows.net/"
            f"{folder_structure}/"
        )

        copy_sql = f"""
        COPY INTO {full_table}
        FROM '{azure_path}'
        FILEFORMAT = PARQUET
        FORMAT_OPTIONS ('mergeSchema' = 'true')
        COPY_OPTIONS ('force' = 'true')
        """

        logger.info(f"Loading Azure data into Databricks table {full_table}")
        logger.info(f"Azure Path: {azure_path}")

        conn = target_conn

        with conn.cursor() as cursor:
            cursor.execute(copy_sql)
            result = cursor.fetchall()

        # 🔥 VALIDATION
        if not result:
            logger.info("COPY INTO returned no result")
            raise Exception("COPY INTO returned no result")

        total_rows = 0

        for row in result:
            file_name = row[0]
            rows_loaded = row[1]

            logger.info(f"File: {file_name}, Rows Loaded: {rows_loaded}")

            if rows_loaded == 0:
                logger.error(f"No rows loaded for file: {file_name}")
                raise Exception(f"No rows loaded for file: {file_name}")

            total_rows += rows_loaded

        logger.info({
                "event": "databricks_load_complete",
                "table": full_table,
                "rows_loaded": total_rows,
                "status": "SUCCESS"
            })
        logger.info("Azure Databricks load completed successfully")
        return True

    except Exception as e:
        logger.error(f"Azure Databricks load failed: {str(e)}")
        raise

    
    

def load_gcs_to_bigquery(
    target_conn,
    config_path,
    gcs_path,
    schema,
    table
):

    

    logger = get_logger()

    try:
        client = target_conn

        table_id = f"{client.project}.{schema}.{table}"

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition="WRITE_APPEND"
        )

        logger.info(f"Loading data into BigQuery table {table_id}")
        logger.info(f"GCS Path: {gcs_path}")

        job = client.load_table_from_uri(
            gcs_path,
            table_id,
            job_config=job_config
        )

        job.result()

        logger.info("BigQuery Load Completed")

        return True

    except Exception as e:
        logger.error(f"BigQuery load failed: {str(e)}")
        raise



def load_azure_to_snowflake(
    target_conn,
    config_path: str,
    cloud_path,
    schema: str,
    table_name: str,
    primary_keys
) -> bool:
    """
    Load Parquet data from Azure ADLS into Snowflake table.

    Args:
        target_conn
        config_path (str)
        schema (str)
        table_name (str)
        primary_keys
    Returns:
        bool
    """

    logger = get_logger()

    try:
        config = parse_config(config_path)

        sf_cfg = config["snowflake"]
        azure_cfg = config["azure"]

        AZURE_SAS_TOKEN = azure_cfg["azure_sas_token"]
        container_name = azure_cfg["container_name"]
        storage_account = azure_cfg["storage_account"]
        database = sf_cfg["database"]
        stg_schema = sf_cfg["stage_schema"]

        stage = f"{database}_raw.{stg_schema}.EXTERNAL_AZURE_STAGE"
        
        

        safe_table = table_name.replace("/", "_")
        full_table = f"{database}_raw.{schema}.{safe_table}"

        
        # file path inside stage
        file_path = cloud_path        

        copy_sql = f"""
        COPY INTO {full_table}
        FROM @{stage}/{file_path}
        FILE_FORMAT = (TYPE = PARQUET)
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        """

        logger.info(f"Loading Azure data into Snowflake table {full_table}")
        logger.info(f"Stage Path: @{stage}/{file_path}")

        
        conn = target_conn

        with conn.cursor() as cursor:
            cursor.execute(copy_sql)
            result = cursor.fetchall()


        # 🔥 VALIDATION BLOCK (CRITICAL)
        if not result:
            logger.info("COPY INTO returned no result")
            raise Exception("COPY INTO returned no result")

        total_rows_loaded = 0

        for row in result:
            # Snowflake COPY result structure:
            # (file, status, rows_parsed, rows_loaded, errors_seen, ...)
            file_name = row[0]
            status = row[1]
            rows_parsed = row[2]
            rows_loaded = row[3]
            errors_seen = row[4]

            logger.info(
                f"File: {file_name}, Status: {status}, "
                f"Parsed: {rows_parsed}, Loaded: {rows_loaded}, Errors: {errors_seen}"
            )

            if rows_loaded == 0:
                logger.error(f"Critical failure: No rows loaded for {file_name}")
                raise Exception(f"Critical failure: No rows loaded for {file_name}")

            if errors_seen > 0:
                logger.info(
                    f"Non-critical issues: {errors_seen} errors in {file_name}"
                )

            total_rows_loaded += rows_loaded

        columns = get_table_columns(conn, database, schema, safe_table)


        merge_raw_to_target(conn,database, schema, safe_table, primary_keys, columns) 

        
        logger.info({
            "event": "snowflake_load_complete",
            "table": full_table,
            "rows_loaded": total_rows_loaded,
            "status": "SUCCESS"
        })
        logger.info("Snowflake COPY INTO completed successfully")
        return True

    except Exception as e:
        logger.error(f"Snowflake load failed: {str(e)}")
        raise
#------------