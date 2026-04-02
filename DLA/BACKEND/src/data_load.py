"""
Data Load Module

Handles loading parquet data from cloud storage into:
    - Databricks Delta Tables
    - Snowflake Tables
"""

from src.parse_config import parse_config
from src.custom_logger import get_logger
from google.cloud import bigquery
from src.helper_functions import (
    get_table_columns, 
    snowflake_merge_raw_to_target, 
    generate_merge_script,
    truncate_raw_query, 
    get_audit_columns
    )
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
    primary_keys,
    column_config 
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
        soft_delete, load_ts, insert_ts, update_ts, delete_ts, is_deleted  = get_audit_columns(column_config)

        
        config = parse_config(config_path)
        catalog = config["databricks"]["catalog"]

        aws_cfg = config["aws"]
        s3_bucket = aws_cfg["s3_bucket_name"]
        s3_url = f"s3://{s3_bucket}/"

        raw_catalog = f"{catalog}_raw"
        tgt_catalog = f"{catalog}_tgt"

        safe_table = table_name.replace("/", "_")
        full_raw_table = f"{raw_catalog}.{schema}.{safe_table}"

        copy_sql = f"""
        COPY INTO {full_raw_table}
        FROM '{s3_url}{s3_path}'
        FILEFORMAT = PARQUET
        FORMAT_OPTIONS ('recursiveFileLookup' = 'true')
        COPY_OPTIONS ('mergeSchema' = 'true','force' = 'true');
        """

        logger.info(f"Loading data into Databricks table {full_raw_table}")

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

            raw_db = f"{catalog}_raw.{schema}.{safe_table}"
             
            # Updating soft_delete to '0' only if its NULL
            cursor.execute(f""" UPDATE {raw_db} SET {soft_delete} = COALESCE({soft_delete}, 0) WHERE {soft_delete} IS NULL""")

            # Get columns from bronze
            cursor.execute(f"DESCRIBE {raw_db}")
            cols = [row[0] for row in cursor.fetchall()]
            cols = [c for c in cols if c not in [soft_delete,load_ts]]

            
            merge_success = False
            try:
                merge_sql = generate_merge_script(catalog, schema, safe_table, primary_keys, cols, column_config )

                logger.info("Merging Raw and Target Tables...")
                logger.info("Running MERGE...")
                print("Running MERGE...")

                cursor.execute(merge_sql)
                merge_success = True

            except Exception as e:
                logger.error(f"❌ MERGE FAILED for {safe_table}: {str(e)}")
                print(f"❌ MERGE FAILED for {safe_table}: {str(e)}")
                raise

            # Truncating raw Tables
            if merge_success:
                truncate_raw = truncate_raw_query(catalog, schema, safe_table)
                try:
                    cursor.execute(truncate_raw)
                    
                    logger.info(f"Truncated Table {safe_table} in {raw_db}")
                    print(f"Truncated Table {safe_table} in {raw_db}")

                except Exception as e:
                    logger.error(f"Failed to truncate table {safe_table} in {raw_db}: {str(e)}")
                    print(f"❌ Truncate failed for {safe_table}: {str(e)}")
            
            

        logger.info({
            "event": "databricks_load_complete",
            "table": full_raw_table,
            "rows_loaded": total_rows,
            "status": "SUCCESS"
        })
        logger.info("Databricks COPY INTO completed successfully")
        return True

    except Exception as e:
        logger.error(f"Databricks load failed: {str(e)}")
        raise

# -------------------------------------------------------------------
# Load from Azure to Databricks
# -------------------------------------------------------------------

def load_azure_to_databricks(
    target_conn,
    config_path: str,
    schema: str,
    table_name: str,
    folder_structure: str,
    primary_keys,
    column_config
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
        soft_delete, load_ts, insert_ts, update_ts, delete_ts, is_deleted  = get_audit_columns(column_config)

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

        raw_db = f"{catalog}_raw.{schema}.{safe_table}"
             
        # Updating soft_delete to '0' only if its NULL
        cursor.execute(f""" UPDATE {raw_db} SET {soft_delete} = COALESCE({soft_delete}, 0) WHERE {soft_delete} IS NULL""")

        # Get columns from bronze
        cursor.execute(f"DESCRIBE {raw_db}")
        cols = [row[0].upper() for row in cursor.fetchall()]
        cols = [c for c in cols if c not in [soft_delete,load_ts]]

        
        merge_success = False
        try:
            merge_sql = generate_merge_script(catalog, schema, safe_table, primary_keys, cols, column_config)

            logger.info("Merging Raw and Target Tables...")
            logger("Running MERGE...")
            print("Running MERGE...")

            cursor.execute(merge_sql)
            merge_success = True

        except Exception as e:
            logger.error(f"❌ MERGE FAILED for {safe_table}: {str(e)}")
            print(f"❌ MERGE FAILED for {safe_table}: {str(e)}")
            raise

        # Truncating raw Tables
        if merge_success:
            truncate_raw = truncate_raw_query(catalog, schema, safe_table)
            try:
                cursor.execute(truncate_raw)
                
                logger.info(f"Truncated Table {safe_table} in {raw_db}")
                print(f"Truncated Table {safe_table} in {raw_db}")

            except Exception as e:
                logger.error(f"Failed to truncate table {safe_table} in {raw_db}: {str(e)}")
                print(f"❌ Truncate failed for {safe_table}: {str(e)}")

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





# -------------------------------------------------------------------
# Load from S3 to Snowflake
# -------------------------------------------------------------------

def load_s3_to_snowflake(
    target_conn,
    config_path: str,
    s3_path: str,
    schema: str,
    table_name: str,
    primary_keys,
    column_config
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


        snowflake_merge_raw_to_target(conn,database, schema, safe_table, primary_keys, columns, column_config) 

        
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

# -------------------------------------------------------------------
# Load from Azure to Snowflake
# -------------------------------------------------------------------
def load_azure_to_snowflake(
    target_conn,
    config_path: str,
    cloud_path,
    schema: str,
    table_name: str,
    primary_keys,
    column_config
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


        snowflake_merge_raw_to_target(conn,database, schema, safe_table, primary_keys, columns, column_config) 

        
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


