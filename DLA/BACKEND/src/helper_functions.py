import os
from src.custom_logger import get_logger
logger = get_logger()

from src.aws_client import upload_to_s3, move_to_archive
from src.azure_client import upload_to_azure
from src.gcp_client import upload_to_gcp
from src.Create_scripts import (
    create_databricks_objects, 
    create_snowflake_objects,
    create_bigquery_objects)
from src.data_load import (
    load_s3_to_databricks,
    load_s3_to_snowflake,
    load_azure_to_snowflake,
    load_azure_to_databricks,
    load_gcs_to_bigquery
)

from src.control_table import (
    create_control_table_snowflake,
    create_control_table_databricks
    )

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

def snowflake_merge_raw_to_target(conn,database, schema, table, primary_keys, columns, column_config):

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

    soft_delete, load_ts, insert_ts, update_ts, delete_ts, is_deleted = get_audit_columns(column_config)

    if isinstance(primary_keys, str):
        primary_keys = [pk.strip() for pk in primary_keys.split(",")]

    print(primary_keys)
    print("pk in merge")
    raw_db = f"{database}_RAW"
    tgt_db = f"{database}_TGT"
 
    tgt = f'{tgt_db}.{schema}.{table}'
    raw = f'{raw_db}.{schema}.{table}'
 
    # Columns to exclude from target
    exclude_cols = [
                    soft_delete,
                    load_ts,
                    'FILE_NAME'
                ]
 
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
                                ORDER BY {load_ts} DESC
                            ) rn
                        FROM {raw}
                    )
                    WHERE rn = 1
                ) r
                ON {pk_condition}

                WHEN MATCHED THEN
                    UPDATE SET
                        {update_set},
                        t.{update_ts} = CURRENT_TIMESTAMP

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
 
def generate_merge_script(database, schema, table, primary_keys, columns, column_config):

    soft_delete, load_ts, insert_ts, update_ts, delete_ts, is_deleted = get_audit_columns(column_config)

    raw_db = f"{database}_raw.{schema}.{table}"
    tgt_db = f"{database}_tgt.{schema}.{table}"

    if isinstance(primary_keys, str):
        primary_keys = [pk.strip() for pk in primary_keys.split(",")]

    pk_set = set(pk.upper() for pk in primary_keys)
    update_cols = [c for c in columns if c.upper() not in pk_set]

    update_set = ", ".join([f"t.{c}=r.{c}" for c in update_cols])

    insert_cols = ", ".join(
                columns + [
                    is_deleted,
                    insert_ts,
                    update_ts,
                    delete_ts
                ]
            )
    
    insert_vals = ", ".join([f"r.{c}" for c in columns] + 
                            ['0','current_timestamp()','current_timestamp()','NULL'])

    pk_condition = " AND ".join([f"t.{pk}=r.{pk}" for pk in primary_keys])
    partition_by = ", ".join(primary_keys)

    merge_sql = f"""
    MERGE INTO {tgt_db} t
    USING (
        SELECT *
        FROM (
            SELECT *,
                   ROW_NUMBER() OVER (
                       PARTITION BY {partition_by}
                       ORDER BY {load_ts} DESC
                   ) rn
            FROM {raw_db}
        ) x
        WHERE rn = 1
    ) r
    ON {pk_condition}

    WHEN MATCHED AND r.{soft_delete} = 1 THEN
        UPDATE SET
            t.{is_deleted} = 1,
            t.{delete_ts} = current_timestamp(),
            t.{update_ts} = current_timestamp()

    WHEN MATCHED AND r.{soft_delete} = 0 THEN
        UPDATE SET
            {update_set},
            t.{is_deleted} = 0,
            t.{delete_ts} = NULL,
            t.{update_ts} = current_timestamp()

    WHEN NOT MATCHED AND r.{soft_delete} = 0 THEN
        INSERT ({insert_cols})
        VALUES ({insert_vals});
    """

    return merge_sql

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
# Utility Functions
# -------------------------------------------------------------------

def validate_files(config_path: str, metadata_path: str) -> None:
    """
    Validate configuration and metadata files exist.

    Args:
        config_path (str): Path to configuration file
        metadata_path (str): Path to metadata file

    Raises:
        FileNotFoundError: If any required file is missing
    """
    try:
        if not os.path.exists(config_path):
            raise FileNotFoundError(f"Config file not found: {config_path}")

        if not os.path.exists(metadata_path):
            raise FileNotFoundError(f"Metadata file not found: {metadata_path}")
        
        
        logger.info(f"Config file verified     : {config_path}")
        logger.info(f"Metadata file verified   : {metadata_path}")

 
    except Exception as e:
        logger.error(f"Unexpected error during file validation: {str(e)}")
        raise

def upload_file_to_cloud(
    cloud: str,
    config_path: str,
    file_name: str,
    file_path: str,
    folder_structure: str,
    log: dict
):
    """
    Upload parquet file to cloud storage.

    Supports AWS S3 and Azure Blob Storage adn GCS.

    Returns:
        tuple: (cloud_path, secondary_path)
    """
    if cloud.lower() == "aws":

        logger.info(f"Uploading {file_name} to AWS S3")
        
        try:
            move_to_archive(config_path, file_name, folder_structure)
        
            logger.info(f"Previous S3 file archived successfully for: {file_name}")
 
        except Exception as archive_err:
            # Non-fatal — log warning but continue with upload
            logger.warning(
                f"Archive step failed for '{file_name}' (non-fatal): {str(archive_err)}"
            )

        try:
            s3_path = upload_to_s3(
                config_path,
                file_name,
                file_path,
                folder_structure
            )

            log["cloud_path"] = s3_path
            
            return s3_path
        
        except Exception as s3_err:
            logger.error(f"S3 upload failed for '{file_name}': {str(s3_err)}")
            raise

    elif cloud.lower() == "azure":

        logger.info(f"Uploading {file_name} to Azure Blob Storage")

        try:
            cloud_path = upload_to_azure(
                config_path,
                file_name,
                file_path,
                folder_structure
            )

            log["cloud_path"] = cloud_path
            return cloud_path
        
        except Exception as azure_err:
            logger.error(f"Azure upload failed for '{file_name}': {str(azure_err)}")
            raise

    elif cloud.lower() == "gcp":        

        logger.info(f"Uploading {file_name} to GCP")

        try:
            gcs_path = upload_to_gcp(
                config_path,
                file_name,
                file_path,
                folder_structure
            )

            log["cloud_path"] = gcs_path

            return gcs_path
        
        except Exception as gcp_err:
            logger.error(f"GCP upload failed for '{file_name}': {str(gcp_err)}")
            raise

    else:
        logger.info(f"Unsupported cloud provider: {cloud}")
        raise Exception(f"Unsupported cloud provider: {cloud}")

def create_target_objects(
    target: str,
    source_conn,
    cloud,
    target_conn,
    config_path: str,
    mapping_path: str,
    database: str,
    schema: str,
    table: str,
    column_config
) -> None:
    """
    Create tables and objects in target system.
    """
    logger.info(
        f"Creating target objects on '{target}' for table: "
        f"{database}.{schema}.{table}"
    )
    try:
        if target == "databricks":
            create_databricks_objects(
                source_conn,
                cloud,
                target_conn,
                config_path,
                mapping_path,
                database,
                schema,
                table,
                column_config
            )

        elif target == "snowflake":
            create_snowflake_objects(
                source_conn,
                cloud,
                target_conn,
                config_path,
                mapping_path,
                database,
                schema,
                table,
                column_config
            )
        elif target == "bigquery":
        

            create_bigquery_objects(
                source_conn,
                target_conn,
                config_path,
                mapping_path,
                database,
                schema,
                table
            )
        else:
            error_msg = (
                f"Unsupported target system: '{target}'. "
                f"Valid options are: 'databricks', 'snowflake', 'bigquery'."
            )
            logger.error(error_msg)
            raise ValueError(error_msg)
 
        logger.info(
            f"Target objects created successfully on '{target}' for "
            f"{database}.{schema}.{table}"
        )
 
    
    except Exception as e:
        logger.error(
            f"Failed to create target objects on '{target}' for "
            f"{database}.{schema}.{table}: {str(e)}"
        )
        raise

def create_control_table_on_target(target, target_conn, database):

    """
    Create control table in target system.
    """

    try:
        if target == "snowflake":
            create_control_table_snowflake(target_conn, database)
            logger.info("Snowflake control table created successfully.")
 
        elif target == "databricks":
            create_control_table_databricks(target_conn, database)
            logger.info("Databricks control table created successfully.")
 
        else:
            # BigQuery and future targets — log as informational, not an error
            logger.info(
                f"Control table creation not required for target '{target}'. "
                f"Skipping."
            )
 
    except Exception as e:
        logger.error(
            f"Failed to create control table on '{target}' "
            f"(database: {database}): {str(e)}"
        )

def load_into_target(
    target_conn,
    target: str,
    cloud: str,
    config_path: str,
    cloud_path: str,
    schema: str,
    table: str,
    folder_structure: str,
    primary_keys,
    column_config
) -> None:
    """
    Load parquet data into target system.
    """
    try:
        # ── Databricks Loaders ───────────────────────────────────────────────
        if target == 'databricks':

            if cloud.lower() == 'aws':
                s3_folder = os.path.dirname(cloud_path) + "/"
                load_s3_to_databricks(
                    target_conn,
                    config_path,
                    s3_folder,
                    schema,
                    table,
                    primary_keys,
                    column_config
                )

            elif cloud.lower() == 'azure':
                load_azure_to_databricks(
                    target_conn,
                    config_path,
                    schema,
                    table,
                    folder_structure,
                    primary_keys,
                    column_config
                )
        
        # ── Snowflake Loaders ────────────────────────────────────────────────
        elif target == 'snowflake':
            if cloud.lower() == 'aws':
                load_s3_to_snowflake(
                    target_conn,
                    config_path,
                    cloud_path,
                    schema,
                    table,
                    primary_keys,
                    column_config
                )
            elif cloud.lower() == 'azure':
                load_azure_to_snowflake(
                    target_conn,
                    config_path,
                    cloud_path,
                    schema,
                    table,
                    primary_keys,
                    column_config
                ) 

        # ── BigQuery Loader ──────────────────────────────────────────────────
        elif target == "bigquery":
            load_gcs_to_bigquery(
                target_conn,
                config_path,
                cloud_path,
                schema,
                table
            )

        logger.info(
            f"Data load completed successfully into '{target}' | "
            f"table: {schema}.{table}"
        )

    except Exception as e:
        logger.error(
            f"Data load failed into '{target}' (cloud: {cloud}) for "
            f"{schema}.{table}: {str(e)}"
        )
        raise

def delete_local_file(file_path: str, log: dict) -> None:
    """
    Deletes a local file safely after successful upload.

    Args:
        file_path (str): Path to the local file
        log (dict): Pipeline log dictionary (for tracking cleanup status)
    """
    try:
        if os.path.exists(file_path):
            os.remove(file_path)
            logger.info(f"Local file deleted after upload: {file_path}")
            log["local_cleanup"] = "SUCCESS"
        else:
            logger.info(f"File not found for deletion: {file_path}")
            log["local_cleanup"] = "FILE_NOT_FOUND"

    except Exception as e:
        logger.error(f"Failed to delete local file: {str(e)}")
        log["local_cleanup"] = "FAILED"

def should_skip_step(last_status, step_name):
    return (
        last_status is not None and
        str(last_status.get(step_name)) in ["SUCCESS", "SKIPPED"]
    )



def get_audit_columns(cfg):
    return (
        cfg['soft_delete'],
        cfg['load_ts'],
        cfg['insert_ts'],
        cfg['update_ts'],
        cfg['delete_ts'],
        cfg['is_deleted']
    )


