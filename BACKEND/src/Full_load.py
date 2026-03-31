"""
Full Load Pipeline Orchestrator

This module orchestrates the end-to-end full load migration pipeline:
Source → Extract → Parquet → Cloud → Target → Validation → Logging
"""

import os
import pandas as pd
from datetime import datetime
from src.data_extraction import extract_sapsqlserver_data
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
from src.connections import get_Source_connection, get_Target_connection
from src.custom_logger import get_logger
from src.pipeline_log_report import PipelineLogger
from src.row_validation import (
    get_source_row_count,
    get_target_row_count,
    get_parquet_row_count
)

from src.control_table import (
    create_control_table_snowflake,
    create_control_table_databricks,
    insert_table_log_snowflake,
    insert_table_log_databricks
)

logger = get_logger()

# Determine project base directory
base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Initialize pipeline logger
pipeline_logger = PipelineLogger(base_dir)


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
    if not os.path.exists(config_path):
        raise FileNotFoundError(f"Config file not found: {config_path}")

    if not os.path.exists(metadata_path):
        raise FileNotFoundError(f"Metadata file not found: {metadata_path}")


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

    Supports AWS S3 and Azure Blob Storage.

    Returns:
        tuple: (cloud_path, secondary_path)
    """
    if cloud.lower() == "aws":
        logger.info(f"Uploading {file_name} to AWS S3")
        move_to_archive(config_path, file_name, folder_structure)

        s3_path = upload_to_s3(
            config_path,
            file_name,
            file_path,
            folder_structure
        )

        log["cloud_path"] = s3_path
        
        return s3_path

    elif cloud.lower() == "azure":
        logger.info(f"Uploading {file_name} to Azure Blob Storage")

        cloud_path = upload_to_azure(
            config_path,
            file_name,
            file_path,
            folder_structure
        )

        log["cloud_path"] = cloud_path
        return cloud_path
    
    elif cloud.lower() == "gcp":        

        logger.info(f"Uploading {file_name} to GCP")

        gcs_path = upload_to_gcp(
            config_path,
            file_name,
            file_path,
            folder_structure
        )

        log["cloud_path"] = gcs_path

        return gcs_path

    else:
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
    table: str
) -> None:
    """
    Create tables and objects in target system.
    """
    if target == "databricks":
        create_databricks_objects(
            source_conn,
            target_conn,
            config_path,
            mapping_path,
            database,
            schema,
            table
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
            table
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

def Target_control_table(target, target_conn, database):
    if target == "snowflake":
        create_control_table_snowflake(target_conn,database)

    elif target == "databricks":
        create_control_table_databricks(target_conn,database)

def load_into_target(
    target_conn,
    target: str,
    cloud: str,
    config_path: str,
    cloud_path: str,
    schema: str,
    table: str,
    folder_structure: str,
    primary_keys
) -> None:
    """
    Load parquet data into target system.
    """
    if target == 'databricks':

        if cloud.lower() == 'aws':
            s3_folder = os.path.dirname(cloud_path) + "/"
            load_s3_to_databricks(
                target_conn,
                config_path,
                s3_folder,
                schema,
                table,
                primary_keys
            )

        elif cloud.lower() == 'azure':
            load_azure_to_databricks(
                target_conn,
                config_path,
                schema,
                table,
                folder_structure,
                primary_keys
            )

    elif target == 'snowflake':
        if cloud.lower() == 'aws':
            load_s3_to_snowflake(
                target_conn,
                config_path,
                cloud_path,
                schema,
                table,
                primary_keys
            )
        elif cloud.lower() == 'azure':
            load_azure_to_snowflake(
                target_conn,
                config_path,
                cloud_path,
                schema,
                table,
                primary_keys
            ) 
    elif target == "bigquery":
        load_gcs_to_bigquery(
            target_conn,
            config_path,
            cloud_path,
            schema,
            table
        )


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
# -------------------------------------------------------------------
# Main Pipeline Function
# -------------------------------------------------------------------

def full_load(source: str, cloud: str, target: str) -> None:
    """
    Execute full data migration pipeline.

    Pipeline Steps:
        1. Validate config and metadata files
        2. Connect to source
        3. Read metadata tables
        4. Extract data to parquet
        5. Upload parquet to cloud
        6. Create target tables
        7. Load data into target
        8. Validate row counts
        9. Log pipeline execution

    Args:
        source (str): Source system (e.g., sqlserver)
        cloud (str): Cloud provider (aws / azure)
        target (str): Target system (databricks / snowflake)
    """

    config_path = os.path.join(
        base_dir,
        "config",
        f"{source}_{cloud}_{target}.cfg"
    )

    metadata_path = os.path.join(
        base_dir,
        "metadata",
        f"{source}_metadata.csv"
    )
    pipeline_run_log = None
    try:
        # pipeline_run_log = pipeline_logger.start_table_log(
        #               source, cloud, target, "INIT", "INIT", "INIT"
        #               )
        

        validate_files(config_path, metadata_path)

        logger.info("Starting Full Load Pipeline")

        # Source connection
        source_conn = get_Source_connection(config_path, source)
        # Target connection
        target_conn = get_Target_connection(config_path, target)
        

        

        metadata = pd.read_csv(metadata_path)

        for _, row in metadata.iterrows():

            database = row["DATABASE"]
            schema = row["SCHEMA"]
            table = row["TABLE"]
            primary_keys = row['PRIMARY_KEY']

            # -------------------------------
            # DB Names
            # -------------------------------
            raw_database = f"{database}_raw"
            tgt_database = f"{database}_tgt"

            logger.info(f"Processing table {database}.{schema}.{table}")

            table_log = pipeline_logger.start_table_log(
                            source, cloud, target,
                            database, schema, table
                            )

            try:
                safe_table = table.replace("/", "_")
                folder_structure = f"{database}/{schema}/{safe_table}"

                local_folder_path = os.path.join(
                    base_dir,
                    "Extract",
                    folder_structure
                )

                # Source row count
                src_count = get_source_row_count(
                    source_conn,
                    database,
                    schema,
                    table
                )
                table_log["source_row_count"] = src_count

                # IF NOT SUCESS FOR EXTRACT OF THE SPECIFIC DATA 
                log_file = os.path.join(base_dir, "logs", "migration_log_master.csv")

                last_status = None

                if os.path.exists(log_file):
                    df_logs = pd.read_csv(log_file)

                    df_table = df_logs[
                                (df_logs["source_system"] == source) &
                                (df_logs["cloud"] == cloud) &
                                (df_logs["target_system"] == target) &
                                (df_logs["database_name"] == database) &
                                (df_logs["schema_name"] == schema) &
                                (df_logs["table_name"] == table)
                            ]

                    if not df_table.empty:
                        df_table = df_table.sort_values("run_timestamp")
                        last_status = df_table.iloc[-1]


                
                if should_skip_step(last_status, "extraction_status"):
                    logger.info("Skipping extraction (already done)")
                    file_path = last_status["parquet_file_path"]
                    table_log["extraction_status"] = "SKIPPED"
                    
                else:
                    try:
                        file_path = extract_sapsqlserver_data(
                            source_conn,
                            local_folder_path,
                            database,
                            schema,
                            table
                        )

                        table_log["extraction_status"] = "SUCCESS"

                        parquet_count = get_parquet_row_count(file_path)

                        table_log["parquet_row_count"] = parquet_count
                        table_log["parquet_file_path"] = file_path

                        

                    except Exception as e:
                        table_log["extraction_status"] = "FAILED"
                        table_log["error_message"] = str(e)
                        raise
                

                # Upload to cloud
                file_name = os.path.basename(file_path)

                try:
                    if should_skip_step(last_status, "upload_status"):
                        logger.info("Skipping upload (already done)")
                        cloud_path = last_status["cloud_path"]
                        table_log["upload_status"] = "SKIPPED"
                        
                    else:
                        
                        cloud_path = upload_file_to_cloud(
                            cloud,
                            config_path,
                            file_name,
                            file_path,
                            folder_structure,
                            table_log
                        )

                        table_log["upload_status"] = "SUCCESS"
                        

                        # ✅ Clean call
                        delete_local_file(file_path, table_log)
                        

                except Exception as upload_err:
                    table_log["upload_status"] = "FAILED"
                    table_log["error_message"] = str(upload_err)

                    logger.error(f"Upload failed for {file_name}: {str(upload_err)}")

                    table_log["local_cleanup"] = "SKIPPED"
                    

                    raise
                
                
                
                if ( should_skip_step(last_status, "table_creation_status") and
                    table_log.get("upload_status") in ["SUCCESS", "SKIPPED"]
                    ):
                    logger.info("Skipping table creation")
                    table_log["table_creation_status"] = "SKIPPED"
                    
                else:                 
                    
                    mapping_path = os.path.join(
                        base_dir,
                        "Data_type_Mapping",
                        f"sqlserver_{target}.csv"
                    )
                    try:
                        # Create tables
                        create_target_objects(
                            target,
                            source_conn,
                            cloud,
                            target_conn,
                            config_path,
                            mapping_path,
                            database,
                            schema,
                            table
                        )

                        table_log["table_creation_status"] = "SUCCESS"

                        try:

                            Target_control_table(target, target_conn, database)

                        except Exception as e:
                            raise
                        
                    except Exception as e:
                        table_log["table_creation_status"] = "FAILED"
                        table_log["error_message"] = str(e)
                        
                        raise

                if (
                    should_skip_step(last_status, "load_status") and
                    table_log.get("upload_status") in ["SUCCESS", "SKIPPED"] and
                    table_log.get("table_creation_status") in ["SUCCESS", "SKIPPED"]
                    ):

                    logger.info("Skipping load")
                    table_log["load_status"] = "SKIPPED"
                    
                else:
                    try:
                        # raise("Simulated Test Error")
                        # Load data
                        load_into_target(
                            target_conn,
                            target,
                            cloud,
                            config_path,
                            cloud_path,
                            schema,
                            table,
                            folder_structure,
                            primary_keys
                        )

                        table_log["load_status"] = "SUCCESS"
                        
                    except Exception as e:
                        table_log["load_status"] = "FAILED"
                        table_log["error_message"] = str(e)
                        
                        raise

                # Target row count
                tgt_count = get_target_row_count(
                    target_conn,
                    database,
                    schema,
                    table,
                    target=target
                )

                table_log["target_row_count"] = tgt_count
                
                # ✅ VALIDATION (ADD HERE)
                if src_count != tgt_count:
                    error_msg = f"Row count mismatch: Source={src_count}, Target={tgt_count}"
                    logger.error(error_msg)

                    table_log["status"] = "FAILED"
                    table_log["error_message"] = error_msg

                    raise Exception(error_msg)

                table_log["status"] = "SUCCESS"

                logger.info(f"Completed table {database}.{schema}.{table}")

            except Exception as e:
                table_log["status"] = "FAILED"
                table_log["error_message"] = str(e)

                
                logger.error(f"Failed for table {table}: {str(e)}")
            
            finally:
                # Finalize log entry for the table
                if table_log:
                    try:
                        pipeline_logger.finalize_table_log(table_log)
                        if target == "snowflake":
                            insert_table_log_snowflake(target_conn, database, table_log)

                        elif target == "databricks":
                            insert_table_log_databricks(target_conn, database, table_log)
                    except Exception as log_err:
                        logger.error(f"Logging failed: {str(log_err)}")

            
        # # Mark pipeline success
        # if pipeline_run_log:
        #     pipeline_run_log["status"] = "SUCCESS"
        #     pipeline_logger.finalize_table_log(pipeline_run_log)

        # Save pipeline logs after processing all tables
        pipeline_logger.save_logs()

        logger.info("Full Load Pipeline Completed Successfully")

    except Exception as e:
        logger.error(f"Pipeline failed: {str(e)}")

        # if pipeline_run_log:
        #     pipeline_run_log["status"] = "FAILED"
        #     pipeline_run_log["error_message"] = str(e)

        #     pipeline_logger.finalize_table_log(pipeline_run_log)
        #     pipeline_logger.save_logs()
        raise

    finally:
        if source_conn:
            source_conn.close()
            logger.info("Source Connection closed successfully")
        else:
            logger.info("Source Connection was not established")
        
        if target_conn:
            target_conn.close()
            logger.info("Target Connection closed successfully")
        else:
            logger.info("Target connection was not established")
        
    