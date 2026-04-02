"""
Full Load Pipeline Orchestrator

This module orchestrates the end-to-end full load migration pipeline:
Source → Extract → Parquet → Cloud → Target → Validation → Logging
"""

# ─────────────────────────────────────────────────────────────────────────────
# Standard Library Imports
# ─────────────────────────────────────────────────────────────────────────────
import os
import pandas as pd
from datetime import datetime

# ─────────────────────────────────────────────────────────────────────────────
# Internal Module Imports
# ─────────────────────────────────────────────────────────────────────────────
from src.connections import get_Source_connection, get_Target_connection
from src.data_extraction import extract_sapsqlserver_data

from src.custom_logger import get_logger
from src.pipeline_log_report import PipelineLogger
from src.row_validation import (
    get_source_row_count,
    get_target_row_count,
    get_parquet_row_count
)

from src.control_table import (
    insert_table_log_snowflake,
    insert_table_log_databricks
)

from src.helper_functions import (
    validate_files,
    upload_file_to_cloud,
    create_target_objects,
    create_control_table_on_target,
    load_into_target,
    delete_local_file,
    should_skip_step
)

logger = get_logger()

# Determine project base directory
base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Initialize pipeline logger
pipeline_logger = PipelineLogger(base_dir)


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

    source_conn = None
    target_conn = None

    try:
        validate_files(config_path, metadata_path)

        logger.info("Starting Full Load Pipeline")

        # Source connection
        source_conn = get_Source_connection(config_path, source)
        # Target connection
        target_conn = get_Target_connection(config_path, target)
        
        column_config = {
            "soft_delete": "__soft_delete",
            "is_deleted": "__is_deleted",
            "load_ts": "__load_ts",
            "insert_ts": "__insert_timestamp",
            "update_ts": "__update_timestamp",
            "delete_ts": "__delete_timestamp"
        }

        # 🔥 Normalize 
        column_config = {k: v.upper() for k, v in column_config.items()}

        try:
            metadata = pd.read_csv(metadata_path)
        except Exception as e:
            logger.error(f"Failed to read metadata file: {metadata_path} | Error: {str(e)}")
            raise

        for _, row in metadata.iterrows():
            
            try:
                database = row["DATABASE"]
                schema = row["SCHEMA"]
                table = row["TABLE"]
                primary_keys = row['PRIMARY_KEY']
            except KeyError as e:
                logger.error(f"Missing column in metadata: {str(e)} | Row: {row}")
                continue 

            # -------------------------------
            # DB Names
            # -------------------------------
            raw_database = f"{database}_raw"
            tgt_database = f"{database}_tgt"

            logger.info(f"Processing table {raw_database}.{schema}.{table}")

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

                try:
                    # Source row count
                    src_count = get_source_row_count(
                        source_conn,
                        database,
                        schema,
                        table
                    )
                    table_log["source_row_count"] = src_count

                except Exception as e:
                    table_log["source_row_count"] = None
                    table_log["error_message"] = str(e)
                    logger.error(f"[{table}] Failed to fetch source row count: {e}")

                # IF NOT SUCESS FOR EXTRACT OF THE SPECIFIC DATA 
                log_file = os.path.join(base_dir, "logs", "migration_log_master.csv")

                last_status = None

                if os.path.exists(log_file):
                    try:
                        df_logs = pd.read_csv(log_file)
                    except Exception as e:
                        logger.warning(f"Failed to read log file, continuing fresh: {str(e)}")
                        df_logs = pd.DataFrame()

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

                    if not file_path:
                        logger.info("Missing parquet_file_path in previous logs")
                        raise Exception("Missing parquet_file_path in previous logs")
                    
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

                # Parquet Full File path with file name
                file_name = os.path.basename(file_path)

                try:
                    if should_skip_step(last_status, "upload_status"):
                        logger.info("Skipping upload (already done)")
                        cloud_path = last_status["cloud_path"]
                        table_log["upload_status"] = "SKIPPED"
                        
                    else:
                        
                        # Uploading parquert files to cloud 
                        cloud_path = upload_file_to_cloud(
                            cloud,
                            config_path,
                            file_name,
                            file_path,
                            folder_structure,
                            table_log
                        )

                        table_log["upload_status"] = "SUCCESS"
                        
                        try:
                            # ✅ Cleaning local files
                            delete_local_file(file_path, table_log)

                        except Exception as e:
                            logger.warning(f"Failed to delete local file: {str(e)}")
                            table_log["local_cleanup"] = "FAILED"
                        

                except Exception as upload_err:
                    table_log["upload_status"] = "FAILED"
                    table_log["error_message"] = str(upload_err)

                    logger.error(f"Upload failed for {file_name}: {str(upload_err)}")

                    table_log["local_cleanup"] = "SKIPPED"
                    

                    raise
                
                
                
                if ( 
                    should_skip_step(last_status, "table_creation_status") and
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
                            table,
                            column_config
                        )

                        table_log["table_creation_status"] = "SUCCESS"

                        try:

                            create_control_table_on_target(target, target_conn, database)

                        except Exception as e:
                            logger.error(f"Control table creation failed: {str(e)}")
                            table_log["control_table_status"] = "FAILED"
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
                            primary_keys,
                            column_config
                        )

                        table_log["load_status"] = "SUCCESS"
                        
                    except Exception as e:
                        table_log["load_status"] = "FAILED"
                        table_log["error_message"] = str(e)
                        
                        raise
                
                try:
                    # Target row count
                    tgt_count = get_target_row_count(
                        target_conn,
                        database,
                        schema,
                        table,
                        target=target
                    )

                    table_log["target_row_count"] = tgt_count

                except Exception as e:
                    table_log["target_row_count"] = None
                    table_log["error_message"] = str(e)
                    logger.error(f"[{table}] Failed to fetch target row count: {e}")

                
                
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

                logger.error(f"Creating table Failed for {table}: {str(e)}")
            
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
                        logger.error(f"CRITICAL: Logging failed but pipeline continues: {str(log_err)}")

            
        
        pipeline_logger.save_logs()

        logger.info("Full Load Pipeline Completed Successfully")

    except Exception as e:
        logger.error(f"Pipeline failed: {str(e)}")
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
        
    