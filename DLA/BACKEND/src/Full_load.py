import os
import pandas as pd

from src.data_extraction import extract_sapsqlserver_data
from src.aws_client import upload_to_s3, move_to_archive
from src.azure_client import upload_to_azure
from src.Create_scripts import create_databricks_objects, create_snowflake_objects
from src.data_load import load_s3_to_databricks, load_s3_to_snowflake, load_azure_to_databricks
from src.connections import get_Source_connection, get_Target_connection

from src.custom_logger import get_logger
from src.pipeline_log_report import PipelineLogger
from src.row_validation import (
    get_source_row_count,
    get_target_row_count,
    get_parquet_row_count
)

logger = get_logger()

# Determine project base directory
base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Initialize pipeline logger
pipeline_logger = PipelineLogger(base_dir)

def full_load(source: str, cloud: str, target: str) -> None:
    """
    Executes the full migration pipeline.

    Steps performed for each table:
    1. Read metadata to identify tables to migrate
    2. Extract data from source SQL Server
    3. Write extracted data to local parquet files
    4. Upload parquet files to cloud storage (S3)
    5. Create corresponding Databricks/Snowflake tables
    6. Load parquet data into target using COPY INTO
    7. Capture row counts and execution metrics for logging
    """
    log = None
    table = None

    try:
        # Build paths for configuration and metadata files
        config_path = os.path.join(base_dir, "config", f"{source}_{cloud}_{target}.cfg")
        metadata_path = os.path.join(base_dir, "metadata", f"{source}_metadata.csv")

        # Validate required files
        if not os.path.exists(config_path):
            message = f"Error: Config file not found at {config_path}"
            print(message)
            logger.info(message)
            return

        if not os.path.exists(metadata_path):
            message = f"Error: Metadata file not found at {metadata_path}"
            print(message)
            logger.info(message)
            return

        # Establish connections to source system
        source_conn = get_Source_connection(config_path, source)

        # Load table metadata
        metadata = pd.read_csv(metadata_path)

        # Iterate through each table listed in metadata
        for _, row in metadata.iterrows():

            database = row["DATABASE"]
            schema = row["SCHEMA"]
            table = row["TABLE"]

            # Start logging record for the table
            log = pipeline_logger.start_table_log(
                source,
                cloud,
                target,
                database,
                schema,
                table
            )

            try:
                # Clean table name for filesystem compatibility
                safe_table = table.replace("/", "_")

                # Build folder structure used for extraction and upload
                folder_structure = f"{database}/{schema}/{safe_table}"
                
                print(f"Extracting {database}.{schema}.{table}")
                logger.info(f"Starting extraction for {database}.{schema}.{table}")
                
                local_folder_path = os.path.join(
                    base_dir,
                    "Extract",
                    folder_structure
                )

                print(f"\nProcessing {database}.{schema}.{table}")

                # Retrieve row count from source database
                src_count = get_source_row_count(
                    source_conn,
                    database,
                    schema,
                    table
                )

                log["source_row_count"] = src_count

                # Extract data from source database and write parquet file
                file_path = extract_sapsqlserver_data(
                    source_conn,
                    local_folder_path,
                    database,
                    schema,
                    table
                )

                if not file_path:
                    message = f"Error extracting data for {database}.{schema}.{table}"
                    print(message)
                    logger.info(message)
                    return
                
                # Validate parquet row count
                parquet_count = get_parquet_row_count(file_path)

                log["parquet_row_count"] = parquet_count
                log["parquet_file_path"] = file_path
                log["extraction_status"] = "SUCCESS"

                # Upload parquet file to Cloud
                file_name = os.path.basename(file_path)

                if cloud.lower() == "aws":
                    move_to_archive(config_path, file_name, folder_structure)
                    
                    print(f"Uploading {file_name} to AWS S3...")
                    logger.info(f"Uploading {file_name} to AWS S3...")

                    s3_path, s3_path_snow = upload_to_s3(
                        config_path,
                        file_name,
                        file_path,
                        folder_structure
                    )

                    log["s3_path"] = s3_path
                    log["upload_status"] = "SUCCESS"
                
                elif cloud == 'azure':
                    print(f"Uploading {file_name} to Azure Blob...")
                    logger.info(f"Uploading {file_name} to Azure Blob...")

                    cloud_path = upload_to_azure(
                        config_path,
                        file_name,
                        file_path,
                        folder_structure
                    )

                    log["cloud_path"] = cloud_path
                    log["upload_status"] = "SUCCESS"

                else:
                    raise Exception(f"Unsupported cloud provider: {cloud}")

                # Create target connection
                target_conn = get_Target_connection(config_path, target)
                
                mapping_path = os.path.join(
                    base_dir,
                    "Data_type_Mapping",
                    f"sqlserver_{target}.csv"
                )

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
                        target_conn,
                        config_path,
                        mapping_path,
                        database,
                        schema,
                        table
                    ) 

                message = f"Created table {database}.{schema}.{table} in {target}"
                print(message)
                logger.info(message)
                log["table_creation_status"] = "SUCCESS"

                if target == 'databricks':
                    if cloud.lower() == 'aws':
                        # Load data from S3 into Databricks
                        s3_folder = os.path.dirname(s3_path) + "/"
                        load_s3_to_databricks(
                            config_path,
                            s3_folder,
                            schema,
                            table
                        )

                    if cloud.lower() == 'azure':
                        load_azure_to_databricks(config_path, schema, table, folder_structure)
                
                elif target == 'snowflake':
                    load_s3_to_snowflake(
                        config_path,
                        s3_path_snow,
                        schema,
                        table
                    )

                

                log["load_status"] = "SUCCESS"

                # Retrieve row count from target system for validation
                tgt_count = get_target_row_count(
                    target_conn,
                    database,
                    schema,
                    table
                )

                log["target_row_count"] = tgt_count
                log["status"] = "SUCCESS"

                print("Migration completed.")
                logger.info("Migration completed.")

            except FileNotFoundError as e:
                logger.info(f"Required file missing: {str(e)}")
                raise FileNotFoundError(f"Required file missing: {str(e)}")

            except KeyError as e:
                logger.info(f"Missing required metadata/config key: {str(e)}")
                raise KeyError(f"Missing required metadata/config key: {str(e)}")

            except Exception as e:
                logger.info(f"Migration pipeline failed: {str(e)}")
                raise Exception(f"Migration pipeline failed: {str(e)}")
            
    except Exception as e:
        # Capture errors and mark table migration as failed
        if log:
            log["status"] = "FAILED"
            log["error_message"] = str(e)

        print(f"FAILED: {table} -> {str(e)}")

    finally:
        # Finalize log entry for the table
        if log:
            pipeline_logger.finalize_table_log(log)

    # Save pipeline logs after processing all tables
    pipeline_logger.save_logs()

    print("\nMigration completed.")
