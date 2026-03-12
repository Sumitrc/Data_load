import os
import pandas as pd
from src.connections import get_Source_connection, get_Target_connection
from src.data_extraction import extract_sapsqlserver_data
from src.aws_client import upload_to_s3, move_to_archive
from src.Create_scripts import create_databricks_table
from src.data_load import load_s3_to_databricks
from src.custom_logger import get_logger
logger = get_logger()

# Root project directory (kept consistent with other modules)
base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def Full_Load(source, cloud, target):
    """
    Executes a full data migration pipeline.

    Pipeline Flow:
    Source DB → Extract to Parquet → Upload to S3 → Create Databricks Table → Load Data

    Parameters
    ----------
    source : str
        Source platform (e.g., sapsqlserver)
    cloud : str
        Cloud provider (e.g., aws)
    target : str
        Target system (e.g., databricks)
    """

    try:
               

        # Build configuration and metadata paths
        config_path = os.path.join(base_dir, "config", f"{source}_{cloud}_{target}.cfg")
        metadata_path = os.path.join(base_dir, "metadata", f"{source}_metadata.csv")

        # Validate required files
        if not os.path.exists(config_path):
            print(f"Error: Config file not found at {config_path}")
            logger.info(f"Error: Config file not found at {config_path}")
            return

        if not os.path.exists(metadata_path):
            print(f"Error: Metadata file not found at {metadata_path}")
            logger.info(f"Error: Metadata file not found at {metadata_path}")
            return

        # Create source connection
        Source_Conn = get_Source_connection(config_path, source)

        # Read metadata file containing tables to migrate
        metadata = pd.read_csv(metadata_path)

        for _, row in metadata.iterrows():

            database = row["DATABASE"]
            schema = row["SCHEMA"]
            table = row["TABLE"]

            # Clean table name for filesystem compatibility
            safe_table = table.replace("/", "_")

            # Folder structure used for extraction and S3 upload
            folder_structure = f"{database}/{schema}/{safe_table}"
            local_folder_path = os.path.join(base_dir, "Extract", folder_structure)

            print(f"Extracting {database}.{schema}.{table}")
            logger.info(f"Starting extraction for {database}.{schema}.{table}")

            # Extract data from source database
            file_path = extract_sapsqlserver_data(
                Source_Conn,
                local_folder_path,
                database,
                schema,
                table
            )

            if not file_path:
                print(f"Error extracting data for {database}.{schema}.{table}")
                logger.info(f"Error extracting data for {database}.{schema}.{table}")
                return

            file_name = os.path.basename(file_path)

            # Upload extracted data to cloud storage
            if cloud.lower() == "aws":

                # print(f"Archiving previous files for {file_name}...")
                move_to_archive(config_path, file_name, folder_structure)

                print(f"Uploading {file_name} to AWS S3...")
                logger.info(f"Uploading {file_name} to AWS S3...")
                S3_path = upload_to_s3(config_path, file_name, file_path, folder_structure)

            else:
                print(f"Unknown cloud type: {cloud}")
                return

            # Datatype mapping file
            mapping_path = os.path.join(
                base_dir,
                "Data_type_Mapping",
                "sqlserver_databricks.csv"
            )

            database = row["DATABASE"]
            schema = row["SCHEMA"]
            table = row["TABLE"]

            # Create target connection
            Target_Conn = get_Target_connection(config_path, target)

            # Create Databricks table
            create_databricks_table(
                Source_Conn,
                Target_Conn,
                config_path,
                mapping_path,
                database,
                schema,
                table
            )

            print(f"Created table {database}.{schema}.{table}")
            logger.info(f"Created table {database}.{schema}.{table}")

            # Determine S3 folder path for COPY INTO
            S3_folder = os.path.dirname(S3_path) + "/"

            # Load data into Databricks
            load_s3_to_databricks(
                config_path,
                S3_folder,
                schema,
                table
            )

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