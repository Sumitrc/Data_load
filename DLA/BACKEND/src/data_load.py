from databricks import sql
from src.parse_config import parse_config
from src.connections import databricks_connection
from src.custom_logger import get_logger
logger = get_logger()


def load_s3_to_databricks(config_path, s3_path, Schema, table_name):
    """
    Loads Parquet data from S3 into an existing Databricks Delta table using COPY INTO.

    Parameters
    ----------
    config_path : str
        Path to configuration file
    s3_path : str
        S3 folder path containing parquet files (example: s3://bucket/path/)
    Schema : str
        Target schema in Databricks
    table_name : str
        Target table name
    """

    try:
        # Read configuration
        config = parse_config(config_path)
        db_cfg = config["databricks"]

        # Get catalog name
        catalog = db_cfg["catalog"]

        # Replace invalid characters in table name
        safe_table = table_name.replace("/", "_")

        # Construct full table name
        full_table = f"{catalog}.{Schema}.{safe_table}"

        # COPY INTO SQL statement to load parquet files from S3
        copy_sql = f"""
        COPY INTO {full_table}
        FROM '{s3_path}'
        FILEFORMAT = PARQUET
        COPY_OPTIONS ('mergeSchema'='true','force'='false')
        """

        logger.info("Connecting to Databricks")
        print("Connecting to Databricks...")

        # Create Databricks connection
        connection = databricks_connection(config_path)

        # Execute COPY INTO command
        with connection.cursor() as cursor:

            logger.info(f"Running COPY INTO for table: {full_table}")
            logger.info(f"S3 Source: {s3_path}")
            print(f"Running COPY INTO for table: {full_table}")
            print(f"S3 Source: {s3_path}")
            # print("Executing SQL:")
            # print(copy_sql)

            cursor.execute(copy_sql)

            logger.info("COPY INTO completed successfully")
            print("COPY INTO completed successfully")

            return True

    except KeyError as e:
        logger.info(f"Missing configuration key: {e}")
        raise KeyError(f"Missing configuration key: {e}")

    except Exception as e:
        logger.info(f"Error during COPY INTO operation: {str(e)}")
        raise Exception(f"Error during COPY INTO operation: {str(e)}")