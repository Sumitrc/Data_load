"""
Data Load Module

Handles loading parquet data from cloud storage into:
    - Databricks Delta Tables
    - Snowflake Tables
"""

from src.parse_config import parse_config
from src.connections import databricks_connection, snowflake_connection
from src.custom_logger import get_logger

logger = get_logger()


# -------------------------------------------------------------------
# Load from S3 to Databricks
# -------------------------------------------------------------------

def load_s3_to_databricks(
    config_path: str,
    s3_path: str,
    schema: str,
    table_name: str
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

        safe_table = table_name.replace("/", "_")
        full_table = f"{catalog}.{schema}.{safe_table}"

        copy_sql = f"""
        COPY INTO {full_table}
        FROM '{s3_path}'
        FILEFORMAT = PARQUET
        FORMAT_OPTIONS ('mergeSchema' = 'true')
        COPY_OPTIONS ('force' = 'true')
        """

        logger.info(f"Loading data into Databricks table {full_table}")
        logger.info(f"S3 Path: {s3_path}")

        connection = databricks_connection(config_path)

        with connection.cursor() as cursor:
            cursor.execute(copy_sql)

        logger.info("Databricks COPY INTO completed successfully")
        return True

    except Exception as e:
        logger.error(f"Databricks load failed: {str(e)}")
        raise


# -------------------------------------------------------------------
# Load from S3 to Snowflake
# -------------------------------------------------------------------

def load_s3_to_snowflake(
    config_path: str,
    s3_path: str,
    schema: str,
    table_name: str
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
        stage = sf_cfg.get("stage", "external_s3_stage")

        safe_table = table_name.replace("/", "_")
        full_table = f"{database}.{schema}.{safe_table}"

        copy_sql = f"""
        COPY INTO {full_table}
        FROM @{stage}/{s3_path}
        FILE_FORMAT = (TYPE = PARQUET)
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        ON_ERROR = CONTINUE
        FORCE = TRUE
        """

        logger.info(f"Loading data into Snowflake table {full_table}")

        conn = snowflake_connection(config_path)

        with conn.cursor() as cursor:
            cursor.execute(copy_sql)

        conn.close()

        logger.info("Snowflake COPY INTO completed successfully")
        return True

    except Exception as e:
        logger.error(f"Snowflake load failed: {str(e)}")
        raise


# -------------------------------------------------------------------
# Load from Azure to Databricks
# -------------------------------------------------------------------

def load_azure_to_databricks(
    config_path: str,
    schema: str,
    table_name: str,
    folder_structure: str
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

        conn = databricks_connection(config_path)

        with conn.cursor() as cursor:
            cursor.execute(copy_sql)

        logger.info("Azure to Databricks load completed")
        return True

    except Exception as e:
        logger.error(f"Azure Databricks load failed: {str(e)}")
        raise