from databricks import sql
from src.parse_config import parse_config
from src.connections import databricks_connection

def load_s3_to_databricks(config_path, s3_path, Schema, table_name):
    """
    Loads parquet data from S3 into an existing Databricks table using COPY INTO.
 
    Parameters
    ----------
    config_path : str
        Path to configuration file
    s3_path : str
        Base S3 path (example: s3://bucket)
    table_name : str
        Target table name
    """
 
    # Read config
    config = parse_config(config_path)
 
    db_cfg = config["databricks"]
 
    
    catalog = db_cfg["catalog"]
    safe_table = table_name.replace("/", "_")
    # Build full table name
    full_table = f"{catalog}.{Schema}.{safe_table}"
 
    # Build S3 file path dynamically
    # s3_file_path = f"{s3_path.rstrip('/')}/{table_name}.parquet"
 
    # COPY INTO query
    copy_sql = f"""
    COPY INTO {full_table}
    FROM '{s3_path}'
    FILEFORMAT = PARQUET
COPY_OPTIONS ('mergeSchema'='true','force'='false')    """
 
    try:
        print("Connecting to Databricks...")

        connection = databricks_connection(config_path)
        
 
        with connection.cursor() as cursor:

            print(f"Running COPY INTO for table: {full_table}")
            print(f"S3 Source: {s3_path}")
            print("Executing SQL:")
            print(copy_sql)

            
            cursor.execute(copy_sql)

            print("COPY INTO completed successfully")

            return True
 
    except Exception as e:
        print(f"Error during COPY INTO: {str(e)}")
        raise