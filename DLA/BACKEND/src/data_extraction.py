import pandas as pd
import os
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime
from src.custom_logger import get_logger
logger = get_logger()

def query_execution(connection, source, query):
    """
    Executes a query on the specified source system and returns results in chunks.

    Parameters
    ----------
    connection : database connection
    source : source system type (e.g., sapsqlserver)
    query : SQL query to execute

    Returns
    -------
    generator
        Generator yielding pandas DataFrame chunks
    """

    try:
        if source == "sapsqlserver":
            df = pd.read_sql(
                query,
                connection,
                coerce_float=True
            )
            return df
        else:
            logger.info(f"Unsupported source type: {source}")
            raise ValueError(f"Unsupported source type: {source}")

    except Exception as e:
        logger.info(f"Query execution failed: {str(e)}")
        raise Exception(f"Query execution failed: {str(e)}")


def extract_sapsqlserver_data(conn, local_folder_path, database, schema, table):
    """
    Extracts data from a SQL Server table and saves it as a Parquet file.

    Parameters
    ----------
    conn : SQL Server connection
    local_folder_path : Local directory where parquet file will be saved
    database : Source database name
    schema : Source schema name
    table : Source table name

    Returns
    -------
    str
        Path to the generated parquet file
    """
    logger.info(f"Starting extraction for {database}.{schema}.{table}")
    try:
        # Ensure the output directory exists
        os.makedirs(local_folder_path, exist_ok=True)

        # Query to extract full table
        query = f"SELECT * FROM [{database}].[{schema}].[{table}]"

        # Execute query in chunks
        chunk = query_execution(conn, "sapsqlserver", query)

        # Replace invalid characters in table name
        safe_table = table.replace("/", "_")

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        parquet_file = f"{safe_table}_{timestamp}.parquet"
        parquet_file_path = os.path.join(local_folder_path, parquet_file)

        writer = None

        # Process each chunk and write to parquet
        # for chunk in chunks:
        logger.info("schema retrieved")
        logger.info(chunk.dtypes)
        print("Chunk schema:")
        print(chunk.dtypes)

        table_arrow = pa.Table.from_pandas(
            chunk,
            preserve_index=False
        )

        # Initialize parquet writer using first chunk schema
        if writer is None:
            writer = pq.ParquetWriter(
                parquet_file_path,
                table_arrow.schema
            )

        writer.write_table(table_arrow)

        # writer.write_table(table_arrow,
        #     parquet_file_path,
        #     compression="snappy",          # ⭐ Lossless compression
        #     use_dictionary=True,           # ⭐ improves compression
        #     data_page_size=1048576         # ⭐ production tuning
        #     )
        
        # Close writer after writing all chunks
        if writer:
            writer.close()

        
        logger.info(f"Parquet file created at {parquet_file_path}")
        logger.info(f"Extraction completed for {table}")

        print(f"Saved -> {parquet_file_path}")
        print("Extraction completed.")

        return parquet_file_path

    except FileNotFoundError:
        logger.info(f"Invalid folder path: {local_folder_path}")
        raise FileNotFoundError(f"Invalid folder path: {local_folder_path}")

    except pd.errors.DatabaseError as e:
        logger.info(f"Database query failed: {str(e)}")
        raise Exception(f"Database query failed: {str(e)}")

    except Exception as e:
        logger.info(f"Error during data extraction: {str(e)}")
        raise Exception(f"Error during data extraction: {str(e)}")