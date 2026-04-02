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
            df = df.copy()
            for col in df.columns:
                if str(df[col].dtype).startswith("datetime64"):
                    df[col] = df[col].astype("datetime64[us]")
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
        os.makedirs(local_folder_path, exist_ok=True)

        query = f"SELECT * FROM [{database}].[{schema}].[{table}]"

        df = query_execution(conn, "sapsqlserver", query)

        safe_table = table.replace("/", "_")

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        parquet_file = f"{safe_table}_{timestamp}.parquet"
        parquet_file_path = os.path.join(local_folder_path, parquet_file)

        logger.info("Schema retrieved")
        logger.info(df.dtypes)

        table_arrow = pa.Table.from_pandas(
            df,
            preserve_index=False
        )

        pq.write_table(
            table_arrow,
            parquet_file_path,
            compression="snappy"
        )

        # ---------- RECONCILIATION ----------
        parquet_df = pq.read_table(parquet_file_path).to_pandas()

        source_count = len(df)
        parquet_count = len(parquet_df)

        logger.info(f"Source count: {source_count}")
        logger.info(f"Parquet count: {parquet_count}")

        if source_count != parquet_count:
            raise Exception(
                f"Reconciliation failed: Source={source_count} Parquet={parquet_count}"
            )

        logger.info("Reconciliation Passed")

        logger.info(f"Parquet file created at {parquet_file_path}")
        logger.info(f"Extraction completed for {table}")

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