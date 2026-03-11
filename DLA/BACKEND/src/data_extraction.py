import pandas as pd
import os
import pyarrow as pa
import pyarrow.parquet as pq
from src.connections import sap_sapsqlserver_connection

def query_execution(connection, source,query):
    if source == "sapsqlserver":
        df = pd.read_sql(query, connection, coerce_float=True,chunksize=100000)
        return df
   

def extract_sapsqlserver_data(config_path,local_folder_path, database, schema, table):

    os.makedirs(local_folder_path, exist_ok=True)

    conn = sap_sapsqlserver_connection(config_path)

    query = f"SELECT * FROM [{database}].[{schema}].[{table}]"

    chunks = query_execution(conn, "sapsqlserver", query)

    safe_table = table.replace("/", "_")
    parquet_file = f"{safe_table}.parquet"
    parquet_file_path = os.path.join(local_folder_path, parquet_file)

    writer = None

    for chunk in chunks:

        print("Chunk schema:")
        print(chunk.dtypes)

        table_arrow = pa.Table.from_pandas(chunk, preserve_index=False)

        if writer is None:
            writer = pq.ParquetWriter(parquet_file_path, table_arrow.schema)

        writer.write_table(table_arrow)

    if writer:
        writer.close()

    print(f"Saved -> {parquet_file_path}")

    conn.close()

    print("Extraction completed.")

    return parquet_file_path