import pyarrow.parquet as pq
import pandas as pd

def get_source_row_count(conn, database, schema, table):
    query = f"SELECT COUNT(*) as row_count FROM [{database}].[{schema}].[{table}]"
    df = pd.read_sql(query, conn)
    return int(df.iloc[0]["row_count"])


def get_parquet_row_count(parquet_path):
    parquet_file = pq.ParquetFile(parquet_path)
    return parquet_file.metadata.num_rows

def get_target_row_count(conn, catalog, schema, table, target=None):


    raw_catalog = f"{catalog}_raw"
    tgt_catalog = f"{catalog}_tgt"
    safe_table = table.replace("/", "_")

    if target == "bigquery":
        query = f"""
        SELECT COUNT(*) as count
        FROM `{conn.project}.{schema}.{safe_table}`
        """
        result = conn.query(query).result()
        return list(result)[0]["count"]

    else:
        query = f"SELECT COUNT(*) FROM {tgt_catalog}.{schema}.{safe_table}"
        cursor = conn.cursor()
        cursor.execute(query)
        return cursor.fetchone()[0]