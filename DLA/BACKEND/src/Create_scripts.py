import pandas as pd
from src.connections import databricks_connection
from src.connections import sap_sapsqlserver_connection
from src.parse_config import parse_config

def create_databricks_table(config_path, mapping_path, database, schema, table):

    # SQL Server connection
    sql_conn = sap_sapsqlserver_connection(config_path)

    config = parse_config(config_path)
 
    db_cfg = config["databricks"]
 
    
    catalog = db_cfg["catalog"]

    query = f"""
    SELECT 
        COLUMN_NAME,
        DATA_TYPE
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_CATALOG = '{database}'
    AND TABLE_SCHEMA = '{schema}'
    AND TABLE_NAME = '{table}'
    ORDER BY ORDINAL_POSITION
    """

    

    columns_df = pd.read_sql(query, sql_conn)

    print(columns_df)
    sql_conn.close()
    mapping = pd.read_csv(mapping_path)

    mapping_dict = dict(
        zip(mapping["SQLSERVER"].str.lower(),
            mapping["DATABRICKS"])
    )

    columns = []

    for _, col in columns_df.iterrows():

        col_name = col["COLUMN_NAME"]
        dtype = col["DATA_TYPE"].lower()

        db_type = mapping_dict.get(dtype, "STRING")

        columns.append(f"{col_name} {db_type}")

    column_sql = ",\n".join(columns)
    safe_table = table.replace("/", "_")

    Create_catalog = f"CREATE CATALOG IF NOT EXISTS {catalog};"
    Create_Schema = f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema};"
    create_Table = f"""

    CREATE TABLE IF NOT EXISTS {catalog}.{schema}.{safe_table} (
    {column_sql}
    )
    USING DELTA
    """

    conn = databricks_connection(config_path)
    cursor = conn.cursor()

    
    cursor.execute(Create_catalog)

    
    cursor.execute(Create_Schema)

    print(f"Creating Table {table}")
    cursor.execute(create_Table)
    

    cursor.close()
    conn.close()

    print(f"Table created: {catalog}.{schema}.{table}")