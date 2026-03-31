import snowflake.connector
import pandas as pd
import configparser
from datetime import datetime
import os

script_dir = os.path.dirname(os.path.abspath(__file__))

# use parse congig file to get connection details and stage name
def read_config():
    config = configparser.ConfigParser()

    config_path = os.path.join(script_dir, "sapsqlserver_aws_snowflake.cfg")

    files = config.read(config_path)

    if not files:
        raise Exception(f"Config file not found: {config_path}")

    print("Reading config from:", config_path)
    return config

# use snowflake connector to connect to snowflake using details from config file
def get_connection(cfg):
    conn = snowflake.connector.connect(
        user=cfg["SNOWFLAKE"]["user"],
        password=cfg["SNOWFLAKE"]["password"],
        account=cfg["SNOWFLAKE"]["account"],
        warehouse=cfg["SNOWFLAKE"]["warehouse"],
        role=cfg["SNOWFLAKE"]["role"]
    )
    return conn


# call this itteration inside the main function and proceed with the rest of the steps like get columns, generate merge sql, write to file etc.
def read_metadata(file):
    df = pd.read_csv(file)
    tables = []

    for _, row in df.iterrows():
        keys = [k.strip() for k in row["primary_key"].split(",")]

        tables.append({
            "database": row["database"],
            "schema": row["schema"],
            "table": row["table_name"],
            "primary_keys": keys
        })

    return tables


def build_stage_path(stage, database, schema, table):
    stage_full = f"{database}_TGT.PUBLIC.{stage}"
    return f"@{stage_full}/{database.lower()}/{schema.lower()}/{table.lower()}/incremental/"


def generate_copy(database, schema, table, stage):
    raw_db = f"{database}_RAW"
    raw_table = f"{raw_db}.{schema}.{table}"

    stage_path = build_stage_path(stage, database, schema, table)

    copy_sql = f"""
    COPY INTO {raw_table}
    FROM {stage_path}
    PATTERN = '.*\.parquet'
    FILE_FORMAT = (TYPE = PARQUET)
    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
    ON_ERROR = CONTINUE
    FORCE = FALSE;
    """
    print(copy_sql)

    return copy_sql


def get_columns(conn, database, schema, table):
    raw_db = f"{database}_RAW"

    query = f"""
    SELECT COLUMN_NAME
    FROM {raw_db}.INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = '{schema.upper()}'
    AND TABLE_NAME = '{table.upper()}'
    ORDER BY ORDINAL_POSITION
    """

    print("Executing column retrieval query:\n", query)

    cur = conn.cursor()
    cur.execute(query)
    cols = [row[0] for row in cur.fetchall()]

    # Remove metadata columns
    cols = [c for c in cols if c not in ['LOAD_TS','FILE_NAME']]

    print("Columns Found:", cols)
    return cols
def generate_merge(database, schema, table, primary_keys, columns):
    print(primary_keys)
    print("pk in merge")
    raw_db = f"{database}_RAW"
    tgt_db = f"{database}_TGT"

    tgt = f'{tgt_db}.{schema}.{table}'
    raw = f'{raw_db}.{schema}.{table}'

    # Columns to exclude from target
    exclude_cols = ['SOFT_DELETE', 'LOAD_TS', 'FILE_NAME']

    target_columns = [col for col in columns if col not in exclude_cols]

    # Update columns (exclude primary keys)
    update_cols = [col for col in target_columns if col not in primary_keys]
    update_set = ", ".join([f"t.{col}=r.{col}" for col in update_cols])

    insert_cols = ", ".join(target_columns)
    insert_vals = ", ".join([f"r.{col}" for col in target_columns])

    pk_condition = " AND ".join([f"t.{pk}=r.{pk}" for pk in primary_keys])

    merge_sql = f"""
    MERGE INTO {tgt} t
    USING (
        SELECT *
        FROM (
            SELECT *,
                   ROW_NUMBER() OVER (
                       PARTITION BY {','.join(primary_keys)}
                       ORDER BY LOAD_TS DESC
                   ) rn
            FROM {raw}
        )
        WHERE rn = 1
    ) r
    ON {pk_condition}
 
    WHEN MATCHED AND r.SOFT_DELETE = 1 THEN DELETE
 
    WHEN MATCHED AND r.SOFT_DELETE = 0 THEN
        UPDATE SET {update_set}, t.UPDATE_TS = CURRENT_TIMESTAMP
 
    WHEN NOT MATCHED AND r.SOFT_DELETE = 0 THEN
        INSERT ({insert_cols}, INSERT_TS)
        VALUES ({insert_vals}, CURRENT_TIMESTAMP);
    """

    return merge_sql

def truncate_raw(database, schema, table):
    query = f"""
        TRUNCATE TABLE {database}_RAW.{schema}.{table};
"""
    return query

def create_logger(conn, database):
    tgt_db = f"{database}_TGT"

    sql = f"""
    CREATE TABLE IF NOT EXISTS {tgt_db}.PUBLIC.PIPELINE_LOG (
        table_name STRING,
        start_time TIMESTAMP,
        end_time TIMESTAMP,
        status STRING,
        message STRING
    );
    """
    conn.cursor().execute(sql)

def write_sql_to_file(script_dir,database, schema, table, copy_sql, merge_sql):
    file_name = f"{database}_{schema}_{table}.sql"
    file_path = os.path.join(script_dir, file_name)


    with open(file_path, "w") as f:
        f.write("-- COPY INTO RAW\n")
        f.write(copy_sql)
        f.write("\n\n")
        f.write("-- MERGE INTO TARGET\n")
        f.write(merge_sql)

    print(f"SQL file generated: {file_name}")


# def run_pipeline():
#     cfg = read_config()
#     conn = get_connection(cfg)
#     stage = cfg["AWS"]["stage"]
#
#     metadata = read_metadata(r"D:\Incremental_test\metadata.csv")
#
#     create_logger(conn, metadata[0]["database"])
#
#     for table in metadata:
#         db = table["database"]
#         schema = table["schema"]
#         tbl = table["table"]
#         pk = table["primary_keys"]
#
#         print("\n===================================")
#         print(f"Processing Table: {tbl}")
#         print("===================================")
#
#         start_time = datetime.now()
#
#         try:
#             # COPY SQL
#             copy_sql = generate_copy(db, schema, tbl, stage)
#
#             # GET COLUMNS
#             columns = get_columns(conn, db, schema, tbl)
#
#             # MERGE SQL
#             merge_sql = generate_merge(db, schema, tbl, pk, columns)
#
#             # WRITE TO FILE INSTEAD OF EXECUTE
#             write_sql_to_file(script_dir,db, schema, tbl, copy_sql, merge_sql)
#             status = "SUCCESS"
#             msg = "SQL generated successfully. Please execute the SQL file to run the pipeline."
#         except Exception as e:
#             status = "FAILED"
#             msg = str(e)
#             print("ERROR:", e)
#
#         end_time = datetime.now()
#
#         tgt_db = f"{db}_TGT"
#
#         log_sql = f"""
#         INSERT INTO {tgt_db}.PUBLIC.PIPELINE_LOG
#         VALUES (
#             '{tbl}',
#             '{start_time}',
#             '{end_time}',
#             '{status}',
#             '{msg}'
#         );
#         """
#
#         conn.cursor().execute(log_sql)
#
#     conn.close()


def load_to_snowflake(cfg,db,schema,tbl,pk,stage ):
    print(f"pk in load snoflake {pk}")

    # 🔥 Ensure PK is always a list
    if isinstance(pk, str):
        pk = [pk]

    conn = snowflake.connector.connect(
        user=cfg["snowflake"]["user"],
        password=cfg["snowflake"]["password"],
        account=cfg["snowflake"]["account"],
        warehouse=cfg["snowflake"]["warehouse"],
        database=cfg["snowflake"]["database"],
        schema=cfg["snowflake"]["schema"]
    )

    cur = conn.cursor()

    # print(f"🔹 Copying data from: {cloud_path}")
    #
    # copy_sql = f"""
    # COPY INTO {table}
    # FROM '{cloud_path}'
    # FILE_FORMAT = (TYPE = PARQUET)
    # MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
    # ON_ERROR = 'CONTINUE'
    # """
    copy_sql = generate_copy(db, schema, tbl, stage)

    # GET COLUMNS
    columns = get_columns(conn, db, schema, tbl)

    # MERGE SQL
    merge_sql = generate_merge(db, schema, tbl, pk, columns)

    truncate_sql = truncate_raw(db,schema,tbl)

    # WRITE TO FILE INSTEAD OF EXECUTE
    write_sql_to_file(script_dir, db, schema, tbl, copy_sql, merge_sql)
    status = "SUCCESS"
    msg = "SQL generated successfully. Please execute the SQL file to run the pipeline."

    cur.execute(copy_sql)

    print("✅ COPY INTO completed successfully")

    cur.execute(merge_sql)
    print('Merge successfull')
    cur.execute(truncate_sql)
    print("Truncate Raw stage table success")

    conn.commit()
    cur.close()
    conn.close()