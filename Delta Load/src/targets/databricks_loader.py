# def load_to_databricks(spark, cloud_path, table):
#
#     # convert to s3a path for spark
#     cloud_path = cloud_path.replace("s3://", "s3a://")
#
#     df = spark.read.parquet(cloud_path)
#
#     df.write \
#         .format("delta") \
#         .mode("append") \
#         .saveAsTable(table)
#
# import logging
# from databricks import sql
# from elt.src.parse_config import parse_config
#
# logger = logging.getLogger("data_accelerator")
#
#
# def copy_into_databricks(table, s3_path, config_path, configfile, database, schema):
#
#     cfg = parse_config(config_path, configfile=configfile, target_type="databricks")
#
#     conn = sql.connect(
#         server_hostname=cfg["databricks"]["server_hostname"],
#         http_path=cfg["databricks"]["http_path"],
#         access_token=cfg["databricks"]["access_token"]
#     )
#
#     cursor = conn.cursor()
#
#     full_table = f"{database}.{schema}.{table}"
#
#     query = f"""
#     COPY INTO {full_table}
#     FROM '{s3_path}'
#     FILEFORMAT = PARQUET
#     """
#
#     logger.info(f"Executing: {query}")
#
#     cursor.execute(query)
#
#     cursor.close()
#     conn.close()
#
#     logger.info(f"Loaded data into {full_table}")


import logging
from databricks import sql
from elt.src.parse_config import parse_config

logger = logging.getLogger("data_accelerator")


def copy_into_databricks(table, s3_path, config_path, configfile, database, schema):
    cfg = parse_config(config_path, configfile=configfile, target_type="databricks")

    conn = None
    cursor = None

    try:
        conn = sql.connect(
            server_hostname=cfg["databricks"]["server_hostname"],
            http_path=cfg["databricks"]["http_path"],
            access_token=cfg["databricks"]["access_token"]
        )

        cursor = conn.cursor()

        full_table = f"{database}.{schema}.{table}"

        query = f"""
        COPY INTO {full_table}
        FROM '{s3_path}'
        FILEFORMAT = PARQUET
        """

        logger.info(f"Executing Databricks COPY INTO for path: {s3_path}")
        cursor.execute(query)
        logger.info(f"Loaded data into {full_table} from {s3_path}")

    finally:
        if cursor is not None:
            cursor.close()
        if conn is not None:
            conn.close()