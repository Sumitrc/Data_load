# =========================================
# checksum
# =========================================
import os
import shutil
import tempfile
from datetime import datetime
from typing import Tuple, Optional

import logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import max as spark_max, col, md5, concat_ws
from elt.src.control_table import update_pipeline_run_end
from elt.src.connections import query_execution
from elt.src.custom_logger import log_dataframe
from elt.src.cloud_aws import upload_to_s3, move_src_to_archive_aws

from elt.src.targets.databricks_loader import copy_into_databricks
logger = logging.getLogger("data_accelerator")

from pyspark.sql.functions import (
    max as spark_max,
    col,
    md5,
    concat_ws,
    collect_list,
    sort_array,
    lit
)

# ==========================================================
# 1️ FULL LOAD EXTRACTION
# ==========================================================
def extraction_full(
        spark: SparkSession,
        src_db_type: str,
        database_name: str,
        schema_name: str,
        obj_type: str,
        src_tbl_name: str,
        insrt_time_col: str,
        updt_time_col: str,
        column_names: str,
        project_path: str,
        config_path: str,
        configfile: str
) -> Tuple[str, str, datetime]:
    query = f"SELECT {column_names} FROM {schema_name}.{src_tbl_name}"
    logger.info(f"Running FULL LOAD query: {query}")

    df = query_execution(spark, src_db_type, query, config_path, configfile)
    row_count = df.count()
    logger.info(f"Fetched {row_count} rows from table {src_tbl_name}")
    log_dataframe(df)

    # Find max timestamp
    max_vals = df.agg(
        spark_max(insrt_time_col).alias("max_insrt"),
        spark_max(updt_time_col).alias("max_updt")
    ).collect()[0]

    max_timestamp = max(max_vals["max_insrt"], max_vals["max_updt"])
    if max_timestamp is None:
        max_timestamp = datetime.utcnow()

    staging_root = f"{project_path}/extract"

    run_ts = datetime.now().strftime("%Y%m%d_%H%M%S")

    staging_dir = os.path.join(
        project_path,
        "extract",
        src_db_type,
        database_name,
        schema_name,
        obj_type,
        src_tbl_name,
        "incremental",
        run_ts
    )

    os.makedirs(staging_dir, exist_ok=True)

    file_name = f"{src_tbl_name}.parquet"
    df.write.mode("overwrite").parquet(staging_dir)

    logger.info(f"FULL LOAD saved → {staging_dir}/{file_name}")

    return staging_dir, file_name, max_timestamp


# ==========================================================
# 2️ TIMESTAMP-BASED INCREMENTAL EXTRACTION
# ==========================================================
def extraction_incremental(
        spark: SparkSession,
        src_db_type: str,
        database_name: str,
        schema_name: str,
        obj_type: str,
        src_tbl_name: str,
        insrt_time_col: str,
        updt_time_col: str,
        column_names: str,
        last_run_timestamp: str,
        project_path: str,
        config_path: str,
        configfile: str
) -> Tuple[Optional[str], Optional[str], Optional[datetime]]:
    query = f"""
        SELECT {column_names}
        FROM {schema_name}.{src_tbl_name}
        WHERE {insrt_time_col} > '{last_run_timestamp}'
           OR {updt_time_col} > '{last_run_timestamp}'
    """

    logger.info(f"Incremental Query:\n{query}")

    df = query_execution(spark, src_db_type, query, config_path, configfile)
    row_count = df.count()
    logger.info(f"Fetched {row_count} incremental rows from table {src_tbl_name}")

    if row_count == 0:
        return None, None, None

    log_dataframe(df)

    max_vals = df.agg(
        spark_max(insrt_time_col).alias("max_insrt"),
        spark_max(updt_time_col).alias("max_updt")
    ).collect()[0]

    max_timestamp = max(max_vals["max_insrt"], max_vals["max_updt"])

    staging_dir = os.path.join(
        project_path, "extract", src_db_type, database_name, schema_name, obj_type, src_tbl_name, "incremental"
    )

    if os.path.exists(staging_dir):
        shutil.rmtree(staging_dir)
    os.makedirs(staging_dir, exist_ok=True)

    file_name = f"{src_tbl_name}_incr.parquet"
    df.write.mode("overwrite").parquet(staging_dir)

    logger.info(f"Incremental saved → {staging_dir}/{file_name}")

    return staging_dir, file_name, max_timestamp

# ==========================================================
# BATCH HASH HELPERS
# ==========================================================
from pyspark.sql.functions import collect_list


def add_row_hash(df, pk):
    non_pk_cols = [c for c in df.columns if c.lower() != pk.lower()]
    return df.withColumn(
        "row_hash",
        md5(concat_ws("||", *non_pk_cols))
    )

# def compute_batch_hash(df):
#     return (
#         df.select("row_hash")
#           .agg(
#               md5(
#                   concat_ws(
#                       "||",
#                       sort_array(collect_list("row_hash"))
#                   )
#               ).alias("batch_hash")
#           )
#           .collect()[0]["batch_hash"]
#     )

from pyspark.sql.functions import sum as spark_sum

def compute_batch_hash(df):
    return (
        df.selectExpr("hash(row_hash) as h")
          .agg(spark_sum("h").alias("batch_hash"))
          .collect()[0]["batch_hash"]
    )

# ==========================================================
# HASH BATCH EXTRACTOR
# ==========================================================
def extract_hash_batches(
    spark,
    schema,
    table,
    pk,
    buckets,
    cfg
):

    batches = []

    for bucket in range(buckets):

        logger.info(f"[BATCH] Extracting bucket {bucket}/{buckets}")

        query = f"""
            SELECT *
            FROM {schema}.{table}
            WHERE ABS(CHECKSUM({pk})) % {buckets} = {bucket}
        """

        df = query_execution(
            spark,
            "sqlserver",
            query,
            cfg["config_path"],
            cfg["configfile"]
        )

        batches.append((bucket, df))

    return batches


# ==========================================================
# SNAPSHOT BATCH HASH CDC (UPDATED WITH SOFT DELETE)
# ==========================================================
def incremental_load_snapshot_compare(
    spark,
    meta: dict,
    cfg: dict,
    run_id,
    cloud_type: str,
        stage,
    target_type: str,
    buckets: int = 1
):

    database = meta["DATABASE_NAME"]
    schema = meta["SCHEMA_NAME"]
    table = meta["SRC_TBL_NAME"]
    pk = meta["PRIMARY_KEY_COL"].strip()

    logger.info(f"[BATCH CDC] Starting for table={table}")
    # timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    # --------------------------------------------------
    # CLOUD PATH
    # --------------------------------------------------
    if cloud_type == "aws":
        bucket_name = cfg["aws"]["s3_bucket_name"]
        base_path = f"s3a://{bucket_name}"
    elif cloud_type == "gcp":
        bucket_name = cfg["gcp"]["gcp_bucket_name"]
        base_path = f"gs://{bucket_name}"
    else:
        raise ValueError("Unsupported cloud type")

    batches = extract_hash_batches(
        spark, schema, table, pk, buckets, cfg
    )

    total_delta = 0

    # ==================================================
    # PROCESS EACH BUCKET
    # ==================================================
    for batch_id, today_df in batches:

        # Skip empty batch safely (1 job only)
        today_count = today_df.count()
        if today_count == 0:
            continue

        logger.info(f"\n========== Processing Batch {batch_id} ==========")

        today_df = add_row_hash(today_df, pk)

        snapshot_batch_path = (
            f"{base_path}/data/{database}/{schema}/{table}/"
            f"snapshot/batch_{batch_id}"
        )

        # --------------------------------------------------
        # READ PREVIOUS SNAPSHOT
        # --------------------------------------------------
        try:
            prev_snapshot_df = spark.read.parquet(snapshot_batch_path)
            prev_active_df = prev_snapshot_df.filter("soft_delete = 0")
            prev_deleted_df = prev_snapshot_df.filter("soft_delete = 1")
        except Exception:
            prev_active_df = None
            prev_deleted_df = None
            logger.info(f"[FIRST RUN] No snapshot for batch {batch_id}")

        # --------------------------------------------------
        # BATCH HASH SKIP LOGIC
        # --------------------------------------------------
        today_batch_hash = compute_batch_hash(today_df)

        write_snapshot = False

        if prev_active_df is None:
            write_snapshot = True
        else:
            prev_batch_hash = compute_batch_hash(prev_active_df)

            if prev_batch_hash != today_batch_hash:
                write_snapshot = True
            else:
                logger.info(f"[SKIP] Batch {batch_id} unchanged -> Skipping")

        if not write_snapshot:
            continue

        # --------------------------------------------------
        # CDC LOGIC
        # --------------------------------------------------
        if prev_active_df is None:

            delta_df = today_df.withColumn("soft_delete", lit(0))
            final_snapshot_df = delta_df

        else:

            today_hash_df = today_df.select(pk, "row_hash")
            prev_hash_df = prev_active_df.select(pk, "row_hash")

            inserted_df = (
                today_hash_df.select(pk)
                .subtract(prev_hash_df.select(pk))
            )

            updated_df = (
                today_hash_df
                .subtract(prev_hash_df)
                .select(pk)
                .subtract(inserted_df)
            )

            deleted_df = (
                prev_hash_df.select(pk)
                .subtract(today_hash_df.select(pk))
            )

            # Count once (explicit jobs)
            insert_count = inserted_df.count()
            update_count = updated_df.count()
            delete_count = deleted_df.count()

            logger.info(
                f"[CDC] Batch {batch_id} | "
                f"Inserted={insert_count}, "
                f"Updated={update_count}, "
                f"Deleted={delete_count}"
            )
            # #  only insert and updated will appear in databricks
            # delta_pks_df = inserted_df.union(updated_df)
            #
            # delta_df = (
            #     today_df
            #     .join(delta_pks_df, pk, "inner")
            #     .withColumn("soft_delete", lit(0))
            # )
            #
            # soft_delete_rows_df = (
            #     prev_active_df
            #     .join(deleted_df, pk, "inner")
            #     .withColumn("soft_delete", lit(1))
            # )
            delta_pks_df = inserted_df.union(updated_df)

            upsert_df = (
                today_df
                .join(delta_pks_df, pk, "inner")
                .withColumn("soft_delete", lit(0))
            )

            soft_delete_rows_df = (
                prev_active_df
                .join(deleted_df, pk, "inner")
                .withColumn("soft_delete", lit(1))
            )

            delta_df = upsert_df.unionByName(soft_delete_rows_df)

            # scd type 1

            # if prev_deleted_df is not None:
            #     final_snapshot_df = (
            #         today_df.withColumn("soft_delete", lit(0))
            #         .unionByName(soft_delete_rows_df)
            #         .unionByName(prev_deleted_df)
            #     )
            # else:
            #     final_snapshot_df = (
            #         today_df.withColumn("soft_delete", lit(0))
            #         .unionByName(soft_delete_rows_df)
            #     )

            # --------------------------------------------
            # ✅ PRESERVE UPDATED HISTORY (NEW ADDITION)
            # --------------------------------------------
            historical_updates = (
                prev_active_df
                .join(updated_df, pk, "inner")
                .withColumn("soft_delete", lit(1))
            )

            # --------------------------------------------
            # FINAL SNAPSHOT WITH HISTORY
            # --------------------------------------------
            if prev_deleted_df is not None:
                final_snapshot_df = (
                    today_df.withColumn("soft_delete", lit(0))  # latest
                    .unionByName(historical_updates)  # OLD updated rows
                    .unionByName(soft_delete_rows_df)  # deletes
                    .unionByName(prev_deleted_df)  # old deletes
                )
            else:
                final_snapshot_df = (
                    today_df.withColumn("soft_delete", lit(0))
                    .unionByName(historical_updates)
                    .unionByName(soft_delete_rows_df)
                )

        # --------------------------------------------------
        # WRITE INCREMENTAL
        # --------------------------------------------------
        delta_count = delta_df.count()

        if delta_count > 0:

            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

            incr_path = (
                f"{base_path}/data/{database}/{schema}/{table}/"
                f"incremental/{timestamp}/batch_{batch_id}"
            )

            logger.info(f"[WRITE INCR] {incr_path}")

            delta_df.write \
                .mode("overwrite") \
                .parquet(incr_path)

            # --------------------------------------------------
            # LOAD INTO DATABRICKS
            # --------------------------------------------------

            total_delta += delta_count

        # ==================================================
        # 🔥 CRITICAL FIX STARTS HERE
        # ==================================================

        # 1️⃣ Materialize FINAL snapshot BEFORE archive
        final_snapshot_df = final_snapshot_df.cache()
        final_snapshot_df.count()   # Forces full evaluation

        # 2️⃣ NOW archive old snapshot safely
        archive_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

        source_folder = (
            f"data/{database}/{schema}/{table}/snapshot/batch_{batch_id}"
        )

        archive_folder = (
            f"archive/{database}/{schema}/{table}/snapshot/"
            f"{timestamp}/batch_{batch_id}"
        )

        try:
            move_src_to_archive_aws(
                folder_name=archive_folder,
                s3_folder_path=source_folder,
                config_path=cfg["config_path"],
                configfile=cfg["configfile"]
            )
            logger.info(f"[ARCHIVE] Snapshot batch {batch_id} archived")
        except Exception:
            logger.info(f"[ARCHIVE] No snapshot to archive for batch {batch_id}")

        # 3️⃣ Write new snapshot
        final_snapshot_df.write \
            .mode("overwrite") \
            .parquet(snapshot_batch_path)

        final_snapshot_df.unpersist()

        # --------------------------------------------------
        # LOAD INTO DATABRICKS (RUN ONCE AFTER ALL BATCHES)
        # --------------------------------------------------
        # ---------------- TARGET LOAD ----------------
        if delta_count > 0:

            cloud_path = (
                f"s3://{bucket_name}/data/{database}/{schema}/{table}/"
                f"incremental/{timestamp}/batch_{batch_id}"
            )

            if target_type == "databricks":

                logger.info(f"[DATABRICKS LOAD] {cloud_path}")

                from elt.src.targets.databricks_loader import copy_into_databricks

                copy_into_databricks(
                    table=table,
                    s3_path=cloud_path,
                    config_path=cfg["config_path"],
                    configfile=cfg["configfile"],
                    database=cfg["databricks"]["database"],
                    schema=cfg["databricks"]["schema"]
                )

            elif target_type == "snowflake":

                logger.info(f"[SNOWFLAKE LOAD] {cloud_path}")

                from elt.src.targets.snowflake_loader import load_to_snowflake
                print(f"pk before load {pk}")
                load_to_snowflake(
                    cfg,
                    database,
                    schema,
                    table,
                    pk,
                    stage
                                )

                # ----------------------------------------
                # ✅ ARCHIVE INCREMENTAL AFTER SUCCESS LOAD
                # ----------------------------------------
                archive_folder = (
                    f"archive/{database}/{schema}/{table}/incremental/{timestamp}/"
                )

                source_folder = (
                    f"data/{database}/{schema}/{table}/incremental/{timestamp}/"
                )

                try:
                    move_src_to_archive_aws(
                        folder_name=archive_folder,
                        s3_folder_path=source_folder,
                        config_path=cfg["config_path"],
                        configfile=cfg["configfile"]
                    )

                    logger.info(f"[ARCHIVE] Incremental files archived → {archive_folder}")

                except Exception as e:
                    logger.error(f"[ARCHIVE ERROR] {str(e)}")


            else:
                raise ValueError("Invalid target_type")
        # if delta_count > 0:
        #     databricks_s3_path = (
        #         f"s3://{bucket_name}/data/{database}/{schema}/{table}/"
        #         f"incremental/{timestamp}/batch_{batch_id}"
        #     )
        #
        #     logger.info(f"[DATABRICKS LOAD] {databricks_s3_path}")
        #
        #     copy_into_databricks(
        #         table=table,
        #         s3_path=databricks_s3_path,
        #         config_path=cfg["config_path"],
        #         configfile=cfg["configfile"],
        #         database=cfg["databricks"]["database"],
        #         schema=cfg["databricks"]["schema"]
        #     )

    # --------------------------------------------------
    # UPDATE CONTROL TABLE
    # --------------------------------------------------
    update_pipeline_run_end(
        run_id=run_id,
        status="SUCCESS",
        rows_processed=total_delta,
        last_run_ts=None,
        error_message=None,
        config_path=cfg["config_path"],
        configfile=cfg["configfile"]
    )

    logger.info(
        f"[BATCH CDC] Completed table={table} | delta={total_delta}"
    )

    return total_delta






















# def incremental_load_snapshot_compare(
#     spark,
#     meta: dict,
#     cfg: dict,
#     run_id,
#     cloud_type: str,
#     buckets: int = 2
# ):
#
#     database = meta["DATABASE_NAME"]
#     schema = meta["SCHEMA_NAME"]
#     table = meta["SRC_TBL_NAME"]
#     pk = meta["PRIMARY_KEY_COL"].strip()
#
#     logger.info(f"[BATCH CDC] Starting for table={table}")
#
#     # --------------------------------------------------
#     # CLOUD PATH
#     # --------------------------------------------------
#     if cloud_type == "aws":
#         bucket_name = cfg["aws"]["s3_bucket_name"]
#         base_path = f"s3a://{bucket_name}"
#     elif cloud_type == "gcp":
#         bucket_name = cfg["gcp"]["gcp_bucket_name"]
#         base_path = f"gs://{bucket_name}"
#     else:
#         raise ValueError("Unsupported cloud type")
#
#     batches = extract_hash_batches(
#         spark, schema, table, pk, buckets, cfg
#     )
#
#     total_delta = 0
#
#     # ==================================================
#     # PROCESS EACH BUCKET
#     # ==================================================
#     for batch_id, today_df in batches:
#
#         if today_df.isEmpty():
#             continue
#
#         logger.info(f"\n========== Processing Batch {batch_id} ==========")
#
#         today_df = add_row_hash(today_df, pk)
#
#         snapshot_batch_path = (
#             f"{base_path}/data/{database}/{schema}/{table}/"
#             f"snapshot/batch_{batch_id}"
#         )
#
#         # --------------------------------------------------
#         # READ PREVIOUS SNAPSHOT
#         # --------------------------------------------------
#         try:
#             prev_snapshot_df = spark.read.parquet(snapshot_batch_path)
#             prev_active_df = prev_snapshot_df.filter("soft_delete = 0")
#             prev_deleted_df = prev_snapshot_df.filter("soft_delete = 1")
#
#         except Exception:
#             # prev_snapshot_df = None
#             prev_active_df = None
#             prev_deleted_df = None
#             logger.info(f"[FIRST RUN] No snapshot for batch {batch_id}")
#
#         # --------------------------------------------------
#         # BATCH HASH SKIP LOGIC
#         # --------------------------------------------------
#         # today_batch_hash = compute_batch_hash(today_df)
#         #
#         # if prev_active_df is not None:
#         #     prev_batch_hash = compute_batch_hash(prev_active_df)
#         #
#         #     if prev_batch_hash == today_batch_hash:
#         #         logger.info(f"[SKIP] Batch {batch_id} unchanged  -> Skipping")
#         #         continue
#
#         today_batch_hash = compute_batch_hash(today_df)
#
#         write_snapshot = False
#
#         if prev_active_df is None:
#             # First run
#             write_snapshot = True
#         else:
#             prev_batch_hash = compute_batch_hash(prev_active_df)
#
#             if prev_batch_hash != today_batch_hash:
#                 write_snapshot = True
#             else:
#                 logger.info(f"[SKIP] Batch {batch_id} unchanged -> Skipping")
#                 write_snapshot = False
#
#         if not write_snapshot:
#             continue
#
#         # --------------------------------------------------
#         # CDC LOGIC
#         # --------------------------------------------------
#         if prev_active_df is None:
#
#             delta_df = today_df.withColumn("soft_delete", lit(0))
#             final_snapshot_df = delta_df
#
#         else:
#
#             today_hash_df = today_df.select(pk, "row_hash")
#             prev_hash_df = prev_active_df.select(pk, "row_hash")
#
#             # INSERTS
#             inserted_df = (
#                 today_hash_df.select(pk)
#                 .subtract(prev_hash_df.select(pk))
#             )
#
#             # UPDATES
#             updated_df = (
#                 today_hash_df
#                 .subtract(prev_hash_df)
#                 .select(pk)
#                 .subtract(inserted_df)
#             )
#
#             # DELETES
#             deleted_df = (
#                 prev_hash_df.select(pk)
#                 .subtract(today_hash_df.select(pk))
#             )
#
#             logger.info(f"[CDC] Batch {batch_id}")
#             insert_count = inserted_df.count()
#             update_count = updated_df.count()
#             delete_count = deleted_df.count()
#
#             logger.info(
#                 f"[CDC] Batch {batch_id} | "
#                 f"Inserted={insert_count}, "
#                 f"Updated={update_count}, "
#                 f"Deleted={delete_count}"
#             )
#             # logger.info(f"Total Delta Rows: {delta_count}")
#
#             # DELTA DATA
#             delta_pks_df = inserted_df.union(updated_df)
#
#             delta_df = (
#                 today_df
#                 .join(delta_pks_df, pk, "inner")
#                 .withColumn("soft_delete", lit(0))
#             )
#
#             # SOFT DELETE ROWS
#             soft_delete_rows_df = (
#                 prev_active_df
#                 .join(deleted_df, pk, "inner")
#                 .withColumn("soft_delete", lit(1))
#             )
#
#             # FINAL SNAPSHOT (Preserve historical deletes)
#             if prev_deleted_df is not None:
#                 final_snapshot_df = (
#                     today_df.withColumn("soft_delete", lit(0))
#                     .unionByName(soft_delete_rows_df)
#                     .unionByName(prev_deleted_df)
#                 )
#             else:
#                 final_snapshot_df = (
#                     today_df.withColumn("soft_delete", lit(0))
#                     .unionByName(soft_delete_rows_df)
#                 )
#
#         # --------------------------------------------------
#         # WRITE INCREMENTAL
#         # --------------------------------------------------
#
#         delta_count = delta_df.count()
#
#         if delta_count > 0:
#
#             timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
#
#             source_folder = (
#                 f"data/{database}/{schema}/{table}/incremental"
#             )
#
#             archive_folder = (
#                 f"archive/{database}/{schema}/{table}/incremental/{timestamp}"
#             )
#
#             try:
#
#                 move_src_to_archive_aws(
#                     folder_name=archive_folder,
#                     s3_folder_path=source_folder,
#                     config_path=cfg["config_path"],
#                     configfile=cfg["configfile"]
#                 )
#
#                 logger.info("[ARCHIVE] Previous incremental archived")
#
#             except Exception:
#                 logger.info("[ARCHIVE] No incremental data to archive")
#
#             incr_path = (
#                 f"{base_path}/data/{database}/{schema}/{table}/"
#                 f"incremental/{timestamp}/batch_{batch_id}"
#             )
#
#             logger.info(f"[WRITE INCR] {incr_path}")
#
#             delta_df.write\
#                 .mode("overwrite") \
#                 .parquet(incr_path)
#
#             total_delta += delta_count
#
#
#         # --------------------------------------------------
#         # ARCHIVE OLD SNAPSHOT BEFORE OVERWRITE
#         # --------------------------------------------------
#
#         timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
#
#         source_folder = (
#             f"data/{database}/{schema}/{table}/snapshot/batch_{batch_id}"
#         )
#
#         archive_folder = (
#             f"archive/{database}/{schema}/{table}/snapshot/"
#             f"{timestamp}/batch_{batch_id}"
#         )
#
#         try:
#
#             move_src_to_archive_aws(
#                 folder_name=archive_folder,
#                 s3_folder_path=source_folder,
#                 config_path=cfg["config_path"],
#                 configfile=cfg["configfile"]
#             )
#
#             logger.info(f"[ARCHIVE] Snapshot batch {batch_id} archived")
#
#         except Exception:
#             logger.info(f"[ARCHIVE] No snapshot to archive for batch {batch_id}")
#
#         # --------------------------------------------------
#         # WRITE NEW SNAPSHOT
#         # --------------------------------------------------
#
#         # final_snapshot_df.cache()
#         final_snapshot_df = final_snapshot_df.cache()
#         final_snapshot_df.count()
#
#
#         final_snapshot_df.write \
#             .mode("overwrite") \
#             .parquet(snapshot_batch_path)
#         final_snapshot_df.unpersist()
#
#     # --------------------------------------------------
#     # UPDATE CONTROL TABLE
#     # --------------------------------------------------
#     update_pipeline_run_end(
#         run_id=run_id,
#         status="SUCCESS",
#         rows_processed=total_delta,
#         last_run_ts=None,
#         error_message=None,
#         config_path=cfg["config_path"],
#         configfile=cfg["configfile"]
#     )
#
#     logger.info(
#         f"[BATCH CDC] Completed table={table} | delta={total_delta}"
#     )
#
#     return total_delta