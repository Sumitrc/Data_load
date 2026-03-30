import os
import logging
from pyspark.sql import SparkSession
from datetime import datetime

from elt.src.pipeline_utils import PIPELINE_FILE, load_json
from elt.src.parse_config import parse_config
from elt.src.custom_logger import configure_logging, log_dataframe
from elt.src.data_extraction import (
    extraction_incremental,
    incremental_load_snapshot_compare
)

from elt.src.cloud_aws import upload_to_s3, move_src_to_archive_aws

from elt.src.control_table import (
    check_table_exists_sqlserver,
    create_pipeline_run_control_table,
    insert_pipeline_run_start,
    update_pipeline_run_end,
    get_last_success_run_timestamp
)

logger = logging.getLogger("data_accelerator")

project_path = os.path.dirname(
    os.path.dirname(os.path.realpath(__file__))
)


# ==========================================================
# SPARK SESSION
# ==========================================================
def spark_conn(sqlserver_jar, cfg, cloud_type):

    builder = (
        SparkSession.builder.master("local[*]")
        .appName("Unified_Incremental_Load")
        .config("spark.driver.memory", "4g")
    )

    # -----------------------------------
    # Combine required jars dynamically
    # -----------------------------------
    jars = [sqlserver_jar]

    if cloud_type == "gcp":
        gcs_jar = cfg["spark"]["gcs_connector_jar_file_path"]
        jars.append(gcs_jar)

    builder = builder.config(
        "spark.jars",
        ",".join(jars)
    )

    # ---------------- AWS ----------------
    if cloud_type == "aws":

        builder = (
            builder
            .config(
                "spark.hadoop.fs.s3a.access.key",
                cfg["aws"]["aws_access_key_id"]
            )
            .config(
                "spark.hadoop.fs.s3a.secret.key",
                cfg["aws"]["aws_secret_access_key"]
            )
            .config(
                "spark.hadoop.fs.s3a.endpoint",
                "s3.eu-north-1.amazonaws.com"
            )
            .config(
                "spark.hadoop.fs.s3a.region",
                cfg["aws"]["aws_region"]
            )
            .config(
                "spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem"
            )
        )

    # ---------------- GCP ----------------
    elif cloud_type == "gcp":

        builder = (
            builder
            .config(
                "spark.hadoop.google.cloud.auth.service.account.enable",
                "true"
            )
            .config(
                "spark.hadoop.google.cloud.auth.service.account.json.keyfile",
                cfg["gcp"]["gcp_service_account_key_path"]
            )
            .config(
                "spark.hadoop.fs.gs.impl",
                "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"
            )
            .config(
                "spark.hadoop.fs.AbstractFileSystem.gs.impl",
                "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS"
            )
        )

    return builder.getOrCreate()

# ==========================================================
# INCREMENTAL DRIVER
# ==========================================================
def incremental_load_sqlserver_to_s3(
    src_db_type,
    cloud_type,
    target_type="databricks",
    pipeline_id=None,
    pipeline_name=None
):

    config_dir = f"{project_path}/config"
    config_path = f"{config_dir}/pipeline_config.cfg"

    pipeline_run_id = (
        f"{pipeline_id}_{datetime.now():%Y%m%d%H%M%S}"
    )

    # ------------------------------------------------------
    # CONFIG FILE RESOLUTION
    # ------------------------------------------------------
    configfile = None

    if pipeline_id:
        pipelines = load_json(PIPELINE_FILE)

        for p in pipelines:
            if p["id"] == pipeline_id:
                config_name = p.get("config_name")
                if config_name:
                    configfile = f"{config_name}.cfg"
                    break

    if not configfile:
        configfile = (
            f"{src_db_type}-{cloud_type}-{target_type}.cfg"
        )

    logger = configure_logging(
        8,
        pipeline_id=pipeline_id,
        src=src_db_type,
        cloud=cloud_type,
        target=target_type
    )

    logger.info("Starting Unified Incremental Load")
    logger.info(f"Using config file: {configfile}")

    total_records = 0

    cfg = parse_config(
        config_path,
        configfile=configfile,
        src_db_type=src_db_type,
        cloud_type=cloud_type,
        target_type=target_type
    )
    stage = cfg[target_type]["stage_name"]


    cfg["config_path"] = config_path
    cfg["configfile"] = configfile

    # ------------------------------------------------------
    # CONTROL TABLE CHECK
    # ------------------------------------------------------
    CONTROL_TABLE = "PipelineRunControl"

    if not check_table_exists_sqlserver(
        CONTROL_TABLE,
        config_path,
        configfile,
        target_type= target_type
    ):
        logger.info(
            "[CONTROL] Creating PipelineRunControl"
        )
        create_pipeline_run_control_table(
            config_path,
            configfile,
            target_type=target_type
        )

    # ------------------------------------------------------
    # SPARK
    # ------------------------------------------------------
    sql_jar = cfg["spark"]["sqlserver_jar_file_path"]
    # spark = spark_conn(sql_jar, cfg)
    spark = spark_conn(sql_jar, cfg, cloud_type)

    metadata_path = (
        f"{project_path}/metadata/"
        f"{src_db_type}_metadata.csv"
    )

    meta_df = spark.read.csv(
        metadata_path,
        header=True,
        inferSchema=True
    )

    log_dataframe(meta_df)

    # ======================================================
    # TABLE LOOP
    # ======================================================
    for row in meta_df.collect():

        meta = row.asDict()

        table = meta["SRC_TBL_NAME"]
        database = meta["DATABASE_NAME"]
        schema = meta["SCHEMA_NAME"]
        incr_cols = meta["INCR_LOGIC_COL_NAME"]
        pk = meta["PRIMARY_KEY_COL"]

        logger.info(f"Processing table using checksum batching : {table}")

        load_type = (
            "SNAPSHOT"
            if not incr_cols
            or str(incr_cols).strip().lower()
            in ("none", "null", "")
            else "TIMESTAMP"
        )

        # ---------------- CLOUD LOCATION ----------------
        if cloud_type == "aws":
            cloud_location = (
                f"s3a://{cfg['aws']['s3_bucket_name']}/"
                f"data/{database}/{schema}/{table}"
            )

        elif cloud_type == "gcp":
            cloud_location = (
                f"gs://{cfg['gcp']['gcp_bucket_name']}/"
                f"data/{database}/{schema}/{table}"
            )

        else:
            raise ValueError("Unsupported cloud_type")

        if not pipeline_name:
            pipeline_name = pipeline_id

        run_id = insert_pipeline_run_start(
            pipeline_run_id,
            pipeline_id=pipeline_id,
            pipeline_name=pipeline_name or pipeline_id,
            source_type=src_db_type,
            database=database,
            schema=schema,
            table=table,
            load_type=load_type,
            cloud=cloud_type,
            cloud_location=cloud_location,
            config_path=config_path,
            configfile=configfile,
            target_type= target_type
        )

        # ==================================================
        # CASE 1 — TIMESTAMP INCREMENTAL
        # ==================================================
        if load_type == "TIMESTAMP":

            logger.info(
                f"{table} Timestamp incremental load"
            )

            cols = incr_cols.replace('"', "").split(",")

            insrt_col = cols[0].strip()
            updt_col = (
                cols[1].strip()
                if len(cols) > 1
                else insrt_col
            )

            last_ts = get_last_success_run_timestamp(
                pipeline_id=pipeline_id,
                source_type=src_db_type,
                database=database,
                schema=schema,
                table=table,
                config_path=config_path,
                configfile=configfile,
                target_type=target_type
            )

            staging_dir, file_name, max_ts = extraction_incremental(
                spark,
                src_db_type,
                database,
                schema,
                "table",
                table,
                insrt_col,
                updt_col,
                "*",
                last_ts,
                project_path,
                config_path,
                configfile
            )

            if not staging_dir:
                logger.info(f"No new data for {table}")

                update_pipeline_run_end(
                    run_id,
                    "SUCCESS",
                    0,
                    last_ts,
                    None,
                    config_path,
                    configfile,
                    target_type=target_type
                )
                continue


            record_count = spark.read.parquet(staging_dir).count()
            total_records += record_count

            # ---------------- CLOUD UPLOAD ----------------
            # cloud_folder = f"data/{database}/{schema}/{table}/incremental/"
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

            cloud_folder = (
                f"data/{database}/{schema}/{table}/incremental/{timestamp}/"
            )

            if cloud_type == "aws":
                upload_to_s3(
                    staging_dir,
                    cloud_folder,
                    file_name,
                    config_path,
                    configfile
                )
                # ---------------- TARGET LOAD ----------------
                cloud_path = (
                    f"s3://{cfg['aws']['s3_bucket_name']}/data/{database}/{schema}/{table}/incremental/{timestamp}/"
                )

                if target_type == "databricks":

                    logger.info(f"[DATABRICKS LOAD] {cloud_path}")

                    from elt.src.targets.databricks_loader import copy_into_databricks

                    copy_into_databricks(
                        table=meta["TRG_TBL_NAME"],
                        s3_path=cloud_path,
                        config_path=config_path,
                        configfile=configfile,
                        database=cfg["databricks"]["database"],
                        schema=cfg["databricks"]["schema"]
                    )

                elif target_type == "snowflake":

                    logger.info(f"[SNOWFLAKE LOAD] {cloud_path}")

                    from elt.src.targets.snowflake_loader import load_to_snowflake

                    load_to_snowflake(
                        cfg,
                        database,
                        schema,
                        table,
                        cloud_path,
                        pk,
                        stage
                    )

                else:
                    raise ValueError("Invalid target_type")

                        # # ---------------- DATABRICKS LOAD ----------------
                # databricks_s3_path = (
                #     f"s3://{cfg['aws']['s3_bucket_name']}/data/{database}/{schema}/{table}/incremental/{timestamp}/"
                # )
                #
                # logger.info(f"[DATABRICKS LOAD] {databricks_s3_path}")
                # from elt.src.targets.databricks_loader import copy_into_databricks
                #
                # copy_into_databricks(
                #     table=meta["TRG_TBL_NAME"],  # important
                #     s3_path=databricks_s3_path,
                #     config_path=config_path,
                #     configfile=configfile,
                #     database=cfg["databricks"]["database"],
                #     schema=cfg["databricks"]["schema"]
                # )



            update_pipeline_run_end(
                run_id,
                "SUCCESS",
                record_count,
                max_ts,
                None,
                config_path,
                configfile,
                target_type= target_type,

            )

            continue

        # ==================================================
        # CASE 2 — SNAPSHOT BATCH CDC
        # ==================================================
        logger.info(
            f"{table} Snapshot batch CDC load"
        )

        rows = incremental_load_snapshot_compare(
            spark,
            meta,
            cfg,
            run_id,
            cloud_type,
            stage,
            target_type= target_type,
            buckets=1 # configurable
        )


        total_records += rows or 0

    spark.stop()

    logger.info(
        "Unified Incremental Load Completed"
    )

    return total_records
