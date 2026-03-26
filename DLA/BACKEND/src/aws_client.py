"""
AWS S3 Client Utility Module

This module handles:
    - Creating S3 client
    - Uploading files to S3
    - Archiving existing files in S3
"""

import os
from datetime import datetime
import boto3
from botocore.exceptions import NoCredentialsError, ClientError

from src.parse_config import parse_config
from src.custom_logger import get_logger
import time
from boto3.s3.transfer import TransferConfig
logger = get_logger()


# -------------------------------------------------------------------
# S3 Client
# -------------------------------------------------------------------

def create_s3_client(config_path: str):
    """
    Create and return an AWS S3 client using credentials from config file.

    Args:
        config_path (str): Path to configuration file

    Returns:
        boto3.client: S3 client object
    """
    try:
        config = parse_config(config_path)
        aws_config = config["aws"]

        client = boto3.client(
            "s3",
            aws_access_key_id=aws_config["aws_access_key_id"],
            aws_secret_access_key=aws_config["aws_secret_access_key"],
            region_name=aws_config.get("region_name", "us-east-1")
        )

        logger.info("S3 client created successfully")
        return client

    except KeyError as e:
        logger.error(f"Missing AWS config key: {e}")
        raise

    except Exception as e:
        logger.error(f"Error creating S3 client: {str(e)}")
        raise


# -------------------------------------------------------------------
# Archive Existing File
# -------------------------------------------------------------------

def move_to_archive(config_path: str, file_name: str, folder_structure: str) -> None:
    """
    Move existing file in S3 to archive folder before uploading new file.

    Args:
        config_path (str): Config file path
        file_name (str): File name
        folder_structure (str): Folder structure in S3
    """
    try:
        config = parse_config(config_path)
        bucket_name = config["aws"]["s3_bucket_name"]

        s3_client = create_s3_client(config_path)

        source_key = f"{folder_structure}/{file_name}"
        archive_key = (
            f"archive/{folder_structure}/"
            f"{datetime.now().strftime('%Y%m%d_%H%M%S')}_{file_name}"
        )

        # Check if file exists
        try:
            s3_client.head_object(Bucket=bucket_name, Key=source_key)
        except ClientError:
            logger.info(f"No existing file to archive for {file_name}")
            return

        # Copy to archive
        s3_client.copy_object(
            Bucket=bucket_name,
            CopySource={"Bucket": bucket_name, "Key": source_key},
            Key=archive_key
        )

        # Delete original
        s3_client.delete_object(Bucket=bucket_name, Key=source_key)

        logger.info(f"Archived old file to s3://{bucket_name}/{archive_key}")

    except Exception as e:
        logger.error(f"Error archiving file {file_name}: {str(e)}")
        raise


# -------------------------------------------------------------------
# Upload File to S3
# -------------------------------------------------------------------

def upload_to_s3(
    config_path: str,
    file_name: str,
    file_path: str,
    folder_structure: str
):
    """
    Upload file to AWS S3 bucket with retry + multipart + reconciliation
    """

    try:
        config = parse_config(config_path)
        bucket_name = config["aws"]["s3_bucket_name"]

        if not os.path.exists(file_path):
            raise FileNotFoundError(f"File not found: {file_path}")

        s3_client = create_s3_client(config_path)

        s3_key = f"{folder_structure}/{file_name}"

        # ---------- PRODUCTION MULTIPART UPLOAD ----------
        transfer_config = TransferConfig(
            multipart_threshold=50 * 1024 * 1024,
            multipart_chunksize=50 * 1024 * 1024,
            max_concurrency=5,
            use_threads=True
        )

        max_retry = 3

        for attempt in range(max_retry):
            try:
                logger.info(f"Upload attempt {attempt+1}")

                s3_client.upload_file(
                    file_path,
                    bucket_name,
                    s3_key,
                    Config=transfer_config
                )

                logger.info("Upload Successful")
                break

            except Exception as e:
                logger.error(f"Upload failed: {str(e)}")

                if attempt < max_retry - 1:
                    time.sleep(10)
                else:
                    raise Exception("Upload failed after retries")

        # ---------- UPLOAD RECONCILIATION ----------
        local_size = os.path.getsize(file_path)

        response = s3_client.head_object(
            Bucket=bucket_name,
            Key=s3_key
        )

        s3_size = response["ContentLength"]

        logger.info(f"Local File Size: {local_size}")
        logger.info(f"S3 File Size: {s3_size}")

        if local_size != s3_size:
            raise Exception("Upload corruption detected")

        s3_full_path = f"s3://{bucket_name}/{s3_key}"
        s3_relative_path = s3_key

        logger.info(f"Uploaded {file_name} to {s3_full_path}")

        return s3_full_path, s3_relative_path

    except FileNotFoundError as e:
        logger.error(str(e))
        raise

    except NoCredentialsError:
        logger.error("AWS credentials not found")
        raise

    except Exception as e:
        logger.error(f"Unexpected error during S3 upload: {str(e)}")
        raise