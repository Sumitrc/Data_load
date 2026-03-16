import boto3
import os
from datetime import datetime
from botocore.exceptions import NoCredentialsError, PartialCredentialsError, ClientError
from src.parse_config import parse_config
from src.custom_logger import get_logger
logger = get_logger()

def create_s3_client(config_path):
    """
    Creates and returns an S3 client using credentials from the config file.

    Parameters:
        config_path (str): Path to the configuration file.

    Returns:
        boto3.client: S3 client object
    """

    try:
        # Parse configuration file
        parsed_config = parse_config(config_path)

        # Extract AWS configuration
        s3_config = parsed_config["aws"]

        # Create S3 client using credentials from config
        client = boto3.client(
            "s3",
            aws_access_key_id=s3_config["aws_access_key_id"],
            aws_secret_access_key=s3_config["aws_secret_access_key"],
            region_name=s3_config.get("region_name", "us-east-1")
        )

        return client

    except KeyError as e:
        # Raised if expected keys are missing in config
        logger.info(f"Missing required AWS config key: {e}")
        raise KeyError(f"Missing required AWS config key: {e}")

    except Exception as e:
        # Generic exception for unexpected issues
        logger.info(f"Error creating S3 client: {str(e)}")
        raise Exception(f"Error creating S3 client: {str(e)}")

def move_to_archive(config_path, file_name, folder_structure):
 
    try:
        parsed_config = parse_config(config_path)
        s3_config = parsed_config["aws"]
 
        bucket_name = s3_config["s3_bucket_name"]
 
        s3_client = create_s3_client(config_path)
 
        source_key = f"{folder_structure}/{file_name}"
 
        archive_key = f"archive/{folder_structure}/{datetime.now().strftime('%Y%m%d_%H%M%S')}_{file_name}"
 
        # Check if file exists
        try:
            s3_client.head_object(Bucket=bucket_name, Key=source_key)
        except ClientError:
            print(f"No existing file to archive for {file_name}")
            logger.info(f"No existing file to archive for {file_name}")
            return
 
        # Copy to archive
        copy_source = {
            "Bucket": bucket_name,
            "Key": source_key
        }
 
        s3_client.copy_object(
            Bucket=bucket_name,
            CopySource=copy_source,
            Key=archive_key
        )
 
        # Delete original
        s3_client.delete_object(Bucket=bucket_name, Key=source_key)
 
        print(f"Archived old file  s3://{bucket_name}/{archive_key}")
        logger.info(f"Archived old file  s3://{bucket_name}/{archive_key}")
 
    except Exception as e:
        print(f"Error while archiving file {file_name}: {str(e)}")
        logger.info(f"Error while archiving file {file_name}: {str(e)}")
        raise

def upload_to_s3(config_path, file_name, file_path, folder_structure):
    """
    Uploads a file to an S3 bucket.

    Parameters:
        config_path (str): Path to the configuration file
        file_name (str): Name of the file to upload
        file_path (str): Local path of the file
        folder_structure (str): Target folder path in S3 bucket

    Returns:
        str: Full S3 path of the uploaded file
    """

    try:
        # Parse configuration file
        parsed_config = parse_config(config_path)

        # Extract AWS configuration
        s3_config = parsed_config["aws"]

        # Get S3 bucket name
        bucket_name = s3_config["s3_bucket_name"]

        # Check if file exists locally
        if not os.path.exists(file_path):
            logger.info(f"File not found: {file_path}")
            raise FileNotFoundError(f"File not found: {file_path}")

        # Create S3 client
        s3_client = create_s3_client(config_path)

        # Upload file to S3
        s3_client.upload_file(file_path, bucket_name, f"{folder_structure}/{file_name}")

        # Construct S3 path
        S3_path = f"s3://{bucket_name}/{folder_structure}/{file_name}"
        s3_path_snow = f"{folder_structure}/{file_name}"

        print(f"File {file_name} uploaded to {S3_path}")
        logger.info(f"File {file_name} uploaded to {S3_path}")

        return S3_path,s3_path_snow

    except FileNotFoundError as e:
        logger.info(str(e))
        raise FileNotFoundError(str(e))

    except NoCredentialsError:
        logger.info(f"AWS credentials not found")
        raise NoCredentialsError("AWS credentials not found")

    except Exception as e:
        logger.info(f"Unexpected error during S3 upload: {str(e)}")
        raise Exception(f"Unexpected error during S3 upload: {str(e)}")
