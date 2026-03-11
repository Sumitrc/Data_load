import boto3
import os
from botocore.exceptions import NoCredentialsError, PartialCredentialsError, ClientError
from src.parse_config import parse_config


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
        raise KeyError(f"Missing required AWS config key: {e}")

    except Exception as e:
        # Generic exception for unexpected issues
        raise Exception(f"Error creating S3 client: {str(e)}")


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
            raise FileNotFoundError(f"File not found: {file_path}")

        # Create S3 client
        s3_client = create_s3_client(config_path)

        # Upload file to S3
        s3_client.upload_file(file_path, bucket_name, f"{folder_structure}/{file_name}")

        # Construct S3 path
        S3_path = f"s3://{bucket_name}/{folder_structure}/{file_name}"

        print(f"File {file_name} uploaded to {S3_path}")

        return S3_path

    except FileNotFoundError as e:
        raise FileNotFoundError(str(e))

    except NoCredentialsError:
        raise NoCredentialsError("AWS credentials not found")

    except Exception as e:
        raise Exception(f"Unexpected error during S3 upload: {str(e)}")
