import boto3
import os
from datetime import datetime
from botocore.exceptions import ClientError
from src.parse_config import parse_config
 
 
def create_s3_client(config_path):
    try:
        parsed_config = parse_config(config_path)
        s3_config = parsed_config["aws"]
 
        client = boto3.client(
            "s3",
            aws_access_key_id=s3_config["aws_access_key_id"],
            aws_secret_access_key=s3_config["aws_secret_access_key"],
            region_name=s3_config.get("region_name", "us-east-1")
        )
 
        return client
 
    except Exception as e:
        print(f"Error creating S3 client: {str(e)}")
        raise
 
 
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
 
        print(f"Archived old file → s3://{bucket_name}/{archive_key}")
 
    except Exception as e:
        print(f"Error while archiving file {file_name}: {str(e)}")
        raise
 
 
def upload_to_s3(config_path, file_name, file_path, folder_structure):
 
    try:
        parsed_config = parse_config(config_path)
        s3_config = parsed_config["aws"]
 
        bucket_name = s3_config["s3_bucket_name"]
        s3_client = create_s3_client(config_path)
        s3_key = f"{folder_structure}/{file_name}"
        s3_client.upload_file(file_path, bucket_name, s3_key)
        print(f"Uploaded → s3://{bucket_name}/{s3_key}")
        s3_path = f"s3://{bucket_name}/{s3_key}"
        return s3_path
    
    except FileNotFoundError:
        print(f"Local file not found: {file_path}")
        raise
 
    except ClientError as e:
        print(f"AWS Client Error while uploading {file_name}: {str(e)}")
        raise
 
    except Exception as e:
        print(f"Unexpected error during upload: {str(e)}")
        raise