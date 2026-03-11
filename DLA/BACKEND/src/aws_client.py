import boto3
import os
from src.parse_config import parse_config

def create_s3_client(config_path):

    parsed_config = parse_config(config_path)
    s3_config = parsed_config["aws"]

    client = boto3.client(
        "s3",
        aws_access_key_id=s3_config["aws_access_key_id"],
        aws_secret_access_key=s3_config["aws_secret_access_key"],
        region_name=s3_config.get("region_name", "us-east-1")
    )

    return client


def upload_to_s3(config_path, file_name, file_path, folder_structure):

    parsed_config = parse_config(config_path)
    s3_config = parsed_config["aws"]

    bucket_name = s3_config["s3_bucket_name"]

    s3_client = create_s3_client(config_path)

    s3_client.upload_file(file_path, bucket_name, f"{folder_structure}/{file_name}")

    S3_path = f"s3://{bucket_name}/{folder_structure}/{file_name}"

    print(f"File {file_name} uploaded to s3://{bucket_name}/{folder_structure}/{file_name}")
    return S3_path