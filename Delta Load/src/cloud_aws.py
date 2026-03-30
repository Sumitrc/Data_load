import os
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from boto3.exceptions import S3UploadFailedError
from datetime import datetime
from tqdm import tqdm # type: ignore

from elt.src.parse_config import parse_config
from elt.src.connections import aws_s3_client

import logging

# Set up the global logger
# logger = logging.getLogger(__name__)
logger = logging.getLogger("data_accelerator")


def move_src_to_archive_aws(folder_name: str, s3_folder_path: str, config_path: str,configfile:str ) -> None:
    """
    Move source files from a specified S3 folder to an archive folder within the same S3 bucket with progress
    indication.

    The function will copy JSON and Parquet files from the source folder to the archive folder
    and then delete the original files from the source folder.

    Params:
       folder_name (str): The base folder name for the archive.
       s3_folder_path (str): The S3 folder path where the source files are located.
       config_path (str): The path to the configuration file.

    Returns:
       None
    """
    # Calling get_config function to obtain the S3 client and bucket name
    s3, bucket_name = aws_s3_client(config_path,configfile)

    # Generate a timestamp to use in the archive folder path
    # timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    # archive_path = f"{folder_name}/{s3_folder_path}_{timestamp}/"
    # archive_path = f"{folder_name}/{timestamp}/"
    # archive_path = f"{folder_name}/{s3_folder_path}/"
    archive_path = folder_name
    # Check if the source folder exists by listing its contents
    try:
        response = s3.list_objects_v2(Bucket=bucket_name, Prefix=s3_folder_path)
        if 'Contents' not in response:
            logger.info(f"The source folder '{s3_folder_path}' does not exist in S3 bucket {bucket_name}.")
            return
    except Exception as e:
        logger.exception(f"An error occurred while listing objects: {e}")
        raise Exception(f"An error occurred while listing objects: {e}")

    # Ensure the archive folder exists or create it if it doesn't
    try:
        s3.head_object(Bucket=bucket_name, Key=archive_path)
    except ClientError as e:
        # Extract the error code from the ClientError
        error_code = e.response['Error']['Code']
        if error_code == '404':
            try:
                s3.put_object(Bucket=bucket_name, Key=archive_path)
                logger.info(f'The folder "{archive_path}" has been created in the S3 bucket.')
            except Exception as e:
                logger.exception(f"Failed to create archive folder: {e}")
                raise Exception(f"Failed to create archive folder: {e}")
        else:
            logger.exception(f'An error occurred while checking archive folder existence: {e}')
            raise Exception(f'An error occurred while checking archive folder existence: {e}')
    else:
        logger.info(f'The folder "{archive_path}" already exists in the S3 bucket.')

    # Get the list of files to move
    # files_to_move = [obj['Key'] for obj in response.get('Contents', [])
    #                  if obj['Key'].endswith(".parquet") or obj['Key'].endswith(".json")]
    files_to_move = [
        obj['Key'] for obj in response.get('Contents', [])
        if obj['Key'].endswith((".parquet", ".json", "_SUCCESS"))
    ]


    if not files_to_move:
        logger.info(f"No JSON or Parquet files found in {s3_folder_path} to move.")
        return

    all_move_successfully = False

    # Initialize the progress bar
    with tqdm(total=len(files_to_move), desc="Moving files to archive", unit="file") as pbar:
        for key in files_to_move:
            copy_source = {'Bucket': bucket_name, 'Key': key}
            # destination_key = f"{archive_path}{key[len(s3_folder_path) + 1:]}"
            # file_name = key.split('/')[-1]
            # destination_key = f"{archive_path}/{file_name}"
            destination_key = f"{archive_path}/{key[len(s3_folder_path):].lstrip('/')}"

            try:
                # Copy object from the source folder to the archive folder
                s3.copy_object(CopySource=copy_source, Bucket=bucket_name, Key=destination_key)

                # Delete the object from the source folder after successful copy
                s3.delete_object(Bucket=bucket_name, Key=key)
                logger.info(f"Successfully moved {key} to {destination_key}")
                pbar.update(1)  # Update the progress bar
                all_move_successfully = True
            except Exception as e:
                logger.exception(f"Failed to move {key}: {e}")
                raise Exception(f"Failed to move {key}: {e}")

    # Display the success message only if all files moved successfully
    if all_move_successfully:
        logger.info(f'All files from the source fldr: {s3_folder_path} have been copied to the archive fldr: '
                    f' {archive_path} and deleted from the source folder.')
    else:
        logger.warning("Some files failed to move.")


def upload_to_s3(local_folder: str, s3_folder_path: str, s3_file_name: any, config_path: str, configfile:str ) -> None:
    """
    Upload files from a local folder to an S3 bucket with a progress bar.

    The function uploads `.parquet` and `.json` files from the specified local folder to the given S3 folder path.
    The `.parquet` files are uploaded with a specified name, while `.json` files retain their local file names.

    Params:
        local_folder (str): Path to the local folder containing the files to upload.
        s3_folder_path (str): S3 folder path where the files will be uploaded.
        s3_file_name (str): The name to use for `.parquet` files in the S3 bucket.
        config_path (str): The path to the configuration file.

    Returns:
        None
    """
    # Parse the configuration file to get S3 connection parameters
    parsed_config = parse_config(config_path,configfile=configfile, src_db_type=None, cloud_type='aws')

    # Extracting S3 parameters from parsed_config dictionary
    aws_access_key_id = parsed_config['aws']['aws_access_key_id']
    aws_secret_access_key = parsed_config['aws']['aws_secret_access_key']
    bucket_name = parsed_config['aws']['s3_bucket_name']

    # Set AWS credentials as environment variables
    os.environ['AWS_ACCESS_KEY_ID'] = aws_access_key_id
    os.environ['AWS_SECRET_ACCESS_KEY'] = aws_secret_access_key

    # Create an S3 client
    s3 = boto3.client('s3')

    # Get a list of files to upload
    files_to_upload = [file for file in os.listdir(local_folder) if file.endswith((".parquet", ".json"))]
    total_files = len(files_to_upload)  # Total files to upload
    uploaded_count = 0  # Track the number of successful uploads

    if total_files == 0:
        logger.warning(f"No `.parquet` or `.json` files found in local folder: {local_folder}")
        return

    # Initialize the progress bar
    with tqdm(total=total_files, desc="Uploading files to S3", unit="file") as pbar:
        for file in files_to_upload:
            local_file_path = os.path.join(local_folder, file)

            # Build S3 key using forward slashes only
            if file.endswith(".parquet"):
                s3_file_path = f"{s3_folder_path.rstrip('/')}/{s3_file_name}"
            else:
                s3_file_path = f"{s3_folder_path.rstrip('/')}/{file}"


            try:
                s3.upload_file(local_file_path, bucket_name, s3_file_path)
                logger.info(f"Successfully uploaded '{file}' to S3 path '{s3_file_path}'")
                uploaded_count += 1
                pbar.update(1)  # Update the progress bar
            except FileNotFoundError:
                logger.error(f"File '{file}' not found in '{local_folder}'")
            except NoCredentialsError:
                logger.critical("AWS credentials not available. Check your config file.")
                return
            except S3UploadFailedError as e:
                logger.error(f"Upload failed for '{file}': {e}")
            except Exception as e:
                logger.exception(f"Unexpected error while uploading '{file}': {e}")

    # Log final status
    if uploaded_count == total_files:
        logger.info(f"All {total_files} files successfully uploaded to S3: {s3_folder_path}")
    else:
        logger.warning(f"Upload completed with issues: {uploaded_count}/{total_files} files uploaded successfully.")
#10.20.65.151