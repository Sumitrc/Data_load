from azure.storage.blob import BlobServiceClient
import os
from src.parse_config import parse_config
from src.custom_logger import get_logger
logger = get_logger()

def upload_to_azure(config_path, file_name, file_path, folder_structure):

    parsed_config = parse_config(config_path)

    az = parsed_config["azure"]

    conn_str = az["connection_string"]
    container = az["container_name"]

    blob_service = BlobServiceClient.from_connection_string(conn_str)
    container_client = blob_service.get_container_client(container)

    blob_path = f"{folder_structure}/{file_name}"

    with open(file_path, "rb") as data:
        container_client.upload_blob(name=blob_path, data=data, overwrite=True)

    azure_uri = f"abfss://{container}@{az['storage_account']}.dfs.core.windows.net/{blob_path}"

    print(f"Uploaded to Azure -> {azure_uri}")
    logger.info(f"Uploaded to Azure -> {azure_uri}")

    return azure_uri