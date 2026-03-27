from google.cloud import storage
import os
from src.parse_config import parse_config
from src.custom_logger import get_logger

logger = get_logger()

def upload_to_gcp(config_path, file_name, file_path, folder_structure):

    config = parse_config(config_path)
    gcp_cfg = config["gcp"]

    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = gcp_cfg["service_account_json"]

    bucket_name = gcp_cfg["bucket_name"]

    client = storage.Client(project=gcp_cfg["project"])
    bucket = client.bucket(bucket_name)

    blob_path = f"{folder_structure}/{file_name}"

    blob = bucket.blob(blob_path)
    blob.upload_from_filename(file_path)

    gcs_uri = f"gs://{bucket_name}/{blob_path}"

    logger.info(f"Uploaded to GCP {gcs_uri}")

    return gcs_uri