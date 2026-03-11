import os
from src.connections import get_Source_connection, get_Target_connection
from src.connections import databricks_connection
from src.data_extraction import extract_sapsqlserver_data
from src.aws_client import upload_to_s3
from src.Create_scripts import create_databricks_table
from src.data_load import load_s3_to_databricks
import pandas as pd

base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def Full_Load(source, cloud, target):
    # Consistent with other modules
    base_dir = r"D:\Accelerator\Data Migration\DLA\BACKEND"
    config_path = os.path.join(base_dir, "config", f"{source}_{cloud}_{target}.cfg")
    
    metadata_path = os.path.join(base_dir, "metadata", f"{source}_metadata.csv")

    Source_Conn = get_Source_connection(config_path, source)
        

    if not os.path.exists(config_path):
        print(f"Error: Config file not found at {config_path}")
        return

    if not os.path.exists(metadata_path):
        print(f"Error: Metadata file not found at {metadata_path}")
        return
    
    metadata = pd.read_csv(metadata_path)
    for _, row in metadata.iterrows():

        database = row["DATABASE"]
        schema = row["SCHEMA"]
        table = row["TABLE"]

        safe_table = table.replace("/", "_")
        folder_structure = f"{database}/{schema}/{safe_table}"
        local_folder_path = os.path.join(base_dir, "Extract",folder_structure)

        print(f"Extracting {database}.{schema}.{table}")
        file_path = extract_sapsqlserver_data(Source_Conn, local_folder_path, database, schema, table)

        file_name = os.path.basename(file_path)
        if not file_path:
            print(f"Error extracting data for {database}.{schema}.{table}")
            return
        
        print(f"Uploading {file_name} to S3...")
        S3_path = upload_to_s3(config_path,file_name, file_path,folder_structure)
        print("===========================================")
        print(f"S3 Path:{S3_path}")
        
        mapping_path = os.path.join(
            base_dir,
            "Data_type_Mapping",
            "sqlserver_databricks.csv"
        )

        print(f"mapping Path{mapping_path}")
        
        Target_Conn = get_Target_connection(config_path, target)

        create_databricks_table(
            Source_Conn,
            Target_Conn,
            config_path,
            mapping_path,
            database,
            schema,
            table
        )
        print(f"Created table {database}.{schema}.{table} ")

        S3_folder = os.path.dirname(S3_path) + "/"
        
        load_s3_to_databricks(config_path, S3_folder, schema, table)


    print("Extraction completed.")


    