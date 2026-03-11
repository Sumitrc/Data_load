from fastapi import FastAPI, HTTPException, Body
from pydantic import BaseModel
import os
import pandas as pd
from typing import Dict, Any, List

from src.parse_config import parse_config, save_config
from src.source_metadata import source_metadata
from src.data_extraction import extract_sapsqlserver_data
from src.Full_load import Full_Load
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="Ingestion Pipeline API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],   # allow frontend
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
# Define base directory consistently across the app


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_DIR = os.path.join(BASE_DIR, "config")
METADATA_DIR = os.path.join(BASE_DIR, "metadata")

os.makedirs(CONFIG_DIR, exist_ok=True)
os.makedirs(METADATA_DIR, exist_ok=True)

class Credentials(BaseModel):
    source: str
    cloud: str
    target: str
    data: Dict[str, Dict[str, str]]

class ExtractionRequest(BaseModel):
    source: str
    cloud: str
    target: str
    metadata_filename: str

class TableSelection(BaseModel):
    source: str
    database: str
    schema_name: str
    table: str
    primary_key: str

class MetadataSelection(BaseModel):
    source: str
    selections: List[TableSelection]

@app.post("/save-credentials")
async def api_save_credentials(creds: Credentials):
    try:
        # save_config now uses the same BASE_DIR logic
        config_path = save_config(creds.source, creds.cloud, creds.target, creds.data)
        return {"message": "Credentials saved successfully", "config_path": config_path}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/fetch-metadata")
async def api_fetch_metadata(source: str, cloud: str, target: str):
    try:
        print("SOURCE:", source)
        print("CLOUD:", cloud)
        print("TARGET:", target)
        config_filename = f"{source}_{cloud}_{target}.cfg"
        config_path = os.path.join(CONFIG_DIR, config_filename)
        
        if not os.path.exists(config_path):
            raise HTTPException(status_code=404, detail="Configuration not found. Please save credentials first.")
        
        print("Reading metadata from source...")
        df = source_metadata(source, config_path)

        print("Metadata dataframe:", df)
        if df is not None:
            return df.to_dict(orient="records")
        else:
            raise HTTPException(status_code=400, detail=f"Source {source} not supported or metadata retrieval failed.")
    except Exception as e:
        import traceback
        traceback.print_exc()   # THIS prints the real error
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/save-metadata")
async def api_save_metadata(metadata: MetadataSelection):
    try:
        filename = f"{metadata.source}_metadata.csv"
        filepath = os.path.join(METADATA_DIR, filename)
        
        # Convert selections to a list of dicts for pandas
        data = [sel.model_dump() for sel in metadata.selections]
        df = pd.DataFrame(data)
        
        # Rename columns to match the expected format (uppercase)
        df.columns = [col.upper() for col in df.columns]
        # Specifically handle schema_name -> SCHEMA
        df = df.rename(columns={"SCHEMA_NAME": "SCHEMA"})
        
        df.to_csv(filepath, index=False)
        return {"message": f"Metadata saved successfully to {filename}", "filepath": filepath}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/start-extraction")
async def api_start_extraction(req: ExtractionRequest):
    try:
        config_filename = f"{req.source}_{req.cloud}_{req.target}.cfg"
        config_path = os.path.join(CONFIG_DIR, config_filename)
        
        if not os.path.exists(config_path):
            raise HTTPException(status_code=404, detail="Configuration not found.")
            
        metadata_path = os.path.join(METADATA_DIR, req.metadata_filename)
        if not os.path.exists(metadata_path):
             raise HTTPException(status_code=404, detail=f"Metadata file {req.metadata_filename} not found in {METADATA_DIR}")

        if req.source == "sapsqlserver":
            try:
                Full_Load(req.source, req.cloud, req.target)
                return {"message": "Extraction completed successfully"}
            except Exception as e:
                import traceback
                traceback.print_exc()
                raise HTTPException(status_code=500, detail=str(e))
        else:
            raise HTTPException(status_code=400, detail=f"Source {req.source} not supported for extraction.")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
