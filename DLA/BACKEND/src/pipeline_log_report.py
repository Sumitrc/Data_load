import pandas as pd
import os
import uuid
from datetime import datetime


class PipelineLogger:

    def __init__(self, base_dir):

        self.base_dir = base_dir
        self.logs = []

        # Create logs directory
        self.log_dir = os.path.join(base_dir, "logs")
        os.makedirs(self.log_dir, exist_ok=True)

        # Unique pipeline run id
        self.run_id = str(uuid.uuid4())

        # Pipeline timestamp
        self.run_timestamp = datetime.now()

    # -------------------------------------------------------
    # Start log for a table
    # -------------------------------------------------------

    def start_table_log(self, source_system, cloud, target_system,
                        database, schema, table):

        log = {
            "run_id": self.run_id,
            "run_timestamp": self.run_timestamp,
            "source_system": source_system,
            "cloud": cloud,
            "target_system": target_system,

            "database_name": database,
            "schema_name": schema,
            "table_name": table,

            "source_row_count": None,
            "parquet_row_count": None,
            "target_row_count": None,

            "parquet_file_path": None,
            "s3_path": None,

            "start_time": datetime.now(),
            "end_time": None,
            "duration_seconds": None,

            "status": None,
            "error_message": None,

            "extraction_status": None,
            "upload_status": None,
            "table_creation_status": None,
            "load_status": None
        }

        return log

    # Update row counts
    
    def update_row_counts(self, log,
                          source_count=None,
                          parquet_count=None,
                          target_count=None):

        if source_count is not None:
            log["source_row_count"] = source_count

        if parquet_count is not None:
            log["parquet_row_count"] = parquet_count

        if target_count is not None:
            log["target_row_count"] = target_count

        return log

    # Update file paths

    def update_file_paths(self, log,
                          parquet_path=None,
                          s3_path=None):

        if parquet_path is not None:
            log["parquet_file_path"] = parquet_path

        if s3_path is not None:
            log["s3_path"] = s3_path

        return log

    # Update step status

    def update_step_status(self, log, step, status):

        step_map = {
            "extraction": "extraction_status",
            "upload": "upload_status",
            "table_creation": "table_creation_status",
            "load": "load_status"
        }

        if step in step_map:
            log[step_map[step]] = status

        return log

    # Mark success

    def mark_success(self, log):

        log["status"] = "SUCCESS"
        return log

    # Mark failure

    def mark_failure(self, log, error_message):

        log["status"] = "FAILED"
        log["error_message"] = str(error_message)

        return log

    # Finalize log

    def finalize_table_log(self, log):

        log["end_time"] = datetime.now()

        log["duration_seconds"] = (
            log["end_time"] - log["start_time"]
        ).total_seconds()

        self.logs.append(log)

    # Save logs
    def save_logs(self):

        if not self.logs:
            print("No logs to save.")
            return

        df = pd.DataFrame(self.logs)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

        csv_path = os.path.join(
            self.log_dir,
            f"migration_log_{timestamp}.csv"
        )

        parquet_path = os.path.join(
            self.log_dir,
            f"migration_log_{timestamp}.parquet"
        )

        df.to_csv(csv_path, index=False)
        df.to_parquet(parquet_path, index=False)

        print("\nPipeline Logs Saved:")
        print(csv_path)
        print(parquet_path)