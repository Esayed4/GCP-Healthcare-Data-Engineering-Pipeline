import uuid
import json
from datetime import datetime

from google.cloud import storage


class PipelineLogger:
    """
    Lightweight pipeline logger.
    Logs are printed, stored in memory, and written to Cloud Storage.
    """

    def __init__(self, config, execution_id):

        self.execution_id = execution_id
        self.logs = []

        self.bucket_name = config.get("gcs", "bucket")

        logs_path = config.get("gcs", "paths", "logs")

        self.log_file = (
            f"{logs_path}"
            f"{execution_id}.jsonl"
        )

        self.storage_client = storage.Client()
        self.bucket = self.storage_client.bucket(self.bucket_name)

    # ======================================================
    # Log Message
    # ======================================================

    def log(
        self,
        level,
        message,
        component="GENERAL"
    ):

        record = {
            "log_id": str(uuid.uuid4()),
            "execution_id": self.execution_id,
            "timestamp": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
            "level": level,
            "component": component,
            "message": message
        }

        self.logs.append(record)

        print(
            f"[{record['timestamp']}] "
            f"[{level}] "
            f"{component} | "
            f"{message}"
        )

        self._write_to_gcs(record)

    # ======================================================
    # Write Log to GCS
    # ======================================================

    def _write_to_gcs(self, record):

        blob = self.bucket.blob(self.log_file)

        try:

            existing = ""

            if blob.exists():
                existing = blob.download_as_text()

            existing += json.dumps(record) + "\n"

            blob.upload_from_string(
                existing,
                content_type="application/json"
            )

        except Exception as e:

            print(f"Failed to write log to GCS: {e}")

    # ======================================================
    # INFO
    # ======================================================

    def info(self, message, component="GENERAL"):

        self.log("INFO", message, component)

    # ======================================================
    # WARNING
    # ======================================================

    def warning(self, message, component="GENERAL"):

        self.log("WARNING", message, component)

    # ======================================================
    # ERROR
    # ======================================================

    def error(self, message, component="GENERAL"):

        self.log("ERROR", message, component)

    # ======================================================
    # Get Logs
    # ======================================================

    def get_logs(self):

        return self.logs