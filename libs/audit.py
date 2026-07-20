import uuid

from google.cloud import bigquery


class AuditManager:
    """
    Handles audit records for pipeline executions.
    """

    def __init__(self, config, execution_id):

        self.config = config

        self.execution_id = execution_id

        self.bq_client = bigquery.Client()

        self.project = config.get("bigquery", "project")
        self.dataset = config.get("bigquery", "dataset")

        self.audit_table = (
            f"{self.project}."
            f"{self.dataset}."
            f"{config.get('bigquery', 'tables', 'audit')}"
        )

    # ======================================================
    # Convert datetime to string
    # ======================================================

    def _datetime_to_string(self, value):

        if value is None:
            return None

        return value.strftime("%Y-%m-%d %H:%M:%S")

    # ======================================================
    # Create Audit Record
    # ======================================================

    def create_record(
        self,
        pipeline_name,
        datasource,
        hospital_name,
        table_name,
        load_type,
        extraction_start,
        extraction_end,
        records_extracted,
        records_loaded,
        status,
        error_message=None
    ):

        duration = (
            extraction_end - extraction_start
        ).total_seconds()

        return {

            "audit_id": str(uuid.uuid4()),

            "execution_id": self.execution_id,

            "pipeline_name": pipeline_name,

            "datasource": datasource,

            "hospital_name": hospital_name,

            "table_name": table_name,

            "load_type": load_type,

            "extraction_start": self._datetime_to_string(
                extraction_start
            ),

            "extraction_end": self._datetime_to_string(
                extraction_end
            ),

            "records_extracted": records_extracted,

            "records_loaded": records_loaded,

            "duration_seconds": duration,

            "error_message": error_message
        }


    # ======================================================
    # Success
    # ======================================================

    def success(
        self,
        pipeline_name,
        datasource,
        hospital_name,
        table_name,
        load_type,
        extraction_start,
        extraction_end,
        records_extracted,
        records_loaded
    ):

        record = self.create_record(
            pipeline_name,
            datasource,
            hospital_name,
            table_name,
            load_type,
            extraction_start,
            extraction_end,
            records_extracted,
            records_loaded,
            "SUCCESS"
        )

        self._write(record)


    # ======================================================
    # Failure
    # ======================================================

    def failure(
        self,
        pipeline_name,
        datasource,
        hospital_name,
        table_name,
        load_type,
        extraction_start,
        extraction_end,
        records_extracted,
        records_loaded,
        error_message
    ):

        record = self.create_record(
            pipeline_name,
            datasource,
            hospital_name,
            table_name,
            load_type,
            extraction_start,
            extraction_end,
            records_extracted,
            records_loaded,
            "FAILED",
            error_message
        )

        self._write(record)


    # ======================================================
    # Write to BigQuery
    # ======================================================

    def _write(self, record):

        errors = self.bq_client.insert_rows_json(
            self.audit_table,
            [record]
        )

        if errors:

            raise RuntimeError(
                f"Failed to insert audit record: {errors}"
            )

        print(
            f"Audit record inserted for "
            f"{record['table_name']}"
        )