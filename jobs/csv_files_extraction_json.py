import uuid
from datetime import datetime

from libs.config import Config
from libs.logger import PipelineLogger
from libs.GCSCSVReader import GCSCSVReader
from libs.GCSJsonWriter import GCSJsonWriter
from libs.audit import AuditManager


def run_pipeline(
    csv_path,
    staging_output_path,
    config_path="config-folder/environment.yaml"
):

    # ======================================================
    # 1. Initialize Execution
    # ======================================================

    execution_id = str(uuid.uuid4())

    config = Config(config_path)

    logger = PipelineLogger(
        config,
        execution_id
    )

    reader = GCSCSVReader(
        config,
        execution_id
    )

    writer = GCSJsonWriter(
        config,
        execution_id
    )

    auditor = AuditManager(
        config,
        execution_id
    )


    # ======================================================
    # 2. Start Pipeline
    # ======================================================

    logger.info(
        f"Starting CSV Staging Pipeline. Execution ID: {execution_id}",
        component="ORCHESTRATOR"
    )


    extraction_start = datetime.utcnow()

    records_extracted = 0
    records_loaded = 0


    # Extract table name from CSV path
    table_name = (
        csv_path.split("/")[-1]
        .replace(".csv", "")
    )


    try:

        # ==================================================
        # 3. Read CSV from GCS
        # ==================================================

        df = reader.read_csv(
            csv_path
        )

        records_extracted = df.count()


        # ==================================================
        # 4. Write JSON to GCS Staging
        # ==================================================

        writer.write_json(
            df=df,
            output_path=staging_output_path,
            mode="overwrite"
        )

        records_loaded = records_extracted


        extraction_end = datetime.utcnow()


        # ==================================================
        # 5. Audit Success
        # ==================================================

        auditor.success(
            pipeline_name="CSV_Staging_Pipeline",

            datasource=csv_path,

            hospital_name="N/A",

            table_name=table_name,

            load_type="FULL",

            extraction_start=extraction_start,

            extraction_end=extraction_end,

            records_extracted=records_extracted,

            records_loaded=records_loaded
        )


        # ==================================================
        # 6. Log Success
        # ==================================================

        logger.info(
            f"Pipeline completed successfully for '{csv_path}'.",
            component="ORCHESTRATOR"
        )


    except Exception as err:

        # ==================================================
        # 7. Handle Pipeline Failure
        # ==================================================

        extraction_end = datetime.utcnow()

        error_message = str(err)


        logger.error(
            f"Pipeline failed. Error: {error_message}",
            component="ORCHESTRATOR"
        )


        # ==================================================
        # 8. Audit Failure
        # ==================================================

        auditor.failure(
            pipeline_name="CSV_Staging_Pipeline",

            datasource=csv_path,

            hospital_name="N/A",

            table_name=table_name,

            load_type="FULL",

            extraction_start=extraction_start,

            extraction_end=extraction_end,

            records_extracted=records_extracted,

            records_loaded=records_loaded,

            error_message=error_message
        )


        raise


# ==========================================================
# Main Entry Point
# ==========================================================

if __name__ == "__main__":

    run_pipeline(

        csv_path=(
            "gs://your-bucket/"
            "landing/"
            "patients.csv"
        ),

        staging_output_path=(
            "gs://your-bucket/"
            "staging/"
            "hospital-a/"
            "patients/"
        )
    )