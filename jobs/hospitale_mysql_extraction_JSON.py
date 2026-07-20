import os
import uuid
import pandas as pd

from datetime import datetime
from io import StringIO

# Import library components
from libs.config import Config
from libs.logger import PipelineLogger
from libs.mysql_reader import MySQLReader
from libs.GCSJsonWriter import GCSJsonWriter
from libs.archive import ArchiveManager
from libs.audit import AuditManager


# ======================================================
# Load Configuration Metadata
# ======================================================

LOAD_CONFIG_DATA = """database,datasource,tablename,loadtype,watermark,is_active,targetpath
hospital-a-mysql-db,hospital_a_db,encounters,FUll,ModifiedDate,1,hospital-a
hospital-a-mysql-db,hospital_a_db,patients,FUll,ModifiedDate,1,hospital-a
hospital-a-mysql-db,hospital_a_db,transactions,FUll,ModifiedDate,1,hospital-a
hospital-a-mysql-db,hospital_a_db,providers,FUll,,1,hospital-a
hospital-a-mysql-db,hospital_a_db,departments,FUll,,1,hospital-a
hospital-b-mysql-db,hospital_b_db,encounters,FUll,ModifiedDate,1,hospital-b
hospital-b-mysql-db,hospital_b_db,patients,FUll,ModifiedDate,1,hospital-b
hospital-b-mysql-db,hospital_b_db,transactions,FUll,ModifiedDate,1,hospital-b
hospital-b-mysql-db,hospital_b_db,providers,FUll,,1,hospital-b
hospital-b-mysql-db,hospital_b_db,departments,FUll,,1,hospital-b"""


def run_pipeline(config_path="config-folder/environment.yaml"):

    # ======================================================
    # 1. Initialize Execution and Configuration
    # ======================================================

    execution_id = str(uuid.uuid4())

    config = Config(config_path)

    # Initialize Core Global Utilities
    logger = PipelineLogger(
        config,
        execution_id
    )

    writer = GCSJsonWriter(
        config,
        execution_id
    )

    archiver = ArchiveManager(
        config,
        execution_id
    )

    auditor = AuditManager(
        config,
        execution_id
    )

    logger.info(
        f"Starting Data Orchestration Engine. Execution ID: {execution_id}",
        component="ORCHESTRATOR"
    )


    # ======================================================
    # 2. Read Load Configuration Metadata
    # ======================================================

    metadata_df = pd.read_csv(
        StringIO(LOAD_CONFIG_DATA)
    )

    # Filter only active tasks
    active_tasks = metadata_df[
        metadata_df["is_active"] == 1
    ]


    # ======================================================
    # 3. Get GCS Configuration
    # ======================================================

    bucket_name = config.get_bucket()

    staging_name = config.get(
        "gcs",
        "paths",
        "staging"
    ).strip("/")


    # ======================================================
    # 4. Process Each Active Task
    # ======================================================

    for _, row in active_tasks.iterrows():

        datasource_name = row["datasource"]

        table_name = row["tablename"]

        load_type = row["loadtype"]

        watermark_col = (
            row["watermark"]
            if pd.notna(row["watermark"])
            else None
        )

        target_path_folder = row["targetpath"]


        logger.info(
            f"Processing task: "
            f"{datasource_name} -> "
            f"{table_name} "
            f"({load_type})",
            component="ORCHESTRATOR"
        )


        # ==================================================
        # 5. Get MySQL Credentials
        # ==================================================

        try:

            db_credentials = config.get_datasource(
                datasource_name
            )["mysql"]

        except KeyError:

            logger.error(
                f"Datasource block "
                f"'{datasource_name}' "
                f"not defined in YAML configuration file.",
                component="ORCHESTRATOR"
            )

            continue


        # ==================================================
        # 6. Initialize MySQL Reader
        # ==================================================

        reader = MySQLReader(

            host=db_credentials["host"],

            port=db_credentials["port"],

            database=db_credentials["database"],

            username=db_credentials["username"],

            password=str(
                db_credentials["password"]
            ),

            config=config,

            execution_id=execution_id
        )


        # ==================================================
        # 7. Setup Staging GCS Path
        # ==================================================

        staging_output_path = (
            f"gs://{bucket_name}/"
            f"{staging_name}/"
            f"{target_path_folder}/"
            f"{table_name}/"
        )


        # ==================================================
        # 8. Initialize Audit Metrics
        # ==================================================

        extraction_start = datetime.utcnow()

        records_extracted = 0

        records_loaded = 0


        try:

            # ==================================================
            # 9. Archive Layer
            # ==================================================

            # Runs before writing new staging data.
            # Uncomment when ArchiveManager is ready.

            # archiver.archive_table(
            #     table_name=f"{target_path_folder}_{table_name}",
            #     source_path=staging_output_path,
            #     mode="overwrite"
            # )


            # ==================================================
            # 10. Extract Data from MySQL
            # ==================================================

            df = reader.read_table(

                table_name=table_name,

                load_type=load_type,

                watermark_column=watermark_col,

                last_watermark=None
            )


            records_extracted = df.count()


            # ==================================================
            # 11. Write Data to GCS Staging as JSON
            # ==================================================

            writer.write_json(

                df=df,

                output_path=staging_output_path,

                mode="overwrite"
            )


            records_loaded = records_extracted


            extraction_end = datetime.utcnow()


            # ==================================================
            # 12. Write Successful Audit Record
            # ==================================================

            auditor.success(

                pipeline_name=(
                    "Hospital_Data_Ingestion_Pipeline"
                ),

                datasource=datasource_name,

                hospital_name=datasource_name,

                table_name=table_name,

                load_type=load_type,

                extraction_start=extraction_start,

                extraction_end=extraction_end,

                records_extracted=records_extracted,

                records_loaded=records_loaded
            )


        except Exception as err:

            # ==================================================
            # 13. Handle Pipeline Failure
            # ==================================================

            extraction_end = datetime.utcnow()

            error_msg = str(err)


            logger.error(

                f"Pipeline flow broke down "
                f"processing table '{table_name}'. "
                f"Error: {error_msg}",

                component="ORCHESTRATOR"
            )


            # ==================================================
            # 14. Write Failure Audit Record
            # ==================================================

            auditor.failure(

                pipeline_name=(
                    "Hospital_Data_Ingestion_Pipeline"
                ),

                datasource=datasource_name,

                hospital_name=datasource_name,

                table_name=table_name,

                load_type=load_type,

                extraction_start=extraction_start,

                extraction_end=extraction_end,

                records_extracted=records_extracted,

                records_loaded=records_loaded,

                error_message=error_msg
            )


    # ======================================================
    # 15. Pipeline Complete
    # ======================================================

    logger.info(
        "ETL Cycle Processing Sequence Complete.",
        component="ORCHESTRATOR"
    )


# ==========================================================
# Main Entry Point
# ==========================================================

if __name__ == "__main__":

    run_pipeline()