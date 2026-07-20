from pyspark.sql import SparkSession

from libs.logger import PipelineLogger


class ArchiveManager:
    """
    Archives data from staging layer to archive layer.
    Reads data from a table path and writes it as Parquet.
    """

    def __init__(
        self,
        config,
        execution_id
    ):

        self.config = config
        self.execution_id = execution_id

        self.spark = SparkSession.builder.getOrCreate()

        self.logger = PipelineLogger(
            config,
            execution_id
        )


        bucket = config.get(
            "gcs",
            "bucket"
        )


        self.archive_path = (
            f"gs://{bucket}/"
            f"{config.get('gcs', 'paths', 'archive')}"
        )


    # ======================================================
    # Archive Table
    # ======================================================

    def archive_table(
        self,
        table_name,
        source_path,
        mode="overwrite"
    ):

        destination_path = (
            f"{self.archive_path}{table_name}/"
        )


        try:

            self.logger.info(
                f"Starting archive for table '{table_name}'.",
                component="ArchiveManager"
            )


            # ==========================================
            # Read Table Path
            # ==========================================

            df = (
                self.spark.read
                .parquet(source_path)
            )


            record_count = df.count()


            self.logger.info(
                f"Read {record_count} records from '{source_path}'.",
                component="ArchiveManager"
            )


            # ==========================================
            # Write Archive Parquet
            # ==========================================

            (
                df.write
                .format("parquet")
                .mode(mode)
                .save(destination_path)
            )


            self.logger.info(
                f"Successfully archived '{table_name}' to '{destination_path}'.",
                component="ArchiveManager"
            )


        except Exception as e:


            self.logger.error(
                f"Archive failed for '{table_name}'. Error: {str(e)}",
                component="ArchiveManager"
            )


            raise