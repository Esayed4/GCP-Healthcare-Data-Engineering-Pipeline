from libs.logger import PipelineLogger


class GCSParquetWriter:
    """
    Writes Spark DataFrame into Google Cloud Storage as Parquet files.
    """

    def __init__(
        self,
        config,
        execution_id
    ):

        self.logger = PipelineLogger(
            config,
            execution_id
        )


    # ======================================================
    # Write DataFrame as Parquet
    # ======================================================

    def write_parquet(
        self,
        df,
        output_path,
        mode="overwrite"
    ):

        try:

            self.logger.info(
                f"Starting parquet write to '{output_path}'.",
                component="GCSParquetWriter"
            )


            (
                df.write
                .format("parquet")
                .mode(mode)
                .save(output_path)
            )


            record_count = df.count()


            self.logger.info(
                f"Successfully written {record_count} records to '{output_path}'.",
                component="GCSParquetWriter"
            )


        except Exception as e:


            self.logger.error(
                f"Failed to write parquet to '{output_path}'. Error: {str(e)}",
                component="GCSParquetWriter"
            )

            raise