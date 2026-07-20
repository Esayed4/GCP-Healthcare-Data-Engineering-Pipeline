from libs.logger import PipelineLogger


class GCSJsonWriter:
    """
    Writes Spark DataFrame into Google Cloud Storage as JSON files.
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
    # Write DataFrame as JSON
    # ======================================================

    def write_json(
        self,
        df,
        output_path,
        mode="overwrite"
    ):

        try:

            self.logger.info(
                f"Starting JSON write to '{output_path}'.",
                component="GCSJsonWriter"
            )


            (
                df.write
                .format("json")
                .mode(mode)
                .save(output_path)
            )


            record_count = df.count()


            self.logger.info(
                f"Successfully written {record_count} records to '{output_path}'.",
                component="GCSJsonWriter"
            )


        except Exception as e:

            self.logger.error(
                f"Failed to write JSON to '{output_path}'. Error: {str(e)}",
                component="GCSJsonWriter"
            )

            raise