from pyspark.sql import SparkSession

from libs.logger import PipelineLogger


class GCSCSVReader:
    """
    Reads CSV files from Google Cloud Storage using Spark.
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
    # Read CSV
    # ======================================================

    def read_csv(
        self,
        file_path,
        header=True,
        infer_schema=True,
        delimiter=","
    ):

        spark = SparkSession.builder.getOrCreate()

        try:

            self.logger.info(
                f"Starting to read CSV file '{file_path}'.",
                component="GCSCSVReader"
            )

            df = (
                spark.read
                .format("csv")
                .option("header", str(header).lower())
                .option("inferSchema", str(infer_schema).lower())
                .option("delimiter", delimiter)
                .load(file_path)
            )

            record_count = df.count()

            self.logger.info(
                f"Successfully read {record_count} records from '{file_path}'.",
                component="GCSCSVReader"
            )

            return df

        except Exception as e:

            self.logger.error(
                f"Failed to read CSV file '{file_path}'. Error: {str(e)}",
                component="GCSCSVReader"
            )

            raise