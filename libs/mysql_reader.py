from pyspark.sql import SparkSession
from datetime import datetime, timedelta

from libs.logger import PipelineLogger


class MySQLReader:
    """
    Reads data from MySQL database using Spark JDBC.
    Supports FULL and INCREMENTAL loads.
    """

    def __init__(
        self,
        host,
        port,
        database,
        username,
        password,
        config,
        execution_id
    ):

        self.host = host
        self.port = port
        self.database = database
        self.username = username
        self.password = password

        self.logger = PipelineLogger(
            config,
            execution_id
        )

        self.mysql_config = {
            "url": (
                f"jdbc:mysql://{self.host}:{self.port}/{self.database}"
            ),
            "driver": "com.mysql.cj.jdbc.Driver",
            "user": self.username,
            "password": self.password
        }

    # ======================================================
    # Get Default Watermark (Last 3 Days)
    # ======================================================

    def _get_default_watermark(self):

        return (
            datetime.now() - timedelta(days=3)
        ).strftime("%Y-%m-%d %H:%M:%S")

    # ======================================================
    # Read Table
    # ======================================================

    def read_table(
        self,
        table_name,
        load_type="FULL",
        watermark_column=None,
        last_watermark=None
    ):

        spark = SparkSession.builder.getOrCreate()

        try:

            self.logger.info(
                f"Starting {load_type.upper()} load for table '{table_name}'.",
                component="MySQLReader"
            )

            # ---------------------------------
            # Full Load
            # ---------------------------------

            if load_type.upper() == "FULL":

                dbtable = table_name

            # ---------------------------------
            # Incremental Load
            # ---------------------------------

            elif load_type.upper() == "INCREMENTAL":

                if not watermark_column:

                    raise ValueError(
                        "watermark_column is required for incremental load."
                    )

                if last_watermark is None:

                    last_watermark = self._get_default_watermark()

                query = f"""
                    SELECT *
                    FROM {table_name}
                    WHERE {watermark_column} > '{last_watermark}'
                """

                dbtable = f"({query}) AS incremental_query"

                self.logger.info(
                    f"Using watermark '{last_watermark}'.",
                    component="MySQLReader"
                )

            else:

                raise ValueError(
                    f"Unsupported load type: {load_type}"
                )

            df = (
                spark.read
                .format("jdbc")
                .option("url", self.mysql_config["url"])
                .option("dbtable", dbtable)
                .option("user", self.mysql_config["user"])
                .option("password", self.mysql_config["password"])
                .option("driver", self.mysql_config["driver"])
                .option("zeroDateTimeBehavior", "CONVERT_TO_NULL")
                .load()
            )

            record_count = df.count()

            self.logger.info(
                f"Successfully read {record_count} records from '{table_name}'.",
                component="MySQLReader"
            )

            return df

        except Exception as e:

            self.logger.error(
                f"Failed to read table '{table_name}'. Error: {str(e)}",
                component="MySQLReader"
            )

            raise