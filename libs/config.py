import yaml


class Config:
    """
    Reads and provides access to values stored in environment.yaml.
    """

    def __init__(self, config_path: str):
        with open(config_path, "r") as file:
            self.config = yaml.safe_load(file)

    def get(self, *keys):
        """
        Retrieve a nested configuration value.

        Example:
            config.get("gcs", "bucket")
            config.get("datasources", "hospital_a_db")
        """

        value = self.config

        for key in keys:
            value = value[key]

        return value

    def get_datasource(self, datasource_name):
        """
        Return datasource configuration.

        Example:
            config.get_datasource("hospital_a_db")
        """
        return self.config["datasources"][datasource_name]

    def get_bucket(self):
        return self.config["gcs"]["bucket"]

    def get_dataset(self):
        return self.config["bigquery"]["dataset"]

    def get_project(self):
        return self.config["project"]["id"]