"""
Operator for exporting data from StarRocks to Google Cloud Storage (GCS).

This operator generates and executes an `INSERT INTO FILES` statement
to unload StarRocks data into a GCS bucket in Parquet format.
"""

from airflow.models import BaseOperator
from starrocks.hooks.starrocks import StarRocksHook


class StarRocksToGCSOperator(BaseOperator):
    """
    Transfers data from StarRocks to GCS.

    :param sql: The SELECT query to fetch data from StarRocks
    :param bucket: GCS bucket name (without gs:// prefix)
    :param filename: Path inside the bucket (e.g., folder/file.parquet)
    :param host: StarRocks host
    :param port: StarRocks port
    :param user: StarRocks username
    :param password: StarRocks password
    :param database: StarRocks database name
    :param gcs_endpoint: GCS S3-compatible endpoint
    :param gcs_region: GCS region
    :param gcs_access_key: Access key for GCS (if required)
    :param gcs_secret_key: Secret key for GCS (if required)
    """

    template_fields = ("sql", "bucket", "filename", "host", "database")

    def __init__(
        self,
        sql,
        bucket,
        filename,
        host,
        port,
        user,
        password,
        database,
        gcs_endpoint="https://storage.googleapis.com",
        gcs_region="auto",
        gcs_access_key="",
        gcs_secret_key="",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.sql = sql
        self.bucket = bucket
        self.filename = filename
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.gcs_endpoint = gcs_endpoint
        self.gcs_region = gcs_region
        self.gcs_access_key = gcs_access_key
        self.gcs_secret_key = gcs_secret_key

    def execute(self, context):
        # Build the S3/GCS-compatible path
        file_path = f"s3://{self.bucket}/{self.filename}"

        # Construct the INSERT INTO FILES SQL
        export_sql = f"""
        INSERT INTO FILES (
            "path" = "{file_path}",
            "format" = "parquet",
            "aws.s3.endpoint" = "{self.gcs_endpoint}",
            "aws.s3.region" = "{self.gcs_region}",
            "aws.s3.use_aws_sdk_default_behavior" = "false",
            "aws.s3.enable_ssl" = "false",
            "aws.s3.use_instance_profile" = "false",
            "aws.s3.access_key" = "{self.gcs_access_key}",
            "aws.s3.secret_key" = "{self.gcs_secret_key}"
        )
        {self.sql};
        """

        self.log.info("Executing StarRocks export to GCS: %s", export_sql)

        # Run the query using StarRocksHook
        hook = StarRocksHook(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self.password,
            database=self.database,
        )

        result = hook.run(export_sql)
        self.log.info("Export finished successfully.")
        return result
