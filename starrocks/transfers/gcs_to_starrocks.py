"""
Operator to create a StarRocks table from GCS parquet/csv files.

This operator will throw an error if the table already exists.
"""

from airflow.models import BaseOperator
from airflow.exceptions import AirflowException
from starrocks.hooks.starrocks import StarRocksHook


class GCSToStarRocksOperator(BaseOperator):
    """
    Creates a StarRocks table from GCS files.

    :param database: Target database in StarRocks.
    :param table: Target table name in StarRocks.
    :param gcs_path: GCS path to the file(s).
    :param file_format: File format (e.g., "parquet", "csv").
    :param service_account_email: GCP service account email with access.
    :param service_account_key_id: Service account private key ID.
    :param service_account_private_key: Service account private key.
    :param starrocks_conn_id: Airflow connection ID for StarRocks.
    """

    template_fields = (
        "database",
        "table",
        "gcs_path",
    )

    def __init__(
        self,
        database: str,
        table: str,
        gcs_path: str,
        file_format: str = "parquet",
        service_account_email: str = None,
        service_account_key_id: str = None,
        service_account_private_key: str = None,
        starrocks_conn_id: str = "starrocks_default",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.database = database
        self.table = table
        self.gcs_path = gcs_path
        self.file_format = file_format
        self.service_account_email = service_account_email
        self.service_account_key_id = service_account_key_id
        self.service_account_private_key = service_account_private_key
        self.starrocks_conn_id = starrocks_conn_id

    def execute(self, context):
        hook = StarRocksHook(starrocks_conn_id=self.starrocks_conn_id)

        try:
            # Check if table already exists
            check_sql = f"SHOW TABLES FROM {self.database} LIKE '{self.table}';"
            existing = hook.get_records(check_sql)

            if existing:
                raise AirflowException(
                    f"Table {self.database}.{self.table} already exists in StarRocks."
                )

            # Build CREATE TABLE query
            create_sql = f"""
            CREATE TABLE {self.database}.{self.table} AS
            SELECT * FROM FILES (
                "path" = "{self.gcs_path}",
                "format" = "{self.file_format}",
                "gcp.gcs.service_account_email" = "{self.service_account_email}",
                "gcp.gcs.service_account_private_key_id" = "{self.service_account_key_id}",
                "gcp.gcs.service_account_private_key" = "{self.service_account_private_key}"
            );
            """

            self.log.info("Executing SQL:\n%s", create_sql)
            hook.run(create_sql)

            self.log.info(
                "Table %s.%s created successfully from GCS path %s",
                self.database,
                self.table,
                self.gcs_path,
            )

        except AirflowException:
            # Known error (like table exists), just re-raise
            raise
        except Exception as e:
            self.log.error(
                "Failed to create table %s.%s from GCS path %s. Error: %s",
                self.database,
                self.table,
                self.gcs_path,
                str(e),
            )
            raise AirflowException(f"StarRocks table creation failed: {e}")
