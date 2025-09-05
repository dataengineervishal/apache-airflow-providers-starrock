from airflow.models import BaseOperator
from airflow.exceptions import AirflowException
from starrocks.hooks.starrocks import StarRocksHook

class StarRocksOperator(BaseOperator):
    """
    Executes SQL in a StarRocks database.
    """

    template_fields = ("sql", "host", "port", "user", "database")
    ui_color = "#e0f7fa"

    def __init__(self, sql, host, port, user, password, database=None, autocommit=True, **kwargs):
        super().__init__(**kwargs)
        self.sql = sql
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.autocommit = autocommit

    def execute(self, context):
        hook = StarRocksHook(
            host=self.host,
            port=self.port,
            user=self.user,
            password=self.password,
            database=self.database
        )

        try:
            self.log.info("Executing SQL: %s", self.sql)
            conn = hook.get_conn()
            cursor = conn.cursor()
            cursor.execute(self.sql)

            if cursor.description:  # SELECT
                result = cursor.fetchall()
                self.log.info("Query returned %d rows", len(result))
                return result
            else:  # DDL/DML
                if self.autocommit:
                    conn.commit()
                self.log.info("Statement executed successfully")
                return f"Statement executed successfully: {self.sql}"

        except Exception as e:
            self.log.error("Failed to execute SQL: %s", e)
            raise AirflowException(f"StarRocks execution failed: {e}")

        finally:
            try:
                cursor.close()
                conn.close()
            except Exception:
                pass
