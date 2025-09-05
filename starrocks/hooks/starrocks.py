"""
Hook for connecting to StarRocks database from Airflow.

Uses mysqlclient (MySQLdb) for connectivity since StarRocks is MySQL protocol compatible.
"""

import MySQLdb
from airflow.hooks.base import BaseHook


class StarRocksHook(BaseHook):
    """
    Airflow Hook for StarRocks using mysqlclient.

    Pass connection details directly when creating the hook.
    """

    hook_name = "StarRocks"

    def __init__(self, host, user, password, database=None, port=9030):
        super().__init__()
        self.host = host
        self.user = user
        self.password = password
        self.database = database
        self.port = port
        self._conn = None  # cached connection

    def get_conn(self):
        """
        Returns a live connection to StarRocks using mysqlclient.
        """
        if self._conn is not None:
            return self._conn

        self.log.info(
            "Connecting to StarRocks at %s:%s, schema: %s, user: %s",
            self.host,
            self.port,
            self.database,
            self.user,
        )

        self._conn = MySQLdb.connect(
            host=self.host,
            port=self.port,
            user=self.user,
            passwd=self.password,
            db=self.database or "",
            charset="utf8",
            autocommit=True,
        )
        return self._conn

    def get_cursor(self):
        """Returns a cursor object from the connection."""
        return self.get_conn().cursor()

    def run(self, sql, parameters=None):
        """
        Executes SQL on StarRocks and returns results or rowcount.
        Returns:
          - list of rows for SELECT queries
          - number of affected rows for DML/DDL queries
        Raises:
          - Exception if execution fails
        """
        try:
            self.log.info("Running SQL on StarRocks: %s", sql)
            cursor = self.get_cursor()
            cursor.execute(sql, parameters or ())

            # If SELECT or query with result set
            if cursor.description:
                result = cursor.fetchall()
                return result

            # For INSERT/UPDATE/DELETE/DDL
            return cursor.rowcount

        except Exception as e:
            self.log.error("Error executing query: %s", e, exc_info=True)
            raise

    def get_records(self, sql, parameters=None):
        """Convenience wrapper for SELECT queries. Returns all rows."""
        return self.run(sql, parameters)
