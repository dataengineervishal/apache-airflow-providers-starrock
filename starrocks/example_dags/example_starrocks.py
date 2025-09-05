"""
Example DAG demonstrating usage of StarRocksProvider.

Replace with working DAG once your provider is complete.
"""

from airflow import DAG
from airflow.utils.dates import days_ago
from starrocks.operators.starrocks_operator import StarRocksOperator

with DAG(
    dag_id="example_starrocks",
    start_date=days_ago(1),
    schedule_interval=None,
    catchup=False,
    tags=["example", "starrocks"],
) as dag:

    run_sql = StarRocksOperator(
        task_id="run_starrocks_sql",
        sql="SELECT 1;",
        starrocks_conn_id="starrocks_default",
    )