"""
Example DAG demonstrating usage of StarRocksProvider with StarRocksOperator.

Replace with a working DAG once your provider is complete.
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
        host="localhost",         # replace with your FE host
        port=9030,                # default StarRocks MySQL port
        user="root",              # replace with your username
        password="your_password", # replace with your password
        database="test_db",       # replace with your database
    )
