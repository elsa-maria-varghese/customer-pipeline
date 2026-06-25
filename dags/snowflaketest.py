from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

with DAG(
    dag_id="snowflake_test",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    test_connection = SQLExecuteQueryOperator(
        task_id="test_connection",
        conn_id="snowflake_default",
        sql="SELECT CURRENT_VERSION();",
    )