from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime

with DAG(
    dag_id="customer_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="30 10 * * 1",
    catchup=False,
) as dag:

    create_table = SQLExecuteQueryOperator(
        task_id="create_customer_dim",
        conn_id="snowflake_default",
        sql="""
        CREATE OR REPLACE TABLE MYDB.MYSCHEMA.CUSTOMER_DIM
        CLUSTER BY (C_BIRTH_YEAR)
        AS
        SELECT
            C_CUSTOMER_SK,
            C_CUSTOMER_ID,
            C_FIRST_NAME,
            C_LAST_NAME,
            C_BIRTH_DAY,
            C_BIRTH_MONTH,
            C_BIRTH_YEAR,
            C_BIRTH_COUNTRY,
            C_EMAIL_ADDRESS,
            C_PREFERRED_CUST_FLAG,
            CONCAT(C_FIRST_NAME,' ',C_LAST_NAME) AS FULL_NAME,
            YEAR(CURRENT_DATE()) - C_BIRTH_YEAR AS AGE,
            CASE
                WHEN C_PREFERRED_CUST_FLAG='Y'
                THEN 'Preferred'
                ELSE 'Regular'
            END AS CUSTOMER_CATEGORY
        FROM SNOWFLAKE_SAMPLE_DATA.TPCDS_SF10TCL.CUSTOMER;
        """,
    )

    create_view = SQLExecuteQueryOperator(
        task_id="create_customer_view",
        conn_id="snowflake_default",
        sql="""
        CREATE OR REPLACE VIEW MYDB.MYSCHEMA.CUSTOMER_VIEW AS
        SELECT
            C_CUSTOMER_ID,
            FULL_NAME,
            AGE,
            CUSTOMER_CATEGORY,
            C_EMAIL_ADDRESS
        FROM MYDB.MYSCHEMA.CUSTOMER_DIM;
        """,
    )

    verify_table = SQLExecuteQueryOperator(
        task_id="verify_table",
        conn_id="snowflake_default",
        sql="""
        SELECT COUNT(*) FROM MYDB.MYSCHEMA.CUSTOMER_DIM;
        """,
    )

    create_table >> create_view >> verify_table