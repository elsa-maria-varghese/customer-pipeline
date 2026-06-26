from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime

with DAG(
    dag_id="customer_sales_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="* 10 * * 1",
    catchup=False,
) as dag:

    create_sales_fact = SQLExecuteQueryOperator(
        task_id="create_customer_sales_fact",
        conn_id="snowflake_default",
        sql="""
        CREATE OR REPLACE TABLE SALESDB.SALES_SCHEMA.CUSTOMER_SALES_FACT
        CLUSTER BY (I_CATEGORY, C_BIRTH_YEAR)
        AS

        WITH top_sales AS (
            SELECT
                SS_CUSTOMER_SK,
                SS_ITEM_SK,
                SS_SALES_PRICE,
                SS_QUANTITY,
                SS_QUANTITY * SS_SALES_PRICE AS TOTAL_REVENUE
            FROM SNOWFLAKE_SAMPLE_DATA.TPCDS_SF10TCL.STORE_SALES
            WHERE SS_QUANTITY IS NOT NULL
              AND SS_SALES_PRICE IS NOT NULL
            ORDER BY TOTAL_REVENUE DESC
            LIMIT 30000
        )

        SELECT
            c.C_CUSTOMER_ID,
            c.C_FIRST_NAME,
            c.C_LAST_NAME,
            c.C_BIRTH_YEAR,
            i.I_ITEM_ID,
            i.I_CATEGORY,
            ts.SS_SALES_PRICE,

            ts.TOTAL_REVENUE,

            CONCAT(c.C_FIRST_NAME,' ',c.C_LAST_NAME) AS FULL_NAME,

            YEAR(CURRENT_DATE()) - c.C_BIRTH_YEAR AS CUSTOMER_AGE

        FROM top_sales ts

        INNER JOIN SNOWFLAKE_SAMPLE_DATA.TPCDS_SF10TCL.CUSTOMER c
            ON c.C_CUSTOMER_SK = ts.SS_CUSTOMER_SK

        INNER JOIN SNOWFLAKE_SAMPLE_DATA.TPCDS_SF10TCL.ITEM i
            ON i.I_ITEM_SK = ts.SS_ITEM_SK;
        """,
    )

    create_view = SQLExecuteQueryOperator(
        task_id="create_customer_sales_view",
        conn_id="snowflake_default",
        sql="""
        CREATE OR REPLACE VIEW SALESDB.SALES_SCHEMA.CUSTOMER_SALES_VIEW AS

        SELECT
            C_CUSTOMER_ID,
            FULL_NAME,
            CUSTOMER_AGE,
            I_CATEGORY,
            SS_SALES_PRICE,
            TOTAL_REVENUE

        FROM SALESDB.SALES_SCHEMA.CUSTOMER_SALES_FACT;
        """,
    )

    verify_table = SQLExecuteQueryOperator(
        task_id="verify_customer_sales_fact",
        conn_id="snowflake_default",
        sql="""
        SELECT COUNT(*)
        FROM SALESDB.SALES_SCHEMA.CUSTOMER_SALES_FACT;
        """,
    )

    create_sales_fact >> create_view >> verify_table