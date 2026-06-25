# Customer Pipeline using Snowflake and Airflow

## Overview
This project demonstrates an end-to-end ETL pipeline using Snowflake and Apache Airflow.

## Source
SNOWFLAKE_SAMPLE_DATA.TPCDS_SF10TCL.CUSTOMER

## Transformations
- Selected 10 customer columns
- Created derived columns:
  - FULL_NAME
  - AGE
  - CUSTOMER_CATEGORY

## Data Warehouse Objects
- CUSTOMER_DIM table
- CUSTOMER_VIEW view
- Clustering Key on C_BIRTH_YEAR

## Airflow Workflow
1. Create CUSTOMER_DIM
2. Create CUSTOMER_VIEW
3. Verify table creation

## Schedule
Runs based on cron expression configured in the DAG.

## Technologies Used
- Snowflake
- Apache Airflow
- Astro CLI
- Python
- SQL