from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig
from cosmos.constants import TestBehavior
import os


# s3 bucket
S3_BUCKET_NAME = "airflow-mwaa-hnmike"  

# dinh nghia lakehouse
default_args = {
    'owner': 'airbucket',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='aws_lakehouse', #
    default_args=default_args,
    description='Automate Lakehouse: Raw -> Bronze -> Silver -> Gold -> dbt Test',
    schedule_interval='@daily',
    start_date=datetime(2025, 12, 1),
) as dag:

    # raw to bronze
    raw_to_bronze = GlueJobOperator(
        task_id='glue_raw_to_bronze',
        job_name='ecom_raw_to_bronze',  
        script_location=f's3://{S3_BUCKET_NAME}/scripts/raw_to_bronze.py',
        aws_conn_id='aws_athena_conn',
        iam_role_name='EcomLakehouseGlueRole', 
        region_name='ap-southeast-2',
        script_args={
            '--job-bookmark-option': 'job-bookmark-enable',
            '--day_to_process': '{{ ds }}'
        }
    )

    # bronze to silver
    bronze_to_silver = GlueJobOperator(
        task_id='glue_bronze_to_silver',
        job_name='ecom_bronze_to_silver',  
        script_location=f's3://{S3_BUCKET_NAME}/scripts/bronze_to_silver.py',
        aws_conn_id='aws_athena_conn',
        iam_role_name='EcomLakehouseGlueRole', 
        region_name='ap-southeast-2',
        script_args={
            '--day_to_process': '{{ ds }}'
        }
    )

  # silver to gold
    silver_to_gold = GlueJobOperator(
        task_id='glue_silver_to_gold',
        job_name='ecom_silver_to_gold',  
        script_location=f's3://{S3_BUCKET_NAME}/scripts/silver_to_gold.py',
        aws_conn_id='aws_athena_conn',
        iam_role_name='EcomLakehouseGlueRole',
        region_name='ap-southeast-2',
        script_args={
            '--day_to_process': '{{ ds }}'
        }
    )

  
    
    # Raw -> Bronze -> Silver -> Gold -> dbt
    raw_to_bronze >> bronze_to_silver >> silver_to_gold 
