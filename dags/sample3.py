
import time
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import boto3

from Scripts.fdfdg import glue_job


# Define the DAG
with DAG(
    dag_id="sample333",                 # Unique name for your DAG
    start_date=datetime(2025, 1, 1),       # When to start scheduling
    # schedule_interval="@daily",            # Run frequency (daily here)
    schedule=None,
    catchup=False                          # Do not run for past dates
) as dag:
    rds_to_s3 = PythonOperator(task_id="RDS_to_S3",
                   python_callable=glue_job,
                   op_kwargs={"job_name": "rds_to_s3_ingestion", "region": "us-east-1", "poll_interval": 15}
                   )

    s3_to_redshift = PythonOperator(task_id="S3_to_Redshift",
                               python_callable=glue_job,
                               op_kwargs={"job_name": "s3_redshift_ingestion", "region": "us-east-1",
                                           "poll_interval": 15}
                               )

    # s3_to_redshift >> rds_to_s3