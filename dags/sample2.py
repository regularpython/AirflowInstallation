# /opt/airflow/dags/sample2.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import boto3
import time

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

def start_and_wait_glue(job_name: str, region: str = "us-east-1", poll_interval: int = 15):
    client = boto3.client("glue", region_name=region)
    resp = client.start_job_run(JobName=job_name)
    run_id = resp["JobRunId"]
    while True:
        jr = client.get_job_run(JobName=job_name, RunId=run_id)["JobRun"]
        state = jr["JobRunState"]
        if state in ("SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT"):
            if state != "SUCCEEDED":
                raise RuntimeError(f"Glue job {job_name} ended with state: {state}")
            return {"job_name": job_name, "run_id": run_id, "state": state}
        time.sleep(poll_interval)

with DAG(
    dag_id="my_single_glue_job_boto3",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    # schedule_interval=None,
    catchup=False,
) as dag:

    run_job = PythonOperator(
        task_id="run_s3_redshift_ingestion",
        python_callable=start_and_wait_glue,
        op_kwargs={"job_name": "rds_to_s3_ingestion", "region": "us-east-1","aws_conn_id": "aws_default", "poll_interval": 15},
    )
