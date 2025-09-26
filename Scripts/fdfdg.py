import boto3
import time


def glue_job(job_name: str, region: str = "us-east-1", poll_interval: int = 15):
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

    
if __name__ == '__main__':
    job_name = ''

    glue_job('rds_to_s3_ingestion', 'us-east-1')