
import boto3
import urllib.parse
import json

glue = boto3.client("glue")

def lambda_handler(event, context):

    print("Received event:", json.dumps(event))

    detail = event["detail"]

    bucket = detail["bucket"]["name"]

    key = urllib.parse.unquote_plus(
        detail["object"]["key"]
    )

    if not key.startswith("incoming/") or not key.lower().endswith(".csv"):
        print(f"Skipping file: {key}")
        return {"status": "SKIPPED"}

    source_path = f"s3://{bucket}/{key}"

    print(f"New file detected: {source_path}")

    try:
        
        response = glue.start_job_run(
            JobName="sw-etl",
            Arguments={
                "--SOURCE_PATH": source_path
            }
        )

        job_run_id = response["JobRunId"]

        print(f"Glue job successfully started: {job_run_id}")

        return {
            "status": "STARTED",
            "job_run_id": job_run_id,
            "source_path": source_path
        }

    except Exception as e:
        print(f"Failed to start Glue job: {str(e)}")
        raise
