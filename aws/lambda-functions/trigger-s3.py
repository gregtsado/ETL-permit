import os
import json
import boto3
import snowflake.connector

from cryptography.hazmat.primitives import serialization


def lambda_handler(event, context):

    # Step 1: Retrieve credentials from Secrets Manager
    client = boto3.client(
        "secretsmanager",
        region_name="eu-west-1"
    )

    response = client.get_secret_value(
        SecretId=os.environ["SNOWFLAKE_SECRET_ID"]
    )

    secret = json.loads(response["SecretString"])

    # Step 2: Load the encrypted PEM private key
    private_key = serialization.load_pem_private_key(
        secret["private_key"].encode("utf-8"),
        password=secret["private_key_password"].encode("utf-8")
    )

    # Step 3: Convert the key to DER format
    private_key_der = private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption()
    )

    # Step 4: Connect to Snowflake
    conn = snowflake.connector.connect(
        account=secret["account"],
        user=secret["user"],
        private_key=private_key_der,
        role="GLUE_DEMO_ROLE",
        warehouse="COMPUTE_WH",
        database="PERMIT_DS",
        schema="PERMIT",
        login_timeout=20
    )

    try:
        with conn.cursor() as cursor:

            print("Starting Snowflake dbt project...")

            cursor.execute("""
                EXECUTE DBT PROJECT
                    PERMIT_DS.PERMIT.DBT_PROJECT
                    ARGS = 'build --target dev'
            """)

            result = cursor.fetchall()
            query_id = cursor.sfqid

            print(f"Snowflake query ID: {query_id}")
            print(f"dbt execution response: {result}")

            return {
                "status": "SUBMITTED",
                "project": "DBT_PROJECT",
                "query_id": query_id,
                "result": str(result)
            }

    except Exception as e:
        print(f"Snowflake dbt execution error: {e}")
        raise

    finally:
        conn.close()
