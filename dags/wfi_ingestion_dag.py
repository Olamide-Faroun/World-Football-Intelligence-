import os
from datetime import timedelta
import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from airflow.providers.google.cloud.sensors.gcs import (
    GCSObjectExistenceSensor,
)

from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)

from scripts.extract_football_data import main as extract_football_data
from scripts.gcs_upload import main as upload_to_gcs


project_id = os.environ["gcp_project_id"]
bucket_name = os.environ["gcs_bucket_name"]
bq_location = os.environ["bq_location"]

raw_dataset = "wfi_raw"

GCP_CONN_ID = "google_cloud_default"


default_args = {
    "owner": "wfi-data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="wfi_football_ingestion_dag",
    description=(
        "Extract World Cup data, upload to GCS, "
        "and load the BigQuery raw layer"
    ),
    default_args=default_args,
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["WFI", "Football", "Ingestion"],
) as dag:

    extract_data = PythonOperator(
        task_id="extract_football_data",
        python_callable=extract_football_data,
    )

    upload_data = PythonOperator(
        task_id="upload_to_gcs",
        python_callable=upload_to_gcs,
    )

    sense_matches = GCSObjectExistenceSensor(
        task_id="sense_worldcup_matches",
        bucket=bucket_name,
        object="raw/worldcup_matches.ndjson",
        google_cloud_conn_id=GCP_CONN_ID,
        poke_interval=10,
        timeout=120,
        mode="reschedule",
    )

    sense_teams = GCSObjectExistenceSensor(
        task_id="sense_worldcup_teams",
        bucket=bucket_name,
        object="raw/worldcup_teams.ndjson",
        google_cloud_conn_id=GCP_CONN_ID,
        poke_interval=10,
        timeout=120,
        mode="reschedule",
    )

    sense_standings = GCSObjectExistenceSensor(
        task_id="sense_worldcup_standings",
        bucket=bucket_name,
        object="raw/worldcup_standings.ndjson",
        google_cloud_conn_id=GCP_CONN_ID,
        poke_interval=10,
        timeout=120,
        mode="reschedule",
    )


    load_raw_matches = GCSToBigQueryOperator(
        task_id="load_raw_matches",
        bucket=bucket_name,
        source_objects=[
            "raw/worldcup_matches.ndjson"
        ],
        destination_project_dataset_table=(
            f"{project_id}.{raw_dataset}.raw_matches"
        ),
        source_format="NEWLINE_DELIMITED_JSON",
        autodetect=True,
        create_disposition="CREATE_IF_NEEDED",
        write_disposition="WRITE_TRUNCATE",
        gcp_conn_id=GCP_CONN_ID,
        location=bq_location,
    )

    load_raw_teams = GCSToBigQueryOperator(
        task_id="load_raw_teams",
        bucket=bucket_name,
        source_objects=[
            "raw/worldcup_teams.ndjson"
        ],
        destination_project_dataset_table=(
            f"{project_id}.{raw_dataset}.raw_teams"
        ),
        source_format="NEWLINE_DELIMITED_JSON",
        autodetect=True,
        create_disposition="CREATE_IF_NEEDED",
        write_disposition="WRITE_TRUNCATE",
        gcp_conn_id=GCP_CONN_ID,
        location=bq_location,
    )

    load_raw_standings = GCSToBigQueryOperator(
        task_id="load_raw_standings",
        bucket=bucket_name,
        source_objects=[
            "raw/worldcup_standings.ndjson"
        ],
        destination_project_dataset_table=(
            f"{project_id}.{raw_dataset}.raw_standings"
        ),
        source_format="NEWLINE_DELIMITED_JSON",
        autodetect=True,
        create_disposition="CREATE_IF_NEEDED",
        write_disposition="WRITE_TRUNCATE",
        gcp_conn_id=GCP_CONN_ID,
        location=bq_location,
    )



    trigger_transform = TriggerDagRunOperator(
        task_id="trigger_transform_dag",
        trigger_dag_id="wfi_football_transform_dag",
        wait_for_completion=False,
    )


    extract_data >> upload_data

    upload_data >> [
        sense_matches,
        sense_teams,
        sense_standings,
    ]

    sense_matches >> load_raw_matches
    sense_teams >> load_raw_teams
    sense_standings >> load_raw_standings

    [
        load_raw_matches,
        load_raw_teams,
        load_raw_standings,
    ] >> trigger_transform