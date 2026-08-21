import os

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
)


BQ_LOCATION = os.environ["bq_location"]
GCP_CONN_ID = "google_cloud_default"

def check_staging_data_quality():
    hook = BigQueryHook(
        gcp_conn_id=GCP_CONN_ID,
        use_legacy_sql=False,
        location=BQ_LOCATION,
    )

    sql = """
        SELECT
            COUNT(*) AS row_count,
            COUNT(DISTINCT match_id) AS unique_matches,
            COUNTIF(match_id IS NULL) AS null_match_ids
        FROM
            `wfi-football-data-pipeline.wfi_staging.stg_matches`
    """

    result = hook.get_first(sql=sql)

    row_count = result[0]
    unique_matches = result[1]
    null_match_ids = result[2]

    minimum_expected_rows = 50

    if row_count < minimum_expected_rows:
        raise ValueError(
            f"Data quality check failed: only {row_count} rows found. "
            f"Expected at least {minimum_expected_rows}."
        )

    if row_count != unique_matches:
        raise ValueError(
            f"Data quality check failed: {row_count} rows but "
            f"only {unique_matches} unique match IDs."
        )

    if null_match_ids > 0:
        raise ValueError(
            f"Data quality check failed: {null_match_ids} rows "
            "have a NULL match_id."
        )

    print("Data quality checks passed.")
    print(f"Rows: {row_count}")
    print(f"Unique matches: {unique_matches}")
    print(f"NULL match IDs: {null_match_ids}")

with DAG(
    dag_id="wfi_football_transform_dag",
    description="Transform WFI football raw data into staging and gold tables",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    template_searchpath="/opt/airflow/sql",
    tags=["WFI", "Football", "Transform"],
) as dag:

    create_staging_matches = BigQueryInsertJobOperator(
        task_id="create_staging_matches",
        configuration={
            "query": {
                "query": "{% include 'staging/stg_matches.sql' %}",
                "useLegacySql": False,
            }
        },
        gcp_conn_id=GCP_CONN_ID,
        location=BQ_LOCATION,
    )

    create_staging_teams = BigQueryInsertJobOperator(
    task_id="create_staging_teams",
    configuration={
        "query": {
            "query": "{% include 'staging/stg_teams.sql' %}",
            "useLegacySql": False,
        }
    },
    gcp_conn_id=GCP_CONN_ID,
    location=BQ_LOCATION,
    )

    create_staging_standings = BigQueryInsertJobOperator(
    task_id="create_staging_standings",
    configuration={
        "query": {
            "query": "{% include 'staging/stg_standings.sql' %}",
            "useLegacySql": False,
        }
    },
    gcp_conn_id=GCP_CONN_ID,
    location=BQ_LOCATION,
    )

    check_staging_data_quality = PythonOperator(
        task_id="check_staging_data_quality",
        python_callable=check_staging_data_quality,
    )

    create_gold_team_statistics = BigQueryInsertJobOperator(
        task_id="create_gold_team_statistics",
        configuration={
            "query": {
                "query": "{% include 'gold/gold_team_stats.sql' %}",
                "useLegacySql": False,
            }
        },
        gcp_conn_id=GCP_CONN_ID,
        location=BQ_LOCATION,
    )

    create_gold_match_results = BigQueryInsertJobOperator(
        task_id="create_gold_match_results",
        configuration={
            "query": {
                "query": "{% include 'gold/gold_match_results.sql' %}",
                "useLegacySql": False,
            }
        },
        gcp_conn_id=GCP_CONN_ID,
        location=BQ_LOCATION,
    )

    create_gold_competition_summary = BigQueryInsertJobOperator(
        task_id="create_gold_competition_summary",
        configuration={
            "query": {
                "query": "{% include 'gold/gold_competition_summary.sql' %}",
                "useLegacySql": False,
            }
        },
        gcp_conn_id=GCP_CONN_ID,
        location=BQ_LOCATION,
    )

    [create_staging_matches, create_staging_teams, create_staging_standings,] >> check_staging_data_quality

    check_staging_data_quality >> [
        create_gold_team_statistics,
        create_gold_competition_summary,
        create_gold_match_results,
    ]