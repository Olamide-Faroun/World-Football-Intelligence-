# World Football Intelligence (WFI)
WFI is a sports analytics project designed to replace a manual process of downloading, cleaning and preparing football data with an automated ELT pipeline. World Cup matches, teams, and standings data are extracted from the football-data.org API, stored as NDJSON files, uploaded to Google Cloud Storage (GCS) and loaded into BigQuery. Apache Airflow orchestrates the workflow, while SQL transformations move the data through raw, staging and gold layers to produce analysis-ready datasets.

## Objective
- Automate the extraction of World Cup data from multiple API endpoints.
- Store raw source data in Google Cloud Storage and BigQuery.
- Structure the warehouse using raw, staging and gold layers.
- Transform and validate the data before producing analytical tables.
- Orchestrate the pipeline with Apache Airflow running in Docker.

## Architecture
```
football-data.org API
        ↓
      Python
        ↓
Google Cloud Storage
        ↓
     BigQuery
        ↓
Raw → Staging → Gold
        ↓
Analytics / Reporting

```

## Orchestration
Apache Airflow manages the pipeline through an ingestion DAG and a transformation DAG. The ingestion workflow extracts and loads the data into BigQuery, then triggers the transformation workflow, which builds the staging tables, performs a data-quality check and creates the final gold tables.

**Ingestion DAG**

![Airflow Ingestion DAG](images/wfi_ingestion_dag.png)

**Transformation DAG**

![Airflow Transformation DAG](images/wfi_transform_dag.png)


## Tech Stack
- Python 
- football-data.org API 
- Apache Airflow
- Docker
- Google Cloud Storage
- Google BigQuery
- SQL

## Pipeline Layers
### Raw
The raw layer preserves the source data before any analytical transformations are applied.
- `raw_matches`
- `raw_teams`
- `raw_standings`
### Staging
The staging layer cleans and restructures the raw data in preparation for analysis.
- `stg_matches`
- `stg_teams`
- `stg_standings`
### Gold
The gold layer contains the final analysis-ready datasets.
- `gold_team_statistics` 
- `gold_competition_summary`
- `gold_match_results`

## Project Structure
```
WFI_Football_Data_Pipeline/
│
├── dags/
│   ├── wfi_ingestion_dag.py
│   └── wfi_transform_dag.py
│
├── data/
│   └── raw/
│       ├── worldcup_matches.ndjson
│       ├── worldcup_standings.ndjson
│       └── worldcup_teams.ndjson
│
├── images/
│   ├── wfi_ingestion_dag.png
│   └── wfi_transform_dag.png
│
├── scripts/
│   ├── extract_football_data.py
│   └── gcs_upload.py
│
├── sql/
│   ├── staging/
│   │   ├── stg_matches.sql
│   │   ├── stg_standings.sql
│   │   └── stg_teams.sql
│   │
│   └── gold/
│       ├── gold_competition_summary.sql
│       ├── gold_match_results.sql
│       └── gold_team_stats.sql
│
├── .gitignore
├── config.py
├── docker-compose.yml
├── requirement.txt
└── README.md
```

## Project Outcome
The completed project delivers an end-to-end ELT pipeline that moves World Cup data through cloud storage and a layered BigQuery warehouse into clean, analysis-ready datasets. Airflow automates the workflow and validates the staging data before the final analytical tables are created, reducing the manual work required to prepare the data for reporting and analysis.