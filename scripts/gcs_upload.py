import sys
from pathlib import Path
from google.cloud import storage


project_root = Path(__file__).resolve().parents[1]

if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))


from config import (
    gcp_project_id,
    gcs_bucket_name,
    google_application_credentials,
    raw_data_dir,
    validate_config,
)



files_to_upload = [
    "worldcup_matches.ndjson",
    "worldcup_teams.ndjson",
    "worldcup_standings.ndjson",
]


def create_gcs_client():
    credentials_path = project_root / google_application_credentials

    if not credentials_path.exists():
        raise FileNotFoundError(
            f"Service account file not found: {credentials_path}"
        )

    client = storage.Client.from_service_account_json(
        credentials_path,
        project=gcp_project_id,
    )

    return client


def upload_file(bucket, local_file):
    destination_blob_name = f"raw/{local_file.name}"

    blob = bucket.blob(destination_blob_name)

    blob.upload_from_filename(
        str(local_file),
        content_type="application/x-ndjson",
    )

    print(
        f"Uploaded: {local_file.name} "
        f"-> gs://{gcs_bucket_name}/{destination_blob_name}"
    )


def main():
    print("=" * 60)
    print("WFI Google Cloud Storage Upload")
    print("=" * 60)

    validate_config()

    client = create_gcs_client()

    bucket = client.bucket(gcs_bucket_name)

    print(f"\nGCP Project: {gcp_project_id}")
    print(f"GCS Bucket: {gcs_bucket_name}")

    for filename in files_to_upload:

        local_file = raw_data_dir / filename

        if not local_file.exists():
            raise FileNotFoundError(
                f"Required file not found: {local_file}"
            )

        upload_file(
            bucket=bucket,
            local_file=local_file,
        )

    print("\n" + "=" * 60)
    print("GCS upload completed successfully.")
    print("=" * 60)


if __name__ == "__main__":
    main()