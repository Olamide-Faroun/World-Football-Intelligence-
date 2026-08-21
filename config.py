import os
from pathlib import Path
from dotenv import load_dotenv

base_dir = Path(__file__).resolve().parent

load_dotenv(base_dir / ".env")

football_api_key = os.getenv("football_api_key")
gcp_project_id = os.getenv("gcp_project_id")
gcs_bucket_name = os.getenv("gcs_bucket_name")
google_application_credentials = os.getenv("GOOGLE_APPLICATION_CREDENTIALS")

raw_data_dir = base_dir / "data" / "raw"

def validate_config():
    """
    Check that all required enviromment variables are available.
    """

    required_variables = {
        "football_api_key": football_api_key,
        "gcp_project_id": gcp_project_id,
        "gcs_bucket_name": gcs_bucket_name,
        "google_application_credentials": google_application_credentials,
    }

    missing_variables = [
        name
        for name, value in required_variables.items()
        if not value
    ]

    if missing_variables:
        raise ValueError(
            "Missing required environment variables: " + ",".join(missing_variables)
        )