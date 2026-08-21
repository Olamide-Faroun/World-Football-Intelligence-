import json
import sys
from pathlib import Path
import requests


project_root = Path(__file__).resolve().parents[1]

if str(project_root) not in sys.path:
    sys.path.insert(0, str(project_root))


from config import (
    football_api_key,
    raw_data_dir,
    validate_config,
)


base_url = "https://api.football-data.org/v4"

competition_code = "WC"

datasets = {
    "matches": {
        "url": f"{base_url}/competitions/{competition_code}/matches",
        "response_key": "matches",
        "filename": "worldcup_matches.ndjson",
    },

    "teams": {
        "url": f"{base_url}/competitions/{competition_code}/teams",
        "response_key": "teams",
        "filename": "worldcup_teams.ndjson",
    },

    "standings": {
        "url": f"{base_url}/competitions/{competition_code}/standings",
        "response_key": "standings",
        "filename": "worldcup_standings.ndjson",
    },
}

def fetch_data(dataset_name, url, response_key):
    print(f"\nExtracting {dataset_name}...")

    headers = {
        "X-Auth-Token": football_api_key
    }

    response = requests.get(
        url,
        headers=headers,
        timeout=30
    )

    print(f"HTTP status: {response.status_code}")

    if response.status_code == 401:
        raise RuntimeError(
            "401 Unauthorized. Check football_api_key in your .env file."
        )

    if response.status_code == 403:
        raise RuntimeError(
            f"403 Forbidden while requesting {dataset_name}. "
            "Your API plan may not allow access to this resource."
        )

    if response.status_code == 404:
        raise RuntimeError(
            f"404 Not Found while requesting {dataset_name}. "
            f"Endpoint: {url}"
        )

    if response.status_code == 429:
        raise RuntimeError(
            "429 Too Many Requests. Wait before trying again."
        )

    response.raise_for_status()

    payload = response.json()

    if response_key not in payload:
        raise KeyError(
            f"Expected '{response_key}' in the "
            f"{dataset_name} API response."
        )

    records = payload[response_key]

    if not isinstance(records, list):
        raise TypeError(
            f"Expected {dataset_name} data to be a list."
        )

    print(
        f"{dataset_name.capitalize()} records received: "
        f"{len(records)}"
    )

    return records


def save_ndjson(records, output_path):
    with open(
        output_path,
        "w",
        encoding="utf-8"
    ) as file:

        for record in records:
            file.write(
                json.dumps(
                    record,
                    ensure_ascii=False
                )
                + "\n"
            )

    print(f"Saved: {output_path}")



def main():
    print("=" * 60)
    print("WFI Football Data Extraction")
    print("=" * 60)

    validate_config()

    raw_data_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    for dataset_name, settings in datasets.items():

        records = fetch_data(
            dataset_name=dataset_name,
            url=settings["url"],
            response_key=settings["response_key"],
        )

        output_path = (
            raw_data_dir
            / settings["filename"]
        )

        save_ndjson(
            records,
            output_path
        )

    print("\n" + "=" * 60)
    print("Extraction completed successfully.")
    print("=" * 60)


if __name__ == "__main__":
    main()