
import pandas as pd
import requests
from datetime import datetime, timezone
from google.cloud import bigquery

API_URL = "https://api-comexstat.mdic.gov.br/general"

BEAUTY_SH4_CODES = ["3303", "3304", "3305", "3307"]

START_YEAR = 2023
END_YEAR = 2025

PROJECT_ID = "turnkey-brook-515319-e3"
DATASET_ID = "beauty_raw"
TABLE_NAME = "comex_imports"
LOCATION = "southamerica-east1"

TABLE_ID = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_NAME}"


def extract_comex_data(year):

    payload = {
        "flow": "import",
        "monthDetail": True,
        "period": {
            "from": f"{year}-01",
            "to": f"{year}-12"
        },
        "filters": [
            {
                "filter": "heading",
                "values": BEAUTY_SH4_CODES
            }
        ],
        "details": ["ncm", "country"],
        "metrics": ["metricFOB", "metricKG"]
    }

    response = requests.post(
        API_URL,
        params={"language": "en"},
        json=payload,
        timeout=120
    )

    response.raise_for_status()

    data = response.json()

    if data.get("success") is False:
        raise ValueError(data.get("message"))

    records = data["data"]["list"]

    df = pd.DataFrame(records)

    if df.empty:
        raise ValueError(f"No data returned for {year}")

    return df


def extract_history(start_year, end_year):

    all_data = []

    for year in range(start_year, end_year + 1):

        print(f"Extracting year: {year}")

        df_year = extract_comex_data(year)

        all_data.append(df_year)

        print(f"Rows extracted: {len(df_year)}")

    df_history = pd.concat(
        all_data,
        ignore_index=True
    )

    return df_history


def validate_data(df, start_year, end_year):

    expected_years = {
        str(year)
        for year in range(start_year, end_year + 1)
    }

    expected_months = {
        f"{month:02d}"
        for month in range(1, 13)
    }

    key_columns = [
        "year",
        "monthNumber",
        "coNcm",
        "country"
    ]

    if df.empty:
        raise ValueError("Empty dataset")

    if df.isna().sum().sum() > 0:
        raise ValueError("Null values detected")

    if df.duplicated(subset=key_columns).sum() > 0:
        raise ValueError("Duplicate records detected")

    if set(df["year"].astype(str)) != expected_years:
        raise ValueError("Missing or unexpected years")

    for year, group in df.groupby("year"):

        if set(group["monthNumber"].astype(str)) != expected_months:
            raise ValueError(f"Invalid months for {year}")

    if not df["coNcm"].str.fullmatch(r"\d{8}").all():
        raise ValueError("Invalid NCM codes")

    if not df["coNcm"].str[:4].isin(BEAUTY_SH4_CODES).all():
        raise ValueError("Unexpected product categories")

    for column in ["metricFOB", "metricKG"]:

        values = pd.to_numeric(df[column], errors="coerce")

        if values.isna().any() or (values < 0).any():
            raise ValueError(f"Invalid values in {column}")

    print("Data quality: PASSED")

def prepare_raw_data(df):

    source_columns = [
        "coNcm",
        "year",
        "monthNumber",
        "ncm",
        "country",
        "metricFOB",
        "metricKG"
    ]

    df_raw = df[source_columns].copy()

    df_raw[source_columns] = (
        df_raw[source_columns].astype("string")
    )

    df_raw["ingested_at"] = datetime.now(timezone.utc)
    df_raw["source"] = "Comex Stat API"
    df_raw["flow"] = "import"

    return df_raw

def load_bigquery(df):

    client = bigquery.Client(
        project=PROJECT_ID,
        location=LOCATION
    )

    schema = [
        bigquery.SchemaField("coNcm", "STRING"),
        bigquery.SchemaField("year", "STRING"),
        bigquery.SchemaField("monthNumber", "STRING"),
        bigquery.SchemaField("ncm", "STRING"),
        bigquery.SchemaField("country", "STRING"),
        bigquery.SchemaField("metricFOB", "STRING"),
        bigquery.SchemaField("metricKG", "STRING"),
        bigquery.SchemaField("ingested_at", "TIMESTAMP"),
        bigquery.SchemaField("source", "STRING"),
        bigquery.SchemaField("flow", "STRING")
    ]

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
    )

    load_job = client.load_table_from_dataframe(
        df,
        TABLE_ID,
        job_config=job_config,
        location=LOCATION
    )

    load_job.result()

    table = client.get_table(TABLE_ID)

    if table.num_rows != len(df):
        raise ValueError("Row count mismatch")

    print(f"Rows loaded: {table.num_rows}")

    return table.num_rows

import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

def main():

    start_time = datetime.now(timezone.utc)

    logger.info("Pipeline started")

    try:

        logger.info("Extracting historical data")

        df_history = extract_history(
            START_YEAR,
            END_YEAR
        )

        logger.info("Validating data")

        validate_data(
            df_history,
            START_YEAR,
            END_YEAR
        )

        logger.info("Preparing raw data")

        df_raw = prepare_raw_data(df_history)

        logger.info("Loading data into BigQuery")

        total_rows = load_bigquery(df_raw)

        duration = (
            datetime.now(timezone.utc) - start_time
        ).total_seconds()

        logger.info(f"Total rows loaded: {total_rows}")

        logger.info(f"Execution time: {duration:.2f} seconds")

        logger.info("Pipeline completed successfully")

    except Exception:

        logger.exception("Pipeline failed")

        raise

if __name__ == "__main__":
    main()
