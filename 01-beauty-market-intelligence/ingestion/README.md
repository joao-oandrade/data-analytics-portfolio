:::writing{variant="document" id="81742"}
# Data Ingestion

This directory contains the reusable data ingestion pipeline for the Brazilian Beauty Market Intelligence project.

## Data Source

Comex Stat API — Brazilian international trade statistics.

## Pipeline Responsibilities

- Extract historical import data.
- Validate data quality and historical coverage.
- Prepare source data and ingestion metadata.
- Load data into the BigQuery Raw layer.
- Record execution logs and handle failures.

## Execution

Install the project dependencies and configure Google Cloud authentication before running the pipeline.

```bash
python ingestion/comex_ingestion.py
```

## Current Scope

- Period: 2023–2025
- Product headings: 3303, 3304, 3305 and 3307
- Trade flow: Imports
- Loading strategy: Full refresh (WRITE_TRUNCATE)

## Data Quality

The pipeline validates dataset completeness, null values, duplicate records, historical coverage, product codes and numeric metrics before loading.

The full-refresh strategy requires a complete dataset for the configured historical period.
:::
