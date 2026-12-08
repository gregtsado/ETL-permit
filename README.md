# Automated Permit Statistics Data Pipeline

An event-driven data engineering project that ingests annual permit statistics by nationality from Amazon S3, cleans them using AWS Glue (PySpark), stores them in Snowflake, and transforms and tests them using dbt.

> **Project status:** The S3 → EventBridge → Lambda → Glue → Snowflake ingestion flow and dbt transformation workflow have been demonstrated. A fully idempotent landing-table write strategy and end-to-end automated dbt execution are **proposed improvements**, not confirmed as deployed.

## Architecture

```mermaid
flowchart TD
    A[Annual CSV uploaded to Amazon S3] --> B[Amazon EventBridge: Object Created]
    B --> C[AWS Lambda: start Glue job]
    C --> D[AWS Glue / PySpark: validate and clean]
    D --> E[(Snowflake: PERMIT_SECTOR_LANDING)]
    E --> F[dbt staging: PERMIT_SECTOR_STG]
    F --> G[(dbt final model: INIT_PERMIT)]
    F --> H[dbt data quality tests]
    G --> I[Analytics and reporting]
```

**Current behavior:** An S3 object-created event triggers Lambda to start Glue with a `--SOURCE_PATH` argument. Each uploaded file generates its own event and may initiate a separate Glue run. Glue writes to the landing table; dbt cleans/deduplicates downstream. The current landing write is append-based and is **not idempotent**.

## Technology stack

| Layer | Technology | Purpose |
| --- | --- | --- |
| Storage | Amazon S3 | Annual source CSV files |
| Event routing | Amazon EventBridge | Detect new S3 objects |
| Orchestration | AWS Lambda (Python/boto3) | Start AWS Glue job |
| ETL | AWS Glue, Apache Spark / PySpark | Schema checks, data cleaning, metadata |
| Warehouse | Snowflake | Landing and analytical datasets |
| Transformation | dbt | SQL models, deduplication, testing |
| Observability | CloudWatch, Glue job runs, dbt logs | Troubleshooting |

## Source data

Files follow this naming convention:

```text
permits-by-nationality-2023.csv
permits-by-nationality-2024.csv
permits-by-nationality-2025.csv
```

Expected business columns:

- `NATIONALITY`: country/nationality grouping
- `ISSUED`: permits issued (mapped to `ACCEPT` in Snowflake)
- `REFUSED`: permits refused
- `WITHDRAWN`: optional source column in some years; currently ignored in the analytical selection

Source-file differences handled by the pipeline include `Nationality (group)` versus `Nationality`, thousands separators such as `13,566`, blank numeric fields, a `Grand Total` row, and year-specific header differences. **The 2023 source was manually corrected to begin with the actual header row**; the Glue reader should not skip that header again.

## Data model

### `PERMIT_DS.PERMIT.PERMIT_SECTOR_LANDING`

Snowflake landing table populated by Glue. The working schema is:

| Column | Meaning |
| --- | --- |
| `NATIONALITY` | Nationality/category |
| `ACCEPT` | Issued permit count |
| `REFUSED` | Refused permit count |
| `YEAR` | Reporting year parsed from filename |
| `LOAD_ID` | UUID for the ingestion run |
| `SOURCE_FILE` | Original CSV filename |
| `LOADED_AT` | Ingestion timestamp |

### `PERMIT_DS.PERMIT.PERMIT_SECTOR_STG`

The current dbt staging model, `stg_permit_nationality.sql`, uses the alias `PERMIT_SECTOR_STG`. It has been configured as a **view** to avoid an unnecessary physical copy. It:

1. Filters blank/null nationality and invalid header/grand-total rows.
2. Converts nullable permit counts to zero under the current reporting rule.
3. Deduplicates on `(YEAR, UPPER(TRIM(NATIONALITY)))` using `ROW_NUMBER()`.
4. Prefers the latest `LOADED_AT` record and retains ingestion metadata.

> **Data-quality caveat:** A blank numeric value is not inherently equivalent to zero. The `COALESCE(..., 0)` rule should be reviewed against the source-data definition before using results for official reporting.

### `INIT_PERMIT`

A downstream dbt incremental reporting model discussed and developed in this project. Its uniqueness logic is based on `YEAR` and `NATIONALITY`. Check the deployed model SQL and current dbt configuration for its exact materialization and update behavior.

## Glue transformation logic

The ETL job `sw-etl` is started with a source path:

```python
args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH"])
source_path = args["SOURCE_PATH"]
```

The year is extracted from the validated filename:

```python
filename = os.path.basename(source_path)
match = re.fullmatch(r"permits-by-nationality-(\d{4})\.csv", filename)
if not match:
    raise ValueError(f"Invalid CSV filename: {filename}")
reporting_year = int(match.group(1))
```

Read CSV fields as strings so commas are not lost during an early numeric cast:

```python
df = (
    spark.read.option("header", "true")
    .option("inferSchema", "false")
    .option("quote", '"')
    .option("mode", "FAILFAST")
    .csv(source_path)
)
```

Standardize column names and normalize the 2023 variation:

```python
df = df.toDF(*[
    c.replace("\ufeff", "").strip().upper().replace(" ", "_")
    for c in df.columns
])
if "NATIONALITY_(GROUP)" in df.columns:
    df = df.withColumnRenamed("NATIONALITY_(GROUP)", "NATIONALITY")
```

**Critical numeric fix:** Remove commas *before* casting to integer:

```python
for column_name in ["ISSUED", "REFUSED"]:
    df = df.withColumn(
        column_name,
        regexp_replace(trim(col(column_name)), ",", "").cast("integer")
    )

df = df.withColumnRenamed("ISSUED", "ACCEPT")
```

The job then adds `YEAR`, `LOAD_ID`, `SOURCE_FILE`, and `LOADED_AT`, removes within-file duplicates, converts to a Glue `DynamicFrame`, and loads Snowflake.

**Important:** `df.dropDuplicates(["YEAR", "NATIONALITY"])` only deduplicates the current DataFrame. It cannot remove rows from previous Glue runs already stored in Snowflake. If duplicate rows have conflicting values, `dropDuplicates` does not guarantee which one is retained.

## dbt staging model (reference)

```sql
{{ config(materialized='view', alias='PERMIT_SECTOR_STG') }}

WITH cleaned AS (
    SELECT
        TRIM(NATIONALITY) AS NATIONALITY,
        YEAR,
        COALESCE(ACCEPT, 0) AS ACCEPT,
        COALESCE(REFUSED, 0) AS REFUSED,
        LOAD_ID,
        SOURCE_FILE,
        LOADED_AT
    FROM {{ source('permit', 'PERMIT_SECTOR_LANDING') }}
    WHERE NATIONALITY IS NOT NULL
      AND TRIM(NATIONALITY) <> ''
      AND YEAR IS NOT NULL
      AND LOWER(TRIM(NATIONALITY)) <> 'grand total'
      AND LOWER(TRIM(NATIONALITY)) NOT LIKE 'nationality%'
),

deduplicated AS (
    SELECT *
    FROM cleaned
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY YEAR, UPPER(TRIM(NATIONALITY))
        ORDER BY LOADED_AT DESC NULLS LAST,
                 LOAD_ID DESC NULLS LAST
    ) = 1
)

SELECT NATIONALITY, YEAR, ACCEPT, REFUSED,
       LOAD_ID, SOURCE_FILE, LOADED_AT
FROM deduplicated
```

This is a **reference version** of the staging model. Keep the Git repository's actual SQL in sync with what is deployed.

## Validation and observed results

The pipeline's corrected, deduplicated staging results were verified against the annual CSV totals:

| Reporting year | Issued / accepted | Refused |
| --- | ---: | ---: |
| 2023 | 30,981 | 1,575 |
| 2024 | 39,390 | 2,456 |
| 2025 | 31,044 | 3,432 |

Run the following Snowflake reconciliation query:

```sql
SELECT YEAR,
       COUNT(*) AS TOTAL_RECORDS,
       COUNT(DISTINCT UPPER(TRIM(NATIONALITY))) AS UNIQUE_NATIONALITIES,
       SUM(ACCEPT) AS TOTAL_ACCEPTED,
       SUM(REFUSED) AS TOTAL_REFUSED
FROM PERMIT_DS.PERMIT.PERMIT_SECTOR_STG
GROUP BY YEAR
ORDER BY YEAR;
```

Check for duplicate business keys:

```sql
SELECT YEAR, UPPER(TRIM(NATIONALITY)) AS NATIONALITY, COUNT(*) AS N
FROM PERMIT_DS.PERMIT.PERMIT_SECTOR_STG
GROUP BY YEAR, UPPER(TRIM(NATIONALITY))
HAVING COUNT(*) > 1;
```

Expected duplicate-query result: zero rows.

## Running and monitoring

1. Upload a correctly formatted annual CSV to the configured S3 source prefix.
2. Confirm EventBridge invokes the trigger Lambda.
3. Check Glue job `sw-etl` in AWS Glue **Runs**.
4. Review CloudWatch output logs, typically `/aws-glue/jobs/output`, for debug prints and DataFrame previews.
5. Verify the landing table load and its totals.
6. Run the dbt models/tests using the configured Snowflake dbt environment. Example CLI commands, if using dbt Core:

```bash
dbt build --select stg_permit_nationality+
```

7. Reconcile staging and final-model results against the source CSVs.

**Operational note:** Uploading two files creates two S3 events and can start two Glue runs. A job configured with a concurrency limit of one may reject overlapping runs. Upload sequentially until a deliberate batch trigger or concurrency policy is implemented.

## Troubleshooting lessons

| Symptom | Cause / check |
| --- | --- |
| `YEAR` cannot be resolved | Add `YEAR` before calling `dropDuplicates(["YEAR", "NATIONALITY"])` |
| Required columns missing | Inspect `df.columns`; verify the correct CSV row is treated as header and remove BOM characters |
| Large counts become `NULL` | Remove commas from numeric strings before casting; avoid earlier integer casts |
| 2023 totals double in landing | File was ingested twice; current landing write appends |
| Landing totals correct, staging totals stale | Check whether querying the old `STG_PERMIT_NATIONALITY` object instead of aliased `PERMIT_SECTOR_STG`; rebuild the deployed dbt model |
| `invalid identifier YEAR` on old view | The older view lacked `YEAR`; query the correct model alias |
| Second upload fails | Inspect Glue run error and concurrent-run settings |
| dbt not-null tests fail | Inspect source nulls and decide whether missing counts mean zero; don't conceal ingestion errors |

## Planned improvement: idempotent landing loads

**Not implemented/verified yet.** The current direct Glue append can create duplicate landing rows. Two options were evaluated:

- **Append + dbt deduplication:** simplest operationally; landing retains duplicate ingestion history, while staging provides unique reporting records.
- **Atomic replace-by-year:** preferred candidate if every annual CSV is a *complete* snapshot. Stage and validate a replacement year's rows, then replace that year's landing data transactionally. This avoids persistent duplicate accumulation, but requires a safe temporary load area and controlled execution. Deleting a year before the replacement load succeeds is unsafe.

A staging-plus-`MERGE` design was also considered, but it introduces another working table and requires cleanup, batch coordination, and concurrency controls. It should not be described as implemented until its Glue/Snowflake orchestration has been tested.

For a reliable production implementation, consider retries, file identity/version tracking, late-arriving corrections, row-count checks, and recovery from S3 source files.

## Suggested repository structure

```text
permit-statistics-pipeline/
├── README.md
├── glue/
│   └── sw_etl.py
├── lambda/
│   └── trigger_glue.py
├── dbt_project/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── staging/
│   │   │   ├── source.yml
│   │   │   └── stg_permit_nationality.sql
│   │   ├── marts/
│   │   │   └── init_permit.sql
│   │   └── schema.yml
│   └── packages.yml
├── sql/
│   └── validation_queries.sql
└── .gitignore
```

This tree is a **suggested layout**, not a claim that every file is already present.

## Security and cost considerations

- Use IAM roles with least privilege for S3, Glue, Lambda, and Secrets Manager.
- Store Snowflake connection secrets securely; do not commit credentials or RSA private keys.
- Restrict Snowflake privileges to required schemas, tables, and execution actions.
- Keep CSV source files in S3 for reproducible recovery.
- Monitor Glue job duration, failures, and Snowflake warehouse usage.
- Use a dbt view for lightweight staging transformations when a physical copy is unnecessary.

## Future enhancements

- Implement and test idempotent landing loads.
- Support deliberate multi-file batch ingestion without duplicate triggers.
- Automate dbt builds after successful Glue loads.
- Add source-to-target reconciliation tests for each reporting year.
- Add controlled backfills, alerts, and failure recovery.
- Document infrastructure provisioning and deployment steps.

## Project scope

This project demonstrates event-driven ingestion, PySpark data cleaning, Snowflake warehousing, dbt transformations, business-key deduplication, metadata capture, and data-quality validation using real-world annual CSV irregularities.
