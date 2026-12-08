import sys
import os
import re
import uuid
from datetime import datetime, timezone
from urllib.parse import urlparse
from aws.glue.helpers import (
    normalize_column,
    get_s3_metadata,
    already_loaded,
    parse_count,
)

import boto3

from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    trim,
    lower,
    lit,
    regexp_replace,
    sum as spark_sum,
)

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from awsglue.dynamicframe import DynamicFrame


# ------------------------------------
# Configuration
# ------------------------------------

# What to do when ISSUED or REFUSED is blank for a nationality row:
#   "fail" -> stop the job (safest; nothing loads)
#   "zero" -> treat blank as 0
# The source files leave a cell empty when the count is zero
# (e.g. "No Country Entered" has no Issued value), so default to "zero".
BLANK_COUNT_POLICY = "zero"

# Fail the job if the file's "Grand total" row does not match the loaded sums.
# If the file has no Grand total row, a warning is printed instead.
STRICT_RECONCILIATION = True

# Skip the load when a file with the same S3 ETag is already in landing.
# This only saves work: dbt still deduplicates, so a failed check just loads.
# Set to False to force a reload of an unchanged file.
SKIP_ALREADY_LOADED = True

# Print sample rows to the logs (turn off if the data becomes sensitive).
DEBUG_SHOW = True

# How many leading lines to scan when looking for the real CSV header.
MAX_PREAMBLE_LINES = 25

# Final column order. Must match the PERMIT_SECTOR_LANDING table.
# The last two columns are new; add them once with:
#   ALTER TABLE PERMIT_DS.PERMIT.PERMIT_SECTOR_LANDING ADD COLUMN SOURCE_ETAG STRING;
#   ALTER TABLE PERMIT_DS.PERMIT.PERMIT_SECTOR_LANDING ADD COLUMN SOURCE_LAST_MODIFIED TIMESTAMP_NTZ;
FINAL_COLUMNS = [
    "NATIONALITY",
    "ACCEPT",
    "REFUSED",
    "YEAR",
    "LOAD_ID",
    "SOURCE_FILE",
    "LOADED_AT",
    "SOURCE_ETAG",
    "SOURCE_LAST_MODIFIED",
]

# ------------------------------------
# 1. Initialize Glue
# ------------------------------------

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "SOURCE_PATH"]
)

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# ------------------------------------
# 2. Source path and metadata
# ------------------------------------

source_path = args["SOURCE_PATH"]
filename = os.path.basename(source_path)

match = re.fullmatch(
    r"permits-by-nationality-(\d{4})\.csv",
    filename
)

if not match:
    raise ValueError(
        f"Invalid CSV filename: {filename}"
    )

reporting_year = int(match.group(1))
load_id = str(uuid.uuid4())
loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)

source_etag, source_last_modified = get_s3_metadata(source_path)
if source_last_modified is not None:
    source_last_modified = source_last_modified.astimezone(
        timezone.utc
    ).replace(tzinfo=None)

print(f"Processing: {source_path}")
print(f"Reporting year: {reporting_year}")
print(f"Load ID: {load_id}")
print(f"Source ETag: {source_etag}")

if SKIP_ALREADY_LOADED and already_loaded(source_etag, filename):
    print(
        f"{filename} (ETag {source_etag}) is already in landing; "
        "nothing to load."
    )
    job.commit()
    sys.exit(0)


# ------------------------------------
# 3. Read CSV from S3
# ------------------------------------

# Some files have preamble rows above the real header (e.g. a year row).
# Find the header by content instead of special-casing a year.
# This reads line by line, so it is intended for small, single-file
# datasets without line breaks inside quoted fields.

raw_lines = spark.sparkContext.textFile(source_path)
head_lines = raw_lines.take(MAX_PREAMBLE_LINES)
header_index = find_header_index(head_lines)

print(f"Header found on line {header_index + 1}")

reader = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .option("quote", '"')
    .option("mode", "FAILFAST")
)

if header_index == 0:
    df = reader.csv(source_path)
else:
    csv_lines = (
        raw_lines
        .zipWithIndex()
        .filter(lambda x: x[1] >= header_index)
        .map(lambda x: x[0])
    )
    df = reader.csv(csv_lines)

print("SOURCE FILE:", filename)
print("RAW COLUMN NAMES:", [ascii(c) for c in df.columns])


# ------------------------------------
# 4. Standardize column names
# ------------------------------------

df = df.toDF(*[normalize_column(c) for c in df.columns])


# ------------------------------------
# 5. Validate CSV structure
# ------------------------------------

required = {"NATIONALITY", "ISSUED", "REFUSED"}
allowed = required | {"WITHDRAWN"}

missing = required - set(df.columns)
unexpected = set(df.columns) - allowed

if missing:
    raise ValueError(
        f"Missing required columns: {missing}; "
        f"found: {[ascii(c) for c in df.columns]}"
    )

if unexpected:
    raise ValueError(f"Unexpected CSV columns: {unexpected}")


# ------------------------------------
# 6. Select relevant columns
# ------------------------------------

# WITHDRAWN is allowed in the file but intentionally not loaded.
df = df.select("NATIONALITY", "ISSUED", "REFUSED")


# ------------------------------------
# 7. Clean nationality
# ------------------------------------

df = df.withColumn("NATIONALITY", trim(col("NATIONALITY")))

df = df.filter(
    col("NATIONALITY").isNotNull()
    & (col("NATIONALITY") != "")
    # repeated header rows, e.g. "Nationality" or "Nationality (Group)"
    & (~lower(col("NATIONALITY")).rlike(
        r"^nationality(\s*\(group\))?$"
    ))
)


# ------------------------------------
# 8. Clean numeric values
# ------------------------------------

for column_name in ["ISSUED", "REFUSED"]:
    df = parse_count(df, column_name)


# ------------------------------------
# 9. Separate the Grand total row (used for reconciliation)
# ------------------------------------

is_grand_total = lower(col("NATIONALITY")) == "grand total"

grand_total_rows = df.filter(is_grand_total).collect()
df = df.filter(~is_grand_total)

if len(grand_total_rows) > 1:
    raise ValueError("More than one Grand total row found")

grand_total = grand_total_rows[0] if grand_total_rows else None


# ------------------------------------
# 10. Handle blank counts
# ------------------------------------

blank_counts = df.filter(
    col("ISSUED").isNull() | col("REFUSED").isNull()
)

if BLANK_COUNT_POLICY == "fail":
    if blank_counts.limit(1).count() > 0:
        blank_counts.show(10, truncate=False)
        raise ValueError("Blank ISSUED or REFUSED values found")
elif BLANK_COUNT_POLICY == "zero":
    df = df.fillna(0, subset=["ISSUED", "REFUSED"])
else:
    raise ValueError(
        f"Unknown BLANK_COUNT_POLICY: {BLANK_COUNT_POLICY}"
    )


# ------------------------------------
# 11. Rename and add year
# ------------------------------------

df = df.withColumnRenamed("ISSUED", "ACCEPT")
df = df.withColumn("YEAR", lit(reporting_year))


# ------------------------------------
# 12. Remove exact duplicates, fail on conflicting ones
# ------------------------------------

key_columns = ["YEAR", "NATIONALITY"]

# Rows that repeat exactly are safe to collapse.
df = df.dropDuplicates(key_columns + ["ACCEPT", "REFUSED"])

# If a key still appears more than once, the numbers disagree.
conflicts = (
    df.groupBy(*key_columns)
    .count()
    .filter(col("count") > 1)
)

if conflicts.limit(1).count() > 0:
    conflicts.show(10, truncate=False)
    raise ValueError(
        "Conflicting duplicate rows for the same YEAR + NATIONALITY"
    )


# ------------------------------------
# 13. Add metadata
# ------------------------------------

df = (
    df
    .withColumn("LOAD_ID", lit(load_id))
    .withColumn("SOURCE_FILE", lit(filename))
    .withColumn("LOADED_AT", lit(loaded_at).cast("timestamp"))
    .withColumn("SOURCE_ETAG", lit(source_etag).cast("string"))
    .withColumn(
        "SOURCE_LAST_MODIFIED",
        lit(source_last_modified).cast("timestamp")
    )
    .select(*FINAL_COLUMNS)
)

# Cache so validation and the Snowflake write use the same
# computed data instead of re-reading and re-parsing the CSV.
df = df.cache()


# ------------------------------------
# 14. Validate before loading
# ------------------------------------

record_count = df.count()

if record_count == 0:
    raise ValueError(f"No valid records found in {filename}")

totals = df.agg(
    spark_sum("ACCEPT").alias("TOTAL_ACCEPT"),
    spark_sum("REFUSED").alias("TOTAL_REFUSED"),
).collect()[0]

total_accept = totals["TOTAL_ACCEPT"]
total_refused = totals["TOTAL_REFUSED"]

print(f"Records to load: {record_count}")
print(f"Sum ACCEPT: {total_accept}, sum REFUSED: {total_refused}")

if grand_total is None:
    print("WARNING: no Grand total row found; skipping reconciliation")
else:
    mismatches = []

    if (
        grand_total["ISSUED"] is not None
        and grand_total["ISSUED"] != total_accept
    ):
        mismatches.append(
            f"ACCEPT: file total {grand_total['ISSUED']} "
            f"vs loaded sum {total_accept}"
        )

    if (
        grand_total["REFUSED"] is not None
        and grand_total["REFUSED"] != total_refused
    ):
        mismatches.append(
            f"REFUSED: file total {grand_total['REFUSED']} "
            f"vs loaded sum {total_refused}"
        )

    if mismatches:
        message = "Grand total mismatch: " + "; ".join(mismatches)
        if STRICT_RECONCILIATION:
            raise ValueError(message)
        print(f"WARNING: {message}")
    else:
        print("Reconciliation OK: sums match the Grand total row")

df.printSchema()

if DEBUG_SHOW:
    df.show(10, truncate=False)


# ------------------------------------
# 15. Convert to DynamicFrame
# ------------------------------------

dyf = DynamicFrame.fromDF(
    df,
    glueContext,
    "permit_dyf"
)


# ------------------------------------
# 16. Load into Snowflake (append-only)
# ------------------------------------

# Landing stays append-only. A rerun adds new rows with a new LOAD_ID,
# and the dbt model keeps the latest row per YEAR + NATIONALITY.

glueContext.write_dynamic_frame.from_options(
    frame=dyf,
    connection_type="snowflake",
    connection_options={
        "connectionName": "Snowflake connection",
        "dbtable": "PERMIT_SECTOR_LANDING",
        "sfDatabase": "PERMIT_DS",
        "sfSchema": "PERMIT",
        "sfWarehouse": "COMPUTE_WH"
    }
)

print(f"Landing load completed for year {reporting_year}")
print(f"Load ID: {load_id}")
print(f"Records loaded: {record_count}")

df.unpersist()
job.commit()
