# ------------------------------------
# Helpers
# ------------------------------------

def find_header_index(lines):
    """Index of the first line that looks like the real CSV header."""
    for i, line in enumerate(lines):
        lowered = line.lower()
        if "nationality" in lowered and "issued" in lowered:
            return i
    raise ValueError(
        f"Could not find a header row (NATIONALITY + ISSUED) "
        f"in the first {len(lines)} lines"
    )


def normalize_column(name):
    """Normalize a CSV header cell.

    Removes a byte-order mark and surrounding whitespace, and maps any
    header containing 'nationality' (e.g. 'Nationality (Group)', or one
    with stray characters in front) to NATIONALITY.
    """
    cleaned = name.replace("\ufeff", "").strip().upper()

    if "NATIONALITY" in cleaned:
        return "NATIONALITY"

    return cleaned.replace(" ", "_")


def get_s3_metadata(path):
    """Return (etag, last_modified) for an S3 object, or (None, None)."""
    parsed = urlparse(path)

    if parsed.scheme not in ("s3", "s3a", "s3n"):
        return None, None

    try:
        response = boto3.client("s3").head_object(
            Bucket=parsed.netloc,
            Key=parsed.path.lstrip("/")
        )
        return response["ETag"].strip('"'), response["LastModified"]
    except Exception as exc:
        print(f"WARNING: could not read S3 metadata: {exc}")
        return None, None


def already_loaded(etag, file_name):
    """True if landing already holds rows from this exact file version.

    Any failure returns False (the file is loaded), because the dbt
    dedup model keeps the output correct either way.
    """
    if not etag or not re.fullmatch(r"[0-9a-fA-F-]+", etag):
        return False

    query = (
        "select count(*) from PERMIT_DS.PERMIT.PERMIT_SECTOR_LANDING "
        f"where SOURCE_ETAG = '{etag}' "
        f"and SOURCE_FILE = '{file_name}'"
    )

    try:
        rows = (
            glueContext.create_dynamic_frame.from_options(
                connection_type="snowflake",
                connection_options={
                    "connectionName": "Snowflake connection",
                    "sfDatabase": "PERMIT_DS",
                    "sfSchema": "PERMIT",
                    "sfWarehouse": "COMPUTE_WH",
                    "query": query
                }
            )
            .toDF()
            .collect()
        )
        return rows[0][0] > 0
    except Exception as exc:
        print(f"WARNING: already-loaded check failed, loading anyway: {exc}")
        return False


def parse_count(df, column_name):
    """Strip thousands separators, validate digits, cast to integer."""
    raw_value = trim(col(column_name).cast("string"))
    cleaned_value = regexp_replace(raw_value, ",", "")

    invalid = df.filter(
        raw_value.isNotNull()
        & (raw_value != "")
        & (~cleaned_value.rlike(r"^\d+$"))
    )

    if invalid.limit(1).count() > 0:
        invalid.select("NATIONALITY", column_name).show(
            10, truncate=False
        )
        raise ValueError(
            f"Invalid numeric data in {column_name}"
        )

    return df.withColumn(column_name, cleaned_value.cast("integer"))