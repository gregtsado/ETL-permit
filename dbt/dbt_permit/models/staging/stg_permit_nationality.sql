{{ config(materialized='view', alias='PERMIT_SECTOR_STG') }}

WITH cleaned AS (
    SELECT
        TRIM(NATIONALITY) AS NATIONALITY,
        YEAR,
        COALESCE(TRY_TO_NUMBER(ACCEPT::VARCHAR), 0) AS ACCEPT,
        COALESCE(TRY_TO_NUMBER(REFUSED::VARCHAR), 0 ) AS REFUSED,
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
        ORDER BY
            LOADED_AT DESC NULLS LAST,
            LOAD_ID DESC NULLS LAST
    ) = 1
)

SELECT
    NATIONALITY,
    YEAR,
    ACCEPT,
    REFUSED,
    LOAD_ID,
    SOURCE_FILE,
    LOADED_AT
FROM deduplicated