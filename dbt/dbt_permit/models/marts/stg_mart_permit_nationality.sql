{{ config(materialized='table') }}

SELECT
    NATIONALITY,
    YEAR,
    REFUSED,
    ACCEPT,

    REFUSED + ACCEPT AS TOTAL_DECISIONS,

    ROUND(
        100.0 * ACCEPT
        / NULLIF(REFUSED + ACCEPT, 0),
        2
    ) AS ACCEPTANCE_RATE_PCT

FROM {{ ref('stg_permit_nationality') }}

