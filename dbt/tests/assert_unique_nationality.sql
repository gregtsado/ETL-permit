SELECT
    NATIONALITY,
    YEAR,
    COUNT(*) AS duplicate_count
FROM {{ ref('init_permit') }}
GROUP BY NATIONALITY, YEAR
HAVING COUNT(*) > 1