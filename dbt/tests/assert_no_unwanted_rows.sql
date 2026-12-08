select *
from {{ ref('stg_permit_nationality') }}
where lower(trim(NATIONALITY)) like 'nationality%'
   or lower(trim(NATIONALITY)) = 'grand total'