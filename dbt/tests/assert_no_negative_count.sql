select *
from {{ ref('stg_permit_nationality') }}
where REFUSED < 0
   or ACCEPT < 0