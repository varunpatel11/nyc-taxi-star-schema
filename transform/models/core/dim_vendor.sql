select
    {{ hash_key(['vendor_id']) }} as vendor_sk,
    vendor_id,
    vendor_name
from {{ ref('tlc_vendors') }}

union all

select {{ unknown_key() }}, -1, 'Unknown'
