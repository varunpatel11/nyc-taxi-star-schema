select
    {{ hash_key(['payment_type_id']) }} as payment_type_sk,
    payment_type_id,
    payment_type_description
from {{ ref('tlc_payment_types') }}

union all

select {{ unknown_key() }}, -1, 'Unknown (not reported)'
