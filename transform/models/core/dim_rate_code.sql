select
    {{ hash_key(['rate_code_id']) }} as rate_code_sk,
    rate_code_id,
    rate_code_description
from {{ ref('tlc_rate_codes') }}

union all

-- RatecodeID is NULL on Flex Fare records; those map here, not to code 99.
select {{ unknown_key() }}, -1, 'Unknown (not reported)'
