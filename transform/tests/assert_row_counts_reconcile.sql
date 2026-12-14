-- Every raw row is accounted for: staged, then either excluded by a named rule, collapsed as an
-- exact duplicate, or present in fact_trips. Returns the files where that does not hold.
select *
from {{ ref('audit_row_reconciliation') }}
where raw_rows <> staged_rows
   or staged_rows <> excluded_rows + valid_rows
   or excluded_rows <> excluded_missing_timestamp + excluded_pickup_outside_window
                       + excluded_non_positive_duration + excluded_duration_over_24h
                       + excluded_negative_amount
   or fact_rows <> expected_fact_rows
   or fact_late_arriving_rows > late_arriving_valid_rows
