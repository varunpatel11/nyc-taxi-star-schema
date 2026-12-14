{#- Fails on any row where column_name is not strictly after other_column,
    e.g. a drop-off at or before its pickup. -#}
{% test is_after(model, column_name, other_column) %}

select {{ other_column }}, {{ column_name }}
from {{ model }}
where not ({{ column_name }} > {{ other_column }})

{% endtest %}
