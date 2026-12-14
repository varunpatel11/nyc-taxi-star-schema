{#- Deterministic hash key over one or more columns.

    Hash keys (not row_number()) are used on purpose: dimensions are rebuilt as tables on
    every run while fact_trips is incremental, so a key must come out the same on every
    rebuild or old fact rows would point at the wrong dimension row. NULLs are rendered as
    a sentinel so (NULL, 'a') and ('', 'a') do not collide. -#}
{% macro hash_key(columns) -%}
    md5(concat_ws('|'
    {%- for col in columns %}
        , coalesce(cast({{ col }} as varchar), '<null>')
    {%- endfor %}
    ))
{%- endmacro %}

{#- Key of the "Unknown" member every dimension carries, so facts never need a NULL key. -#}
{% macro unknown_key() -%}
    '{{ "0" * 32 }}'
{%- endmacro %}
