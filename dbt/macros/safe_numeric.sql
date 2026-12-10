{# text -> number, or NULL if it isn't one (a plain ::numeric cast would crash on "abc") #}
{% macro safe_numeric(expr) -%}
case when ({{ expr }}) ~ '^\s*-?[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?\s*$' then ({{ expr }})::numeric end
{%- endmacro %}

{# epoch milliseconds -> timestamp, or NULL if absurd #}
{% macro epoch_ms(expr) -%}
case when {{ expr }} between -2208988800000 and 4102444800000 then to_timestamp({{ expr }} / 1000.0) end
{%- endmacro %}