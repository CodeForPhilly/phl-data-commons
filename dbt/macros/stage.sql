{#
  The body of every staging model: select exactly the columns its YAML lists, in that order.

  A column is copied as it landed unless its YAML gives one of:
    data_type     cast to this type
    meta.expr     a SQL expression over the raw row (for example a date in epoch milliseconds)
  The column named `geometry` (GeoJSON text from dlt) becomes a GEOMETRY.
  A table loaded by year also gets `year`: the Hive partition its published file is split by.

  Usage, the whole of a staging model:  {{ stage('phila', 'council_districts_2024') }}
#}
{% macro stage(publisher, table) -%}
select
{%- for name, col in model.columns.items() %}
  {% if col.meta.get('expr') -%}
    {{ col.meta['expr'] }}
  {%- elif name == 'geometry' -%}
    ST_GeomFromGeoJSON(geometry)
  {%- elif col.data_type -%}
    cast({{ adapter.quote(name) }} as {{ col.data_type }})
  {%- else -%}
    {{ adapter.quote(name) }}
  {%- endif %} as {{ adapter.quote(name) }}{{ "," if not loop.last }}
{%- endfor %}
from {{ source(publisher, table) }}
{%- endmacro %}
