-- depends_on: {{ ref('district_year_indicators') }}
-- depends_on: {{ ref('philly_gun_violence_dashboard_shootings') }}
-- depends_on: {{ ref('philly_gun_violence_dashboard_stats') }}
-- Every published model (staging and marts) and every one of its columns has a description, and
-- every column a built model has is listed in its YAML. The descriptions are what Dagster shows
-- and what the STAC metadata publishes, so a gap here is a gap in the published documentation.
-- Returns one row per gap.
{% set gaps = [] %}
{% if execute %}
  {% for node in graph.nodes.values() if node.resource_type == 'model' %}
    {% if (node.description | trim) == '' %}{% do gaps.append((node.name, '(model)', 'no description')) %}{% endif %}
    {% for name, col in node.columns.items() %}
      {% if (col.description | trim) == '' %}{% do gaps.append((node.name, name, 'no description')) %}{% endif %}
    {% endfor %}
    {% set rel = adapter.get_relation(database=node.database, schema=node.schema, identifier=node.alias) %}
    {% if rel is not none %}
      {% for c in adapter.get_columns_in_relation(rel) %}
        {% if c.name not in node.columns %}{% do gaps.append((node.name, c.name, 'not in the YAML')) %}{% endif %}
      {% endfor %}
    {% endif %}
  {% endfor %}
{% endif %}
{% if gaps | length > 0 %}
  {% for g in gaps %}select '{{ g[0] }}' as model, '{{ g[1] }}' as column_name, '{{ g[2] }}' as gap{{ ' union all ' if not loop.last }}
  {% endfor %}
{% else %}
select null as model, null as column_name, null as gap where false
{% endif %}
