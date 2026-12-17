{{ config(severity='warn') }}
-- A warning, not an error: columns whose description is still the generator's stub
-- ("Not yet documented ..."). scripts/new_collection.py writes the stub when the source gives no
-- description; replace it with what the column means.
{% set stubs = [] %}
{% if execute %}
  {% for node in graph.nodes.values() if node.resource_type == 'model' %}
    {% for name, col in node.columns.items() if col.description.startswith('Not yet documented') %}
      {% do stubs.append((node.name, name)) %}
    {% endfor %}
  {% endfor %}
{% endif %}
{% if stubs | length > 0 %}
  {% for s in stubs %}select '{{ s[0] }}' as model, '{{ s[1] }}' as column_name{{ ' union all ' if not loop.last }}
  {% endfor %}
{% else %}
select null as model, null as column_name where false
{% endif %}
