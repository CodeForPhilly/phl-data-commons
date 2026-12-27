{#-
  dbt-duckdb's external materialization (dbt-duckdb 1.12.0, Apache License 2.0), changed in two ways.

  The model's query is written to its file straight from a view, not from a table built first.

  The adapter's own version creates a table from the query in the dbt database, copies the table
  to the file, then drops it. On Cloud Run the database file is in /tmp, which is memory, so every
  model's rows were held twice: once in that table, once in the file (a year-partitioned model of
  700 MB of raw rows put 0.56 GiB in the database). COPY from a view streams the query to the file
  under DuckDB's memory_limit, and writes the same bytes (checked on the largest model).

  A partitioned model that returns no rows still gets the adapter's sentinel row, so its view can be
  created; that one case goes through a small table again.

  A model partitioned by one column (the tables published by year) is written one value at a time,
  each a COPY of that value's rows only. DuckDB's partitioned COPY of the whole model buffers every
  partition's rows before writing: for real estate transfers (54 years) it spilled 3.2 GiB to the
  temp directory, also in /tmp, under a 1 GB memory_limit, against 0.64 GiB of memory and no spill
  one year at a time, which also ran faster (73 s against 111 s). Each year's rows and their order
  are the same; a file's row groups can split at other rows.
-#}
{% materialization external, adapter="duckdb", supported_languages=['sql'] %}

  {%- set location = render(config.get('location', default=external_location(this, config))) -%})
  {%- set rendered_options = render_write_options(config) -%}
  {%- set write_options = adapter.external_write_options(location, rendered_options) -%}

  {%- set format = external_read_format(config, rendered_options) -%}
  {%- set read_location = adapter.external_read_location(location, rendered_options) -%}
  {#- partitioned and per-thread outputs are read back through a glob, which needs at least one file;
      any other output is read from the location itself -#}
  {%- set is_partitioned = read_location != location -%}

  -- set language - python or sql
  {%- set language = model['language'] -%}

  {%- set target_relation = this.incorporate(type='view') %}

  -- Continue as normal materialization
  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set temp_relation =  make_intermediate_relation(this.incorporate(type='view'), suffix='__dbt_tmp') -%}
  {%- set sentinel_relation =  make_intermediate_relation(this.incorporate(type='table'), suffix='__dbt_sentinel') -%}
  {%- set intermediate_relation =  make_intermediate_relation(target_relation, suffix='__dbt_int') -%}
  -- the intermediate_relation should not already exist in the database; get_relation
  -- will return None in that case. Otherwise, we get a relation that we can drop
  -- later, before we try to use this name for the current operation
  {%- set preexisting_temp_relation = load_cached_relation(temp_relation) -%}
  {%- set preexisting_intermediate_relation = load_cached_relation(intermediate_relation) -%}
  /*
      See ../view/view.sql for more information about this relation.
  */
  {%- set backup_relation_type = 'table' if existing_relation is none else existing_relation.type -%}
  {%- set backup_relation = make_backup_relation(target_relation, backup_relation_type) -%}
  -- as above, the backup_relation should not already exist
  {%- set preexisting_backup_relation = load_cached_relation(backup_relation) -%}
  -- grab current tables grants config for comparision later on
  {% set grant_config = config.get('grants') %}

  -- drop the temp relations if they exist already in the database
  {{ drop_relation_if_exists(preexisting_intermediate_relation) }}
  {{ drop_relation_if_exists(preexisting_temp_relation) }}
  {{ drop_relation_if_exists(load_cached_relation(sentinel_relation)) }}
  {{ drop_relation_if_exists(preexisting_backup_relation) }}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  -- `BEGIN` happens here:
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  -- build model
  {% call statement('create_table', language=language) -%}
    create or replace view {{ temp_relation }} as (
      {{ compiled_code }}
    )
  {%- endcall %}

  -- Empty, non-partitioned Parquet files retain their schema, so write them as-is.
  -- Other formats and partitioned datasets need a sentinel row so DuckDB can
  -- recover the source columns when the file-backed view is created.
  {%- set temp_columns = [] -%}
  {%- set wrote_sentinel = false -%}
  {% if format != 'parquet' or is_partitioned %}
    {%- set temp_columns = get_columns_in_relation(temp_relation) -%}
    {%- set count_query -%}
      select count(*) as row_count from {{ temp_relation }}
    {%- endset -%}
    {%- set wrote_sentinel = run_query(count_query)[0][0] == 0 -%}

    {% if wrote_sentinel %}
      {% call statement('main', language='sql') -%}
        create table {{ sentinel_relation }} as select * from {{ temp_relation }};
        insert into {{ sentinel_relation }} values (
          {%- for col in temp_columns -%}
          NULL,
          {%- endfor -%}
        )
      {%- endcall %}
    {% endif %}
  {% endif %}

  -- write a temp relation into file: a model partitioned by one column, one COPY per value (each a
  -- partitioned write with a single partition, the first clearing the folder as `overwrite` does);
  -- anything else in one COPY
  {%- set partition_col = rendered_options.get('partition_by') if is_partitioned else none -%}
  {% if partition_col and not wrote_sentinel and ',' not in (partition_col | string) %}
    {%- set base_options = [] -%}
    {%- for k, v in rendered_options.items() if k not in ('overwrite', 'overwrite_or_ignore') -%}
      {%- do base_options.append(k ~ ' ' ~ v) -%}
    {%- endfor -%}
    {%- set column = adapter.quote(partition_col | string) -%}
    {%- set values = run_query('select distinct ' ~ column ~ ' from ' ~ temp_relation ~ ' order by 1 nulls last') -%}
    {% for row in values %}
      {%- set value = row[0] -%}
      {% call statement('write_partition') -%}
        copy (
          select * from {{ temp_relation }}
          where {{ column }} {{ 'is null' if value is none else "= '" ~ adapter.escape_sql_string(value | string) ~ "'" }}
        ) to '{{ adapter.escape_sql_string(location) }}'
        ({{ (base_options + ['overwrite true' if loop.first else 'overwrite_or_ignore true']) | join(', ') }})
      {%- endcall %}
    {% endfor %}
  {% else %}
    {{ write_to_file(sentinel_relation if wrote_sentinel else temp_relation, location, write_options) }}
  {% endif %}

-- create a view on top of the location
  {% call statement('main', language='sql') -%}
    create or replace view {{ intermediate_relation }} as (
      select * from {{ external_read_function(read_location, format, config, rendered_options, temp_columns | map(attribute='column') | list) }}
      -- drop the sentinel row written for an empty relation
      {% if wrote_sentinel %}
        {{ external_sentinel_filter(temp_columns | map(attribute='column') | list) }}
      {% endif %}
    );
  {%- endcall %}

  -- cleanup
  {% if existing_relation is not none %}
      {{ adapter.rename_relation(existing_relation, backup_relation) }}
  {% endif %}

  {{ adapter.rename_relation(intermediate_relation, target_relation) }}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {% set should_revoke = should_revoke(existing_relation, full_refresh_mode=True) %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}

  {% do persist_docs(target_relation, model) %}

  -- `COMMIT` happens here
  {{ adapter.commit() }}

  -- finally, drop the existing/backup relation after the commit
  {{ drop_relation_if_exists(backup_relation) }}
  {{ drop_relation_if_exists(temp_relation) }}
  {{ drop_relation_if_exists(sentinel_relation) }}

  -- register table into glue
  {%- set plugin_name = config.get('plugin') -%}
  {%- set glue_register = config.get('glue_register', default=false) -%}
  {%- set partition_columns = config.get('partition_columns', []) -%}
  {% if plugin_name is not none or glue_register is true %}
    {% if glue_register %}
      {# legacy hack to set the glue database name, deprecate this #}
      {%- set plugin_name = 'glue|' ~ config.get('glue_database', 'default') -%}
    {% endif %}
    {% do store_relation(plugin_name, target_relation, location, format, config, wrote_sentinel=wrote_sentinel) %}
  {% endif %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}
