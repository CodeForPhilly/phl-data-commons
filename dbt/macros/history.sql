{#
  A row-level history table from a published collection's dated snapshots (one row per key per version):

    valid_from   the first snapshot that showed this version of the row
    valid_to     the first snapshot that no longer did (the row changed or disappeared); null while
                 the row is current
    row_hash     md5 of every published column, so a reader can compare versions

  A key absent from a snapshot and back in a later one starts a new version. History starts at the
  first snapshot this project captured; nothing earlier is known.

  bbox, the covering column publishing adds to spatial files (GeoParquet 1.1), is not a published
  column of the source: it is left out, so snapshots written before and after it was added hash the
  same rows the same.

  Usage, the whole of a history model:  {{ history('polling_places', 'precinct') }}
#}
{% macro history(collection_id, key) -%}
with snaps as (
    select columns(lambda c: c not in ('snapshot_date', 'bbox')), cast(snapshot_date as date) as snapshot_date
    from {{ source('snapshots', collection_id) }}
),

dates as (
    select snapshot_date, lead(snapshot_date) over (order by snapshot_date) as next_date,
           lag(snapshot_date) over (order by snapshot_date) as prev_date
    from (select distinct snapshot_date from snaps)
),

hashed as (
    select s.*, md5(cast(struct_pack(*columns(* exclude (snapshot_date))) as varchar)) as row_hash
    from snaps as s
),

marked as (
    select h.*, d.next_date,
           case when lag(h.row_hash) over w is distinct from h.row_hash
                  or lag(h.snapshot_date) over w is distinct from d.prev_date
                then 1 else 0 end as starts_version
    from hashed as h
    join dates as d using (snapshot_date)
    window w as (partition by h.{{ key }} order by h.snapshot_date)
),

versions as (
    select *, sum(starts_version) over (partition by {{ key }} order by snapshot_date) as version_no
    from marked
)

select * exclude (snapshot_date, next_date, starts_version, version_no, first_date, last_next, rn),
       first_date as valid_from,
       last_next as valid_to
from (
    select *,
           min(snapshot_date) over v as first_date,
           last_value(next_date) over (partition by {{ key }}, version_no order by snapshot_date
                                       rows between unbounded preceding and unbounded following) as last_next,
           row_number() over (partition by {{ key }}, version_no order by snapshot_date) as rn
    from versions
    window v as (partition by {{ key }}, version_no)
)
where rn = 1
{%- endmacro %}
