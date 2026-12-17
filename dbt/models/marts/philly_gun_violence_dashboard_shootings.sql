-- The shooting rows of the Philadelphia Gun Violence Dashboard
-- (github.com/nickhand/philly-gun-violence-dashboard): one row per person shot, with the fields
-- and value conventions of the rows its frontend loads (GET /shootings/rows/{version}/{year}.ndjson),
-- so a frontend written for those rows can read this table without reshaping it.
-- Its definitions are followed: officer-involved shootings left out, a missing time read as
-- midnight, race folded with the Latino flag, age grouped, future dates dropped.
with victims as (
    select
        *,
        cast(date_ as date) + cast(coalesce(nullif("time", '<Null>'), '00:00:00') as time) as incident_at
    from {{ ref('stg_shooting_victims') }}
    where officer_involved = 'N'
      and date_ is not null
),

dated as (
    select * from victims where incident_at <= current_localtimestamp()
),

-- A point on a shared boundary can fall in two districts; keep the lowest-numbered one so every
-- victim is counted once.
council as (
    select v.cartodb_id, min(d.district_num) as council_district
    from dated as v
    join {{ ref('stg_council_districts_2024') }} as d on ST_Within(v.geometry, d.geometry)
    group by v.cartodb_id
)

select
    cast(cast(v.dc_key as bigint) as varchar) as dc_key,
    case
        when v.latino = '1' then 'H'
        when v.race in ('B', 'W', 'A') then v.race
        else 'Other/Unknown'
    end as race,
    v.sex,
    v.fatal = '1' as fatal,
    strftime(v.incident_at, '%Y-%m-%d %H:%M:%S') as date,
    case
        when v.age is null then 'Unknown'
        when v.age <= 17 then 'Younger than 18'
        when v.age <= 30 then '18 to 30'
        when v.age <= 45 then '31 to 45'
        else 'Older than 45'
    end as age_group,
    cast(null as boolean) as has_court_case,
    cast(v.age as double) as age,
    cast(null as varchar) as street_name,
    cast(null as integer) as block_number,
    cast(null as varchar) as zip_code,
    cast(c.council_district as varchar) as council_district,
    cast(try_cast(v.dist as integer) as varchar) as police_district,
    cast(null as varchar) as neighborhood,
    cast(null as varchar) as school_name,
    cast(null as varchar) as house_district,
    cast(null as varchar) as senate_district,
    cast(null as varchar) as segment_id,
    ST_X(v.geometry) as lon,
    ST_Y(v.geometry) as lat,
    cast(epoch_ms(v.incident_at) as double) as "dateInMs",
    cast(epoch_ms(v.incident_at) - epoch_ms(date_trunc('day', v.incident_at)) as integer) as "timeInMs",
    cast(dayofweek(v.incident_at) as integer) as weekday,
    cast(year(v.incident_at) as integer) as year,
    cast(row_number() over (order by v.incident_at desc, v.cartodb_id) - 1 as integer) as unique_id
from dated as v
left join council as c on c.cartodb_id = v.cartodb_id
order by unique_id
