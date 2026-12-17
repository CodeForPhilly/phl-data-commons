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
    from {{ ref('stg_phila__shooting_victims') }}
    where officer_involved = 'N'
      and date_ is not null
),

dated as (
    select * from victims where incident_at <= current_localtimestamp()
),

-- Points outside the city limits lose their location, as in the source project (which then fills
-- some of them from the crime incidents data; this table does not).
located as (
    select d.cartodb_id, case when ST_Within(d.geometry, l.geometry) then d.geometry end as geometry
    from dated as d
    cross join (select ST_Union_Agg(geometry) as geometry from {{ ref('stg_phila__city_limits') }}) as l
),

-- Every area layer the dashboard's map can draw, as (layer, area name, polygon).
areas as (
    select 'council_district' as layer, cast(district_num as varchar) as area, geometry
    from {{ ref('stg_phila__council_districts_2024') }}
    union all
    select 'police_district', cast(cast(dist_numc as integer) as varchar), geometry
    from {{ ref('stg_phila__police_districts') }}
    union all
    select 'zip_code', code, geometry from {{ ref('stg_phila__zip_codes') }}
    union all
    select 'neighborhood', neighborhood, geometry from {{ ref('stg_phila__neighborhoods') }}
    union all
    select 'school_name', es_name, geometry from {{ ref('stg_phila__school_catchments_elementary') }}
    union all
    select 'house_district', cast(cast(district as integer) as varchar), geometry
    from {{ ref('stg_phila__pa_house_districts_2022') }}
    union all
    select 'senate_district', cast(cast(district as integer) as varchar), geometry
    from {{ ref('stg_phila__pa_senate_districts_2022') }}
),

-- The area of each layer that contains each point. A point on a shared boundary can fall in two
-- areas of a layer; the first name in sort order is kept, so every victim is counted once.
placed as (
    select
        l.cartodb_id,
        min(a.area) filter (where a.layer = 'council_district') as council_district,
        min(a.area) filter (where a.layer = 'police_district') as police_district,
        min(a.area) filter (where a.layer = 'zip_code') as zip_code,
        min(a.area) filter (where a.layer = 'neighborhood') as neighborhood,
        min(a.area) filter (where a.layer = 'school_name') as school_name,
        min(a.area) filter (where a.layer = 'house_district') as house_district,
        min(a.area) filter (where a.layer = 'senate_district') as senate_district
    from located as l
    join areas as a on ST_Within(l.geometry, a.geometry)
    group by l.cartodb_id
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
    a.zip_code,
    a.council_district,
    a.police_district,
    a.neighborhood,
    a.school_name,
    a.house_district,
    a.senate_district,
    cast(null as varchar) as segment_id,
    ST_X(l.geometry) as lon,
    ST_Y(l.geometry) as lat,
    cast(epoch_ms(v.incident_at) as double) as "dateInMs",
    cast(epoch_ms(v.incident_at) - epoch_ms(date_trunc('day', v.incident_at)) as integer) as "timeInMs",
    cast(dayofweek(v.incident_at) as integer) as weekday,
    cast(year(v.incident_at) as integer) as year,
    cast(row_number() over (order by v.incident_at desc, v.cartodb_id) - 1 as integer) as unique_id
from dated as v
join located as l on l.cartodb_id = v.cartodb_id
left join placed as a on a.cartodb_id = v.cartodb_id
order by unique_id
