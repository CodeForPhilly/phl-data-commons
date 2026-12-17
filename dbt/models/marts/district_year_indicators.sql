-- One row per City Council district (2024 boundaries), year and measure: counts a resident or
-- reporter can compare across districts without doing a spatial join themselves.
-- Yearly measures come from dated records; snapshot measures (year is null) describe the
-- network or facilities as the source publishes them today.
with districts as (
    select district_num, geometry from {{ ref('stg_phila__council_districts_2024') }}
),

shootings as (
    select d.district_num, s.year, s.fatal
    from {{ ref('stg_phila__shooting_victims') }} as s
    join districts as d on ST_Within(s.geometry, d.geometry)
    where s.year is not null
),

yearly as (
    select district_num, cast(year as integer) as year, 'shooting_victims' as measure,
           count(*)::double as value, 'people' as unit, 'shooting_victims' as source_dataset
    from shootings group by all
    union all
    select district_num, cast(year as integer), 'fatal_shooting_victims',
           count(*) filter (where fatal = '1')::double, 'people', 'shooting_victims'
    from shootings group by all
),

snapshot as (
    select d.district_num, null::integer as year, 'polling_places' as measure,
           count(p.geometry)::double as value, 'places' as unit, 'polling_places' as source_dataset
    from districts as d
    left join {{ ref('stg_phila__polling_places') }} as p on ST_Within(p.geometry, d.geometry)
    group by all
    union all
    select d.district_num, null, 'regional_rail_stations', count(r.geometry)::double, 'stations',
           'septa_regional_rail_stations'
    from districts as d
    left join {{ ref('stg_septa__regional_rail_stations') }} as r on ST_Within(r.geometry, d.geometry)
    group by all
    union all
    -- Length of the bike network inside each district, measured in Pennsylvania State Plane
    -- South (EPSG:2272, US feet) and converted to kilometres.
    select d.district_num, null, 'bike_network_km',
           round(coalesce(sum(ST_Length(ST_Transform(ST_Intersection(b.geometry, d.geometry),
                 'EPSG:4326', 'EPSG:2272', always_xy := true))), 0) * 0.0003048, 2),
           'km', 'bike_network'
    from districts as d
    left join {{ ref('stg_phila__bike_network') }} as b on ST_Intersects(b.geometry, d.geometry)
    group by all
)

select * from yearly
union all
select * from snapshot
order by district_num, measure, year
