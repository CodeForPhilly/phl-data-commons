-- The statistics snapshot of the Philadelphia Gun Violence Dashboard
-- (github.com/nickhand/philly-gun-violence-dashboard): one row holding the fields of the
-- document its frontend loads (GET /stats.json), with the same names and nesting, so a frontend
-- written for that document can read this row without reshaping it. Counted from
-- philly_gun_violence_dashboard_shootings. The homicide fields stay null: the Police Department
-- publishes homicide totals only on a web page, not as open data.
with victims as (
    select *, cast(left(date, 10) as date) as day from {{ ref('philly_gun_violence_dashboard_shootings') }}
),

bounds as (
    select max(year) as current_year, max(day) as data_through from victims
),

-- The comparison cutoff: the newest record's month and day in the year before, with February 29
-- read as February 28.
cutoff as (
    select
        b.*,
        make_date(b.current_year - 1, month(b.data_through),
                  least(day(b.data_through), day(last_day(make_date(b.current_year - 1, month(b.data_through), 1)))))
            as previous_cutoff
    from bounds as b
),

yearly as (
    select year, cast(count(*) as integer) as victims from victims group by year
),

-- Category counts for each year, and (year null) for every year together.
categories as (
    select
        year,
        cast(count(*) as integer) as total,
        {
            'true': cast(count(*) filter (where fatal) as integer),
            'false': cast(count(*) filter (where not fatal) as integer)
        } as outcome,
        {
            'true': cast(count(*) filter (where has_court_case) as integer),
            'false': cast(count(*) filter (where not has_court_case) as integer),
            'null': cast(count(*) filter (where has_court_case is null) as integer)
        } as court,
        {
            'M': cast(count(*) filter (where sex = 'M') as integer),
            'F': cast(count(*) filter (where sex = 'F') as integer)
        } as gender,
        {
            'W': cast(count(*) filter (where race = 'W') as integer),
            'B': cast(count(*) filter (where race = 'B') as integer),
            'H': cast(count(*) filter (where race = 'H') as integer),
            'A': cast(count(*) filter (where race = 'A') as integer),
            'Other/Unknown': cast(count(*) filter (where race = 'Other/Unknown') as integer)
        } as race,
        {
            'Younger than 18': cast(count(*) filter (where age_group = 'Younger than 18') as integer),
            '18 to 30': cast(count(*) filter (where age_group = '18 to 30') as integer),
            '31 to 45': cast(count(*) filter (where age_group = '31 to 45') as integer),
            'Older than 45': cast(count(*) filter (where age_group = 'Older than 45') as integer),
            'Unknown': cast(count(*) filter (where age_group = 'Unknown') as integer)
        } as age
    from victims
    group by grouping sets ((year), ())
),

current_year as (
    select
        cast(count(*) as integer) as current_total,
        cast(count(*) filter (where v.fatal) as integer) as current_fatal,
        cast(count(*) filter (where not v.fatal) as integer) as current_nonfatal
    from victims as v, bounds as b
    where v.year = b.current_year
),

previous_ytd as (
    select cast(count(*) as integer) as shootings_previous_ytd
    from victims as v, cutoff as c
    where v.year = c.current_year - 1 and v.day <= c.previous_cutoff
),

-- The year with the most victims, among the completed years.
peak as (
    select year, victims
    from yearly, bounds
    where yearly.year < bounds.current_year
    order by victims desc, year
    limit 1
)

select
    strftime(b.data_through, '%Y-%m-%d') as shootings_data_through,
    cast(null as varchar) as homicides_data_through,
    cast(b.current_year as integer) as current_year,
    cast(b.current_year - 1 as integer) as previous_year,
    (select cast(min(year) as integer) from yearly) as minimum_year,
    (select cast(count(*) as integer) from victims) as total_victims_all_years,
    cy.current_total,
    cy.current_fatal,
    cy.current_nonfatal,
    case when exists (select 1 from yearly where year = b.current_year - 1) then p.shootings_previous_ytd end
        as shootings_previous_ytd,
    case when p.shootings_previous_ytd > 0
         then cast(round_even((cy.current_total - p.shootings_previous_ytd) * 100.0 / p.shootings_previous_ytd, 0)
                   as integer)
    end as shooting_percent_change,
    cast(null as integer) as homicides_ytd,
    cast(null as integer) as homicides_previous_ytd,
    cast(null as integer) as homicide_percent_change,
    (select {'year': pk.year, 'victims': pk.victims, 'homicides': cast(null as integer)} from peak as pk) as peak,
    (select list({'year': y.year, 'victims': y.victims, 'homicides': cast(null as integer)} order by y.year)
       from yearly as y) as years,
    (select list({'year': c.year, 'total': c.total, 'outcome': c.outcome, 'court': c.court,
                  'gender': c.gender, 'race': c.race, 'age': c.age} order by c.year nulls last)
       from categories as c) as category_summaries
from bounds as b
cross join current_year as cy
cross join previous_ytd as p
