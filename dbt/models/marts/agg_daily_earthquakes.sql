select
    (event_time at time zone 'UTC')::date     as event_date,
    count(*)                                  as earthquakes,
    count(*) filter (where magnitude >= 4.5)  as significant_quakes,
    max(magnitude)                            as max_magnitude,
    round(avg(magnitude), 2)                  as avg_magnitude,
    count(distinct region)                    as regions
from {{ ref('fct_earthquakes') }}
where is_earthquake
group by 1