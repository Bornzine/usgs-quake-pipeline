select event_id, event_time from {{ ref('fct_earthquakes') }}
where event_time > now() + interval '1 hour'