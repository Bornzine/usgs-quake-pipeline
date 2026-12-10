-- One row per earthquake (latest valid version). Incremental: each run only
-- processes event versions that arrived in raw since the last run.
{{ config(materialized='incremental', unique_key='event_id', incremental_strategy='delete+insert') }}

with latest as (
    select * from (
        select *,
            min(loaded_at) over (partition by event_id) as first_seen_at,
            row_number() over (partition by event_id order by source_updated_at desc, raw_id desc) as rn
        from {{ ref('stg_usgs_events') }}
        where is_valid
        {% if is_incremental() %}
          and loaded_at > (select coalesce(max(last_loaded_at), '1900-01-01') from {{ this }})
        {% endif %}
    ) v
    where rn = 1
)

select
    l.event_id, l.event_time, l.source_updated_at, l.magnitude, l.mag_type, l.place,
    coalesce(a.region, nullif(regexp_replace(l.place, '^.*,\s*', ''), '')) as region,  -- "..., CA" -> California
    l.latitude, l.longitude, l.depth_km, l.event_type,
    l.event_type = 'earthquake' as is_earthquake,
    l.review_status, l.tsunami_flag, l.significance, l.felt_reports, l.alert_level, l.network, l.detail_url,
    {% if is_incremental() %} coalesce(e.first_loaded_at, l.first_seen_at) {% else %} l.first_seen_at {% endif %} as first_loaded_at,
    l.loaded_at as last_loaded_at,
    l.run_id    as last_run_id,
    now()       as dbt_updated_at
from latest l
left join {{ ref('region_aliases') }} a on a.alias = regexp_replace(l.place, '^.*,\s*', '')
{% if is_incremental() %}
left join {{ this }} e on e.event_id = l.event_id
where e.event_id is null or l.source_updated_at >= e.source_updated_at   -- never go back to an older version
{% endif %}