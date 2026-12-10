-- One row per raw event version, typed + cleaned. Bad rows are kept but flagged.
{% set p = "payload -> 'properties' ->> " %}
{% set xyz = "payload -> 'geometry' -> 'coordinates' ->> " %}

with parsed as (
    select
        raw_id, run_id, loaded_at, event_id,
        {{ epoch_ms(safe_numeric(p ~ "'time'")) }}      as event_time,
        {{ epoch_ms(safe_numeric(p ~ "'updated'")) }}   as updated_at,
        {{ safe_numeric(p ~ "'mag'") }}                 as mag,
        round({{ safe_numeric(xyz ~ "1") }}, 6)         as latitude,
        round({{ safe_numeric(xyz ~ "0") }}, 6)         as longitude,
        {{ safe_numeric(xyz ~ "2") }}                   as depth,
        {{ safe_numeric(p ~ "'sig'") }}                 as sig,
        {{ safe_numeric(p ~ "'felt'") }}                as felt,
        {{ safe_numeric(p ~ "'tsunami'") }} = 1         as tsunami,
        nullif(trim({{ p }}'place'), '')                as place,
        lower(nullif(trim({{ p }}'magType'), ''))       as mag_type,
        lower(nullif(trim({{ p }}'type'), ''))          as event_type,
        lower(nullif(trim({{ p }}'status'), ''))        as review_status,
        lower(nullif(trim({{ p }}'alert'), ''))         as alert_level,
        lower(nullif(trim({{ p }}'net'), ''))           as network,
        nullif(trim({{ p }}'url'), '')                  as detail_url
    from {{ source('raw', 'usgs_events') }}
)

select
    raw_id, run_id, loaded_at, event_id, event_time,
    coalesce(updated_at, event_time)                                      as source_updated_at,
    case when mag   between -2  and 10       then round(mag, 2)   end     as magnitude,
    mag_type, place, latitude, longitude,
    case when depth between -10 and 1000     then round(depth, 3) end     as depth_km,
    coalesce(event_type, 'unknown')                                       as event_type,
    review_status,
    coalesce(tsunami, false)                                              as tsunami_flag,
    case when sig   between 0   and 10000    then sig::int        end     as significance,
    case when felt  between 0   and 10000000 then felt::int       end     as felt_reports,
    alert_level, network, detail_url,
    reason                                                                as reject_reason,
    reason is null                                                        as is_valid
from parsed
cross join lateral (
    select case
        when event_time is null                                          then 'missing/invalid time'
        when latitude is null or longitude is null                       then 'missing coordinates'
        when latitude not between -90 and 90
          or longitude not between -180 and 180                          then 'coordinates out of range'
    end as reason
) r