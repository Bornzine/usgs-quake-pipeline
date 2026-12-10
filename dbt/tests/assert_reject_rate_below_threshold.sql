-- Quality gate: fails if too much of the latest load is unusable. Runs before
-- fct_earthquakes, so a failure means the dashboard table is never touched.
select count(*) filter (where not is_valid)::numeric / nullif(count(*), 0) as reject_ratio
from {{ ref('stg_usgs_events') }}
where run_id = (select max(run_id) from {{ ref('stg_usgs_events') }})
having count(*) filter (where not is_valid)::numeric / nullif(count(*), 0) > {{ var('max_reject_ratio') }}