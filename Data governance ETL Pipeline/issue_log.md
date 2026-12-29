# Data Governance Issue Log

Problems found while documenting the pipeline. The Decision line is the governance part: someone with authority picks an answer and it gets written down.

## Issue 1: "Significant" means two different things
- **Type:** Definition conflict
- **Where:** `agg_daily_earthquakes.significant_quakes` counts magnitude 4.5+. `fct_earthquakes.significance` is the USGS score, which uses more than magnitude.
- **Impact:** Someone could reasonably assume the count is based on the score. A quake can score high and still not be counted.
- **Options:** (a) rename the count to something like `quakes_m45_plus`; (b) redefine it using the USGS score; (c) keep both names and document the difference
- **Decision:** Option (a). Rename `significant_quakes` to `quakes_m45_plus`, and rename the matching `significant_quakes_24h` label in `metabase/dashboard_queries.sql`.
- **Why:** The old name sounded like it used the USGS Significance Score, but it only counts quakes of magnitude 4.5 or higher.
- **Decided by (role) / date:** Data Owner, 2026-12-28
- **Fix:** Renamed in `agg_daily_earthquakes.sql` (commit d9e25d3) and `dashboard_queries.sql` (commit f077c5a)
- **Status:** Closed, 2026-12-29

## Issue 2: Impossible values disappear without being counted
- **Type:** Data quality
- **Where:** `stg_usgs_events` turns an out-of-range magnitude or depth into NULL. The range tests run later, on `fct_earthquakes`.
- **Evidence:** In a test load with one magnitude of 99 and one depth of 5000 km, both became NULL and all 19 dbt tests passed.
- **Impact:** The magnitude and depth range tests can't fail, so bad source data goes unnoticed.
- **Options:** (a) flag these rows in staging and warn when there are any; (b) warn when the share of NULLs goes over a limit
- **Decision:**
- **Decided by (role) / date:**
- **Status:** Open

## Issue 3: No rule for events USGS deletes
- **Type:** Policy gap
- **Where:** `fct_earthquakes` accepts `review_status = 'deleted'`, and `agg_daily_earthquakes` doesn't filter it out.
- **Evidence:** In the same test load, a row marked deleted was still counted as an earthquake.
- **To check:** Whether the live feed ever sends deleted events or just drops them. If it drops them, the old row stays in the fact table.
- **Impact:** Counts could include events USGS has withdrawn.
- **Decision:**
- **Decided by (role) / date:**
- **Status:** Open
