# Business Glossary: USGS Earthquake Data

**Who uses this data, and for what decision?**
People watching the earthquake dashboard use it to see where recent quakes are happening and how strong they are.

**Statuses:** Draft → Under Review → Approved → Deprecated

**Note on roles:** This is a solo portfolio project, so I play every governance role myself.

---

## Significance Score
- **Definition:** A number from USGS that rates an earthquake's overall impact, using its size, how many people felt it and the estimated damage. A higher number means a bigger impact.
- **NOT the same as:** Magnitude, which only measures the quake's size.
- **Column:** `fct_earthquakes.significance`
- **Owner role:** Data Owner
- **Status:** Approved

---

## Magnitude 4.5+ Earthquake
- **Definition:** An earthquake with a magnitude of 4.5 or higher.
- **NOT the same as:** The USGS Significance Score. This count does not use it.
- **Column:** `agg_daily_earthquakes.significant_quakes` (rename to `quakes_m45_plus` approved, see Issue 1 in issue_log.md)
- **Owner role:** Data Owner
- **Status:** Approved

---

## Tsunami Flag
- **Definition:** Marks a large earthquake in an ocean region, as set by USGS.
- **NOT the same as:** A confirmed tsunami. The flag can be true when no tsunami happened.
- **Column:** `fct_earthquakes.tsunami_flag`
- **Owner role:** Data Owner
- **Status:** Approved

---

## Earthquake
- **Definition:** An event that USGS labels as an earthquake.
- **NOT the same as:** Other things that shake the ground, like quarry blasts.
- **Column:** `fct_earthquakes.is_earthquake`
- **Owner role:** Data Owner
- **Status:** Approved

---

## Magnitude
- **Definition:** A number for the size of an earthquake.
- **NOT the same as:** How strong the shaking felt, which depends on where you are.
- **Column:** `fct_earthquakes.magnitude`
- **Owner role:** Data Owner
- **Status:** Approved

---

## Magnitude Type
- **Definition:** The method used to calculate the magnitude.
- **NOT the same as:** The size itself. It only says how the size was measured.
- **Column:** `fct_earthquakes.mag_type`
- **Owner role:** Data Owner
- **Status:** Approved

---

## Depth
- **Definition:** How far underground the earthquake started, in kilometers. A blank means the depth was missing or impossible.
- **NOT the same as:** Zero. A blank depth does not mean the quake was at the surface.
- **Column:** `fct_earthquakes.depth_km`
- **Owner role:** Data Owner
- **Status:** Approved

---

## Review Status
- **Definition:** Shows whether a person has checked the earthquake's data. Automatic means only a computer has, reviewed means a person has, and deleted means USGS removed the event.
- **NOT the same as:** Whether the pipeline's own data checks passed.
- **Column:** `fct_earthquakes.review_status`
- **Owner role:** Data Owner
- **Status:** Approved

---

## Region
- **Definition:** The state or country name taken from the end of the USGS location text, so "5 km N of Ojai, CA" becomes "California".
- **NOT the same as:** An official USGS field. The pipeline creates it.
- **Column:** `fct_earthquakes.region`
- **Owner role:** Data Owner
- **Status:** Approved

---

## Event Time
- **Definition:** When the earthquake started, in UTC.
- **NOT the same as:** Local time, or the time the pipeline loaded it.
- **Column:** `fct_earthquakes.event_time`
- **Owner role:** Data Owner
- **Status:** Approved

---

## Source Updated Time
- **Definition:** The last time USGS changed the earthquake's record. If USGS doesn't give one, the pipeline uses the event time.
- **NOT the same as:** When the pipeline last ran.
- **Column:** `fct_earthquakes.source_updated_at`
- **Owner role:** Data Owner
- **Status:** Approved

