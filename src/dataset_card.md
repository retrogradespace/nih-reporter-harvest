---
license: other
license_name: us-government-public-domain
license_link: https://reporter.nih.gov/
pretty_name: NIH RePORTER Harvest
task_categories:
  - tabular-classification
  - tabular-regression
tags:
  - nih
  - grants
  - funding
  - research-funding
  - government
  - biomedical
size_categories:
  - 1M<n<10M
---

# NIH RePORTER Harvest

A complete, nationwide pull of NIH RePORTER project records, fiscal years
1985-present, with no institution scoping applied. $current_records current
records across $fiscal_year_count fiscal years (FY$first_fy-FY$last_fy), harvested to nationwide
completeness (see Coverage below) rather than filtered to any subset of
institutions, agencies, or award types.

**As of:** data current through NIH's update loaded by weekly refresh run
`$as_of_run` (see `nih_refresh_runs`). This copy is uploaded by the
pipeline's weekly job after each successful refresh.

## History

| Load | Date | New | Changed | Removed | Current records |
|------|------|----:|--------:|--------:|----------------:|
$history_rows

Changed means a new version of an existing record; the old version is
kept (`is_current = 0`). The first refresh's large change count is the
first comparison against the harvest, which was loaded between
2026-08-18 and 2026-10-18. The five child tables were added on 2026-10-20.
Since 2026-11-23 most weekly refreshes re-pull FY2020 on, and every year
from FY1985 about every fourth week, so changes to older years can arrive
up to four weeks late.

See the harvesting code and full writeup at
https://github.com/retrogradespace/nih-reporter-harvest schema-on-read design,
the adaptive pagination strategy that gets full coverage despite NIH's
10,000-record pagination cap at nationwide volumes, and the derived
views and child tables described below.

## Files

- `nih_harvester.db` a SQLite database (~$db_gb GB). Table `nih_raw_projects`
  holds every version of every record with the full raw API response
  verbatim in `raw_json` (schema-on-read: nothing is dropped, typed, or
  restricted at load time). Two derived views are included:
  - `nih_parsed` flattens `raw_json` into ~50 individual columns
    (organization, dates, funding amounts, PI/investigator info, etc.) via
    SQLite's `json_extract()`.
  - `nih_indicators` layers a worked analytical example on `nih_parsed`:
    multi-year-funding (MYF) classification, budget/project duration in
    days, and a fiscal-year field keyed off `award_notice_date`.

  Five child tables explode the array fields `nih_parsed` keeps as JSON
  text into one row per element: `nih_principal_investigators`,
  `nih_program_officers`, `nih_agency_ic_fundings`,
  `nih_spending_categories` and `nih_covid_response`. Each row carries the
  project's identifying columns (appl_id, project_num, fiscal_year, title,
  contact PI, activity code, administering IC, organization), so one table
  works on its own as a Tableau or pandas source. Identifiers are text;
  the only numbers are `nih_agency_ic_fundings`' per-institute
  `ic_*_cost` dollars. Project-level dollars are left out on purpose (they
  would be double-counted by a SUM): use `nih_parsed` for totals. They are
  rebuilt after every weekly load; `ddl/nih_child_tables.sql` in the
  GitHub repo documents every column and rule.

  The file is a single self-contained database in rollback-journal
  (DELETE) mode, not WAL, so it opens with any SQLite reader, including
  read-only. The pipeline switches a local copy to WAL on its next write.
- `raw/fy<year>.jsonl` (~20 GB total) the original per-fiscal-year raw
  pulls this database was built from, one JSON record per line exactly as
  returned by the API, before any loading or transformation. Each year has
  a matching `fy<year>.manifest.json` recording when it was harvested and
  how many records it produced, plus `fy<year>.gapfill_manifest.json`
  (stage 1b) and `fy<year>.gapfill_1c_manifest.json` (stage 1c) for the
  records the gap-fill passes appended. The 1c manifest lists NIH's own
  total for every query it made and the jsonl file's sha256. These are the
  initial harvest (2026-10-18): weekly refresh changes are in the
  database and in `weekly/`, not in `raw/`.
- `weekly/` one pair of files per weekly refresh. `<run_id>.manifest.json`
  records the pull: the fiscal years it covered, NIH's total for every
  query, and each year's record count and sha256.
  `delta_<run_id>.jsonl.gz` holds that week's changes (new, changed and
  removed records); its sha256 is `delta_sha256` in `nih_refresh_runs`.

## Schema (`nih_raw_projects`)

One row per version of each record. Use `nih_raw_projects_current`
(`is_current = 1`) for one row per record NIH currently reports; the
views read it.

```
version_id         INTEGER PRIMARY KEY   -- one per version
appl_id            INTEGER NOT NULL      -- NIH's unique id per fiscal-year application record
project_num        TEXT
core_project_num   TEXT
fiscal_year        INTEGER
raw_json           TEXT NOT NULL         -- the full API record, verbatim
row_hash           TEXT NOT NULL         -- sha256 of raw_json's canonical form
valid_from         TEXT NOT NULL         -- when this version was first loaded
valid_to           TEXT                  -- when it was superseded or dropped by NIH (NULL = current)
is_current         INTEGER NOT NULL      -- 1 = latest known version
```

`nih_change_log` records every new, changed (per top-level field) and
removed record found by each weekly refresh. History starts at the first
weekly refresh (October 2026).

`nih_refresh_runs` has one row per weekly load, even one with no changes:
`run_id` (UTC, sorts in run order), `loaded_at`, `records_pulled`,
`new_count`, `changed_count`, `removed_count`, and `delta_file` /
`delta_sha256` naming that week's change file (in `weekly/`). Its latest
`run_id` is the "as of" for this database.

## Coverage and known limitations

- Harvested to nationwide completeness via dual-pass pagination (asc+desc)
  for buckets under NIH's 20,000-record ceiling, escalating to a
  discovered-agency split (verified against a fallback list of current and
  historical/defunct agency codes) for any bucket over that. Every split
  level's fetched count is checked against that level's own unfiltered
  total from the API, and any shortfall is logged rather than silently
  dropped see each year's `manifest.json` / the GitHub repo's
  `logs/harvest_*.log` convention for those warnings.
- Two gap-fill passes followed the first harvest. Stage 1b re-split short
  years by activity code. Stage 1c (2026-10-18) compared every year's
  records on file with NIH's totals per activity code and per agency x
  subproject flag, and fetched every bucket that was short. After 1c,
  **every fiscal year holds every record NIH reports for it.** Each
  bucket 1c fetched had to return NIH's full count.
- A record NIH stops reporting is closed out (`is_current = 0`, logged
  as `REMOVED`) rather than deleted. The History table above gives the
  count for each run.
- FY2026, FY2027 (and possibly the tail of the most recent closed fiscal
  year) are a snapshot as of the latest refresh, not closed-out years the
  federal fiscal year runs Oct 1-Sep 30, so the current year's totals
  will keep growing in NIH's own system. `raw/`'s
  `fy<year>.manifest.json` `finished_at` says when each year was first
  pulled; `nih_refresh_runs` says when it was last refreshed.
- **Worth knowing about the MYF classification specifically:** it's
  narrower than "does this project span multiple years." It requires the
  *budget* period to exactly match the *project* period, which most
  individual fiscal-year records don't, since standard NIH practice is to
  fund one year at a time via annual non-competing continuations. "Multi-
  year Funding" in NIH's own usage means the rarer case where a project's
  entire multi-year budget was obligated in one lump sum up front.

## Data source and license

NIH RePORTER (https://reporter.nih.gov/) is a U.S. government work and in
the public domain. This dataset adds no additional restrictions beyond
that see NIH RePORTER's own terms for the authoritative statement.

## Reproduction

The full harvesting, loading, and view-creation pipeline (plus the
upload script that produced this dataset) is at
https://github.com/retrogradespace/nih-reporter-harvest, along with the design
rationale for schema-on-read and the pagination strategy.
