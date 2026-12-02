# Flight Price Lakehouse on Databricks

A medallion-architecture pipeline (bronze → silver → gold) on Databricks that loads
US domestic airfare records from the BTS DB1B Market dataset into Delta tables, validates
them with a quarantine table and automated checks, and builds four analytics marts.

> **Note:** This is a migration of my earlier project
> [Flight Price Intelligence Platform](TBD-link) (dbt, PostgreSQL, Airflow, S3) to a
> Databricks lakehouse. The aim is to show platform skills, not a new dataset.

## Business questions
1. Which routes have the highest passenger-weighted fares, and how many carriers compete on them?
2. How is each route's passenger volume split between carriers?
3. How concentrated is each route's market (HHI)?
4. Which airports carry the most passengers, and what do those passengers pay on average?

## Architecture

```mermaid
flowchart LR
    A["BTS DB1B CSV"] --> B[("UC Volume<br/>raw files")]
    B --> C["Bronze<br/>bronze.flights"]
    C --> D["Silver<br/>silver.flights"]
    C --> Q["Quarantine<br/>silver.flights_quarantine"]
    D --> G1["gold.route_summary"]
    D --> G2["gold.carrier_performance"]
    G2 --> G3["gold.market_concentration"]
    D --> G4["gold.airport_traffic"]
    D -.-> K{{"Quality checks"}}
    G1 -.-> K
    G2 -.-> K
    G3 -.-> K
    G4 -.-> K
    K -.-> M[("monitoring.quality_check_results")]
```

A Databricks Workflow runs the notebooks in order: bronze → silver → gold → quality checks.

## Data
BTS DB1B Market, a 10% sample of US domestic airline tickets, published quarterly.
One row is one market record (an origin-destination segment of a ticketed itinerary).
Q1 2023: TBD rows. A 100,000-row sample was used for development.

## Tables
| Layer | Table | Grain / key | Purpose |
|---|---|---|---|
| Bronze | `bronze.flights` | one row per source record | raw data as strings + `_ingested_at`, `_source_file` |
| Silver | `silver.flights` | one row per market record, key `market_id` | typed, validated, 16 columns |
| Silver | `silver.flights_quarantine` | one row per rejected record | original columns + `rejection_reason` |
| Gold | `gold.route_summary` | route × quarter | fares, passengers, carriers per route |
| Gold | `gold.carrier_performance` | route × quarter × carrier | carrier passengers, fares, market share |
| Gold | `gold.market_concentration` | route × quarter | HHI and market structure |
| Gold | `gold.airport_traffic` | airport × quarter | passengers, weighted fare, routes per airport |
| Monitoring | `monitoring.quality_check_results` | one row per check per run | history of quality checks |

## Data quality
Rows that fail a rule go to `silver.flights_quarantine` with a `rejection_reason`
(several reasons are joined with `;`).

| Rule | rejection_reason |
|---|---|
| `market_id` is null | `null_key` |
| extra copy of an existing `market_id` | `duplicate_key` |
| a required field is null or cannot be cast | `cast_failed` |
| fare ≤ 0 | `invalid_fare` |
| fare > 25,000 | `fare_outlier` |
| passengers ≤ 0 or not a whole number | `invalid_passengers` |
| distance ≤ 0 | `invalid_distance` |
| quarter not in 1–4 | `invalid_quarter` |
| origin or destination code missing | `missing_airport_code` |

For every run: bronze rows = silver rows + quarantine rows.
`04_quality_checks` runs TBD checks over all layers (grain uniqueness, reconciliation of
passenger totals, value ranges, consistency between marts) and appends the results to
`monitoring.quality_check_results`. The run fails if any check fails.

## Design decisions
- **Bronze is a faithful copy.** Everything stays a string and nothing is filtered. Only the
  empty trailing column from the source file is dropped.
- **Quarantine instead of silent dropping.** The earlier dbt model filtered bad rows without
  a trace; here every rejected row is kept with its reason.
- **Passenger-weighted fares.** Gold tables report `weighted_avg_fare` alongside the simple
  average, because records with more passengers should count more.
- **Idempotent, atomic quarter loads.** `replaceWhere` replaces only one quarter's rows in a
  single Delta commit, so re-running a load does not duplicate data.
- **Lean silver.** Only the columns the marts use (plus keys and lineage); everything else
  stays available in bronze.
- **HHI thresholds** of 1,500 and 2,500 come from the 2010 US Horizontal Merger Guidelines,
  kept for comparability with the earlier project. They are a heuristic for classifying
  routes, not an official definition of airline market structure.
- **Gold is rebuilt in full from silver.** Simple and consistent at this size; incremental
  gold loads would be the next step.

## Results
TBD after the full run: row counts per layer, quarantine counts by reason, run time per
notebook, checks passed.

## Findings and known limitations
- DB1B is a 10% sample, so small routes rest on few records.
- Routes are directional (`JFK-LAX` and `LAX-JFK` are different routes).
- TBD: the zero-fare rows in the sample all came from one carrier (OH); confirm on the
  full quarter and describe what you found.
- Quarantined rows are excluded from passenger counts, which slightly understates any
  carrier that reports zero fares systematically.

## How to run
1. Create a Databricks Free Edition workspace and connect this repo as a Git folder.
2. Create the schemas and volume (`raw`, `bronze`, `silver`, `gold`, `monitoring`;
   volume `raw.flight_files`).
3. Upload the BTS DB1B Market CSV to the volume.
4. Run the notebooks in order with `year`, `quarter` and `file_name` set: 01 → 02 → 03 → 04.
   TBD: or run the Workflow.

## What I learned / what I would do next
TBD, in your own words. Be specific.

## Screenshots
TBD: Workflow run, Delta table history, quality check results.
