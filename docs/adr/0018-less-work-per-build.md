# ADR 0018: Do less work per build

- Status: Accepted
- Date: 2026-12-29
- Amends: [ADR 0004](0004-full-snapshot-refreshes.md) (how archives are refreshed)

## Context

Profiling a 10m48s Docker build showed CPU at 700-860%: dbt is compute-bound, so the gain is in
computing less. Archives were also reused forever unless `--force-download` refetched all 2 GB.

## Decision

- Archives are downloaded and verified three at a time, always from one export. IMDb's CDN caches
  each file separately per `Accept-Encoding`, and the caches can hold exports 12 hours apart; mixing
  them failed four relationship tests. The downloader reads `Last-Modified` from both caches and
  takes the newest export available for all files, or stops. `--refresh` skips files already held.
- `bridge_title_credits` → `dim_people` tolerates 0.05% orphans: one export alone has 0.0157%.
- `mart_title_search` joins its inputs directly. `int_title_search_core` and
  `int_title_search_credits` wrote 13M rows each only to be joined again.
- `int_title_crew_lists` builds director and writer names in one pass instead of two models.
  Genres are sorted in place instead of unnested and regrouped (`int_title_genre_lists`).
- An `on-run-end` hook drops relations whose model was deleted. In the shared PostgreSQL catalog
  they would point at pruned Parquet files.
- dlt 1.34 supports DuckDB 2, so both compatibility patches from ADR 0015 are gone.

## Rejected after measuring (5 GB, 10 threads, 103M credits)

- Parsing `characters` with string functions instead of `from_json`: 37 s vs 28 s.
- `bridge_title_credits` as a view: saves a 28 s write, adds 30 s to `mart_person_filmography`.
- zstd for `mart_person_filmography`: 37% smaller, 59 s vs 53 s.

## Alternatives to the stack

- **dbt v2 (Fusion)**: its bundled DuckDB driver can't load extensions (a separately installed one
  can), and its docs don't cover a DuckLake catalog in PostgreSQL. It speeds up parsing, but the
  time here is spent in DuckDB. Revisit when PostgreSQL-backed DuckLake is documented.
- **SQLMesh**: its gains come from incremental models, but IMDb replaces every file daily.
- **No dlt**: the load is already one `INSERT ... SELECT` per table, so little time would be saved.
- **Plain DuckDB file or Iceberg**: the first loses the remote Parquet the app reads; the second
  adds a catalog service.

## Consequences

- The `int_title_*` relations above no longer exist; query `mart_title_search` instead.
- Tables created by hand in dbt's schemas are dropped at the end of a successful build.
