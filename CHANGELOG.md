# Changelog

## 2.0.0 — Unreleased

- Preserve empty strings, literal Base64-looking text, NULL values and raw bytes. Validate encoding, column types, row counts, checksums and storage results. Clean up conversion scratch files on failure.
- Stream record batches to PyArrow or DuckDB. Use stable keyset pagination, selected columns, bound filters, multiple connections and optional schema overrides.
- Add managed exports with immutable parts, manifests, resumable queue jobs, scheduled profiles, timestamp or ID watermarks, overlap windows and date or value partitions.
- Add a read-only run dashboard, events, health checks, inspection, dataset comparison, per-partition compaction, failed batch retries and scoped cleanup.
- Change supported Laravel majors, filename conventions, type handling and the custom writer protocol. See the [upgrade guide](docs/upgrade.md).

## 1.2.0

Added table include and exclude configuration to export-all.
