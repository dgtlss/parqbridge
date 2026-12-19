# ParqBridge 2.0 release plan

Proposed scope based on v1.2.0 at `3a40023`. Keep the existing one-command table export. Add a repeatable way to deliver verified Parquet datasets to a Laravel Storage disk, including scheduled incremental runs that recover from interruption.

## What needs fixing first

The existing suite passed all three tests and ten assertions, with one PHPUnit deprecation. The export fixture in `tests/bootstrap.php` substitutes a command that writes four bytes (`PAR1`). The test checks the header and never reads a real file.

In an isolated copy of v1.2.0, I ran the actual export command with PHP 8.5.14, Illuminate 12.77, SQLite, Python 3.9, PyArrow 21 and a chunk size of two. The fixture had an integer primary key, a text column containing `TWFu`, an empty string, NULL, `hello` and `Edale`, and a nullable integer column containing only NULLs. I read the output with PyArrow.

| Case | Observed behaviour | Required regression test |
| --- | --- | --- |
| Default JSONL | `TWFu` became `Man` and the empty string became NULL. | Decode only explicitly encoded fields. Preserve text, empty strings, empty bytes and NULL separately. |
| TSV | The command reported five records. The file contained four and the first record supplied the column names. | Pass the ordered names explicitly. Assert names, values and count for both transports. |
| Invalid UTF-8 in a sixth text row | The command reported six records. The file contained five. | Fail with the column and safe row identifier. Never publish partial data or log the offending value. |
| Empty result or all-NULL integer column | Integer type became Arrow `null`. | Construct a declared schema even when no non-null values are available. |
| Storage double returning `false` from `writeStream` | The command printed success and exited zero. | False returns and exceptions both fail the export. No success message or checkpoint advance. |

Five conversion attempts also left ten empty temporary files. Appending extensions to names already allocated by `tempnam` abandons the originals. Cover cleanup on normal completion, conversion errors and upload failures.

**Suggested v1.2.1 patch.** Backport the transport, encoding, write-result and cleanup fixes with real round-trip tests. Keep the existing CLI and filenames. Tell users how to compare existing exports against source keys and values and regenerate affected files where possible. A readable Parquet footer alone cannot identify altered text. Review type changes separately for v2 consumers.

## Delivery sequence

### 1. Establish the export contract

- Introduce a shared export service used by `parqbridge:export`, `export-all`, queued jobs and application code. Keep `tables` and `setup`. Retain disk, output, limit, include/exclude and existing environment settings. Test option precedence and a nonzero exit on any failed table.
- Resolve the connection, schema, table and column selection once. Share discovery between listing and export. Add explicit column allowlists, exclusions and bound filters. Deprecate raw `--where` for trusted local CLI use only. Never serialize arbitrary SQL into scheduled jobs.
- Define a schema per run with nullability, decimal precision and scale, signedness, binary versus text, and time precision and timezone policy. Add explicit type overrides. Fail on unsupported conversions or incompatible schema drift before publication. Include MySQL BLOB and PostgreSQL bytea fixtures.
- Keep PyArrow as the default. Move the embedded Python into a versioned, testable script with explicit schema and transport inputs. Require custom writers to pass the same output checks. Retire the unused `PQT0` writer and document the change.
- Declare runtime dependencies in Composer, use Git tags for versions and document the external writer requirement. Propose PHP 8.3–8.5 and Laravel 12–13 for compatible combinations. Check clean consumer installs before finalising the support matrix. Document the Laravel 11 transition.

**Done when** a clean Laravel app can export a filtered table with an exact limit and an independent reader such as DuckDB returns the expected keys, values and types. Every case above has a regression test.

### 2. Bound resource use and verify delivery

- Replace `ORDER BY 1` and offset paging with keyset pagination over a stable, unique, non-null key. Discover primary keys and support explicit unique tuples with a tie-breaker. Capture an upper bound at run start. Require a usable key for resumable mode. Offer a documented single-pass mode for keyless full exports.
- Define consistency explicitly. A high-water mark bounds a scan but concurrent updates and deletes can change results. Document how to run a full export from a stable source when point-in-time consistency is required.
- Stream bounded record batches to PyArrow's Parquet writer. Limit rows and bytes per batch, flush row groups, cap temporary disk use, time out stalled processes and clean up streams and files on every exit. Avoid building a Python list of the whole table.
- Preserve a single file for ordinary exports. Use immutable, uniquely named parts for resumable datasets. Reopen each file to check schema and row count, record byte size and checksum, check storage writes and verify stored size where supported. Provide an optional full read-back check. Publish a manifest last so readers can ignore incomplete runs. Avoid relying on remote renames.
- Add `parqbridge:doctor`, `export --dry-run` and `parqbridge:verify` for prerequisites, the planned selection and validation. Report rows, bytes, duration and failure stage without printing row contents.

**Done when** the same fixed-width fixture at 100,000 and 1,000,000 rows yields exact counts and unique keys. Record PHP and Python peak memory, scratch space and elapsed time under fixed batch limits. Set a repeatable memory budget from the baseline. Inject a short write, corrupt file, timeout and disk refusal. Each must fail without publishing a complete dataset.

### 3. Make exports resumable and queueable

- Give each run an ID, a frozen configuration and schema fingerprint, source bounds, a cursor, attempt history and verified part records. Require persistent state only for managed runs. Define retention and safe cleanup for abandoned data.
- Use the same worker synchronously and on a named Laravel queue. Lock overlapping work per export definition, use deterministic part identities for retries, and save the cursor only after verifying the part. Reconcile an uploaded part if a worker dies before recording it. Reject resume after incompatible source or configuration changes.
- Add run status, resume, cancel and failed-table retry. Emit progress, completion and failure events. Keep successful tables intact when another table fails.

**Done when** killing a worker before upload, after upload and before final publication produces the same set of keys and committed parts as an uninterrupted run on a stable source. Duplicate jobs must be harmless.

### 4. Deliver scheduled incremental datasets

- Define named profiles in `config/parqbridge.php` so CLI, scheduler and queue use identical options. Offer a Laravel scheduler example with overlap protection and a failure notification hook.
- Support append-only IDs and an update cursor such as `(updated_at, id)`. Pin the upper tuple per run. Store the last successful watermark separately from the in-progress cursor. Advance it only after the manifest is published. Test equal timestamps across batches and a failed second run.
- Explain late arrivals, timestamp precision and updates with unchanged timestamps. Offer an optional overlap window with documented downstream deduplication by primary key. Include soft-delete markers when selected. Hard deletes require a separate reconciliation strategy.
- Support date or low-cardinality column partitions, for example `orders/year=2026/month=12/part-0001.parquet` within a run. Encode path values, define NULL handling, cap open writers and reject excessive partition counts. Record files and row counts per partition.

**Done when** a scheduled initial load followed by inserts, updates, tied timestamps, a retry and a no-change run delivers the expected changes. Partition totals must reconcile with the manifest and failed attempts must leave the previous watermark intact.

## Release checklist

- Run real conversions on SQLite, MySQL, MariaDB, PostgreSQL and SQL Server for every driver claimed as supported. Verify local and S3-compatible storage, FTP behaviour and failure paths. Publish the tested PHP, Laravel, Python, PyArrow and codec matrix.
- Test installation in a fresh app and migration from a v1.2.0 app with published config, custom writer and scheduled commands. Document changed type mappings, output paths, credentials, queue infrastructure, rollback and how to rebuild a baseline.
- Ship a beta with reproducible benchmarks, a small example dataset and a reader example. Compare v1 and v2 on the same source. Release v2.0.0 once corruption, duplicate recovery and silent failure cases all pass.

## Candidates for 2.1

Consider partition compaction, a first-class DuckDB writer, and a dashboard for run history after the run and manifest formats have been exercised. Defer automatic hard-delete capture and multi-table point-in-time snapshots until there is a concrete database-specific design.
