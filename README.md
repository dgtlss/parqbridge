# ParqBridge for Laravel

Export a database table to an Apache Parquet file on a Laravel Storage disk. For repeat deliveries, ParqBridge can queue bounded parts, partition them by date or column and publish a manifest after verification.

**2.x development branch** · PHP 8.3+ with Laravel 12, PHP 8.4+ with Laravel 13 · Python 3.10+ with PyArrow

[Upgrade from 1.2](docs/upgrade.md) · [Benchmarks](docs/benchmarks.md) · [Example reader](examples/read.py)

## Try a single export

In a Laravel application, point Composer to your local v2 checkout. Adjust the directory as needed.

```sh
composer config repositories.parqbridge path "$HOME/Packages/parqbridge"
composer require 'dgtlss/parqbridge:2.x-dev'
php artisan vendor:publish --tag=parqbridge-config
php artisan parqbridge:setup --python=python3 --duckdb --write-env
php artisan parqbridge:doctor
php artisan parqbridge:tables
php artisan parqbridge:export users --columns=id,name --limit=100 --dry-run
php artisan parqbridge:export users --columns=id,name --limit=100
```

Setup creates a virtual environment in the app directory. Use `--dry-run` to see the commands first. Omit `--duckdb` for PyArrow alone. Set `PARQBRIDGE_PYTHON` manually when deploying to managed infrastructure. Configure each worker before caching config. Doctor writes and removes a small probe.

Single exports need no migrations. The final line is the path within the disk. Filenames contain a timestamp and unique ID. Check a file with `php artisan parqbridge:verify path/to/file.parquet --disk=local`. The command reads the file and reports its row count, bytes and SHA-256.

```sh
php artisan parqbridge:export orders --connection=reporting --disk=s3 \
    --columns=id,total,created_at --filter='["status","=","paid"]' \
    --output=analytics --compression=ZSTD --writer=duckdb
php artisan parqbridge:export-all --include=orders,customers --disk=s3
```

Repeat `--filter` for more conditions. Supported operators are `=`, `!=`, `<`, `<=`, `>`, `>=` and `like`. Prefer bound filters over the deprecated trusted CLI-only `--where`. Column exclusions use `--exclude` on single exports. For export-all the include/exclude flags select tables and take precedence over their matching `export` config lists. Without lists it selects all discovered tables except package metadata. Check a dry run before exporting personal or operational data.

The reader uses the primary key, or a unique non-null tuple supplied with `--key=tenant_id,order_id`. Use `--single-pass` for a keyless one-off export. This uses the driver's cursor and can be buffered by PDO. Keyset paging captures an upper bound at the start. Concurrent changes may affect an export. Use a stable snapshot or replica for point-in-time consistency.

## Managed runs

Publish and run the optional metadata migration on the application's default database. It adds `parqbridge_runs` and `parqbridge_datasets`. Keep this connection writable and shared by your web and worker processes.

```sh
php artisan vendor:publish --tag=parqbridge-migrations
php artisan migrate
php artisan parqbridge:export orders --managed --part-rows=50000
php artisan parqbridge:export orders --incremental=updated_at --partition-by=created_at --queue=warehouse
php artisan queue:work --queue=warehouse
```

Queuing, partitioning, incremental cursors, explicit part limits and compaction automatically enable managed mode. Each queued job processes one page on asynchronous queues. Use a worker timeout suitable for the slowest page, including all its uploads, and a queue retry interval longer than that timeout. Jobs retry with backoff. A worker lease expires after the conversion timeout plus 90 seconds without a heartbeat. On a hard interruption wait for expiry before manual recovery.

A run publishes immutable parts under `{output}/{table}/{run-id}/`. Consume only paths listed by the final `manifest.json`. A part is checked for schema and count before upload. By default the stored bytes are read back to verify the checksum. The manifest includes the schema, row and byte totals, and each part's path, partition, count, size and checksum. Treat the run ID as the idempotency key when polling. Data files without a manifest may belong to an incomplete run or be superseded. Remote disks must support streaming, reads, size checks and deletion. Install the matching Flysystem adapter for S3 or FTP.

| Command after `php artisan` | Purpose |
| --- | --- |
| `parqbridge:status [id]` | Show the last 30 runs or one run's attempt history. Filter by `--batch=UUID`. |
| `parqbridge:resume ID` | Retry from a verified checkpoint. Use `--queue=warehouse` to move work to a named queue. |
| `parqbridge:cancel ID` | Stop an unfinished run before publication and unlock its dataset. Resume a publication failure to reconcile it. |
| `parqbridge:export-all --managed --include=orders,customers` | Track a batch. Retry failed runs with `--retry-failed=BATCH_ID`. Correct preflight errors before starting those tables again. |
| `parqbridge:verify ID` | Validate the published manifest against the run record and read back all parts. |
| `parqbridge:datasets` | List dataset definitions and active IDs. Optionally use `--table=orders`. |
| `parqbridge:inspect ID --compare=OLDER_ID` | Compare schemas, counts, file sizes and partition totals. |
| `parqbridge:compact ID` | Publish a new copy with small files combined within each partition. Keep the original manifest intact. |
| `parqbridge:prune --days=7` | Preview cleanup of cancelled runs and superseded automatic compaction inputs. Add `--apply` to remove them. Completed manifests are retained. |

## Scheduled profiles

Add a profile to `config/parqbridge.php`. Names for scheduled profiles may contain letters, digits, hyphens and underscores. Replace the example columns with actual fields. The incremental column must be non-nullable.

```php
'profiles' => [
    'nightly-orders' => [
        'table' => 'orders',
        'columns' => ['id', 'total', 'created_at', 'updated_at'],
        'types' => ['total' => 'decimal(18,2)'],
        'incremental' => 'updated_at',
        'overlap' => 120,
        'partition_by' => 'created_at',
        'partition' => 'month',
        'disk' => 's3',
        'queue' => 'warehouse',
        'schedule' => '30 1 * * *',
        'compact' => true,
    ],
],
```

Use `php artisan parqbridge:run nightly-orders --dry-run`, then run without the flag. The service provider registers a cron entry with Laravel's scheduler and overlap protection when `schedule` is present. Check `php artisan schedule:list`. Run Laravel's scheduler and a queue worker in deployment. Omit the schedule to trigger a profile yourself.

For append-only tables use `--incremental=id`. For changing rows ParqBridge orders by the update timestamp and unique key, with an inclusive upper bound. Only successful publication advances the saved watermark. No-change runs can publish an empty manifest. Reusing the same key and timestamp for a later change can hide it. Optional `--overlap=120` replays a timestamp window in seconds, so merge records by key downstream. Do not combine overlap and a limit. Include a deletion marker for soft deletes. Hard deletes need separate reconciliation.

A profile's source, column selection, filters, destination, partition settings and cursor help identify its dataset. A change can start a new baseline. For incompatible schema changes set a new `dataset` name explicitly, re-export, validate and switch readers. Resume checks the stored schema. Avoid changing connection or disk targets while a run is in progress.

Date columns default to monthly partitions. Choose `--partition=day`, `month` or `value` explicitly. Column values are URL encoded and NULL uses a reserved marker. Partition cardinality is capped per run. Use `--compact` to combine small files before publishing. Compaction uses PyArrow and retains the previous inputs for pruning. An explicit compacted copy replaces the original in your reader's selection. Reading both would double-count the same rows.

For a small end-to-end example, load [the three SQLite orders](examples/orders.sql) into a disposable app database and run `php artisan parqbridge:export example_orders --incremental=updated_at --partition-by=updated_at`. The first run yields three rows in two monthly partitions. The second yields zero rows if the source is unchanged.

To read a downloaded local dataset, supply the local storage root and the relative manifest path. The example verifies hashes and row totals while iterating Arrow batches.

```sh
python3 examples/read.py /path/to/disk parquet-exports/orders/RUN_ID/manifest.json
```

## PHP API and monitoring

```php
use ParqBridge\Exporter;

$result = app(Exporter::class)->export('orders', [
    'columns' => ['id', 'total'],
    'filters' => [['status', '=', 'paid']],
    'writer' => 'duckdb',
    'limit' => 500,
]);
```

The same service provides `profile('nightly-orders')`. Listen for `ParqBridge\Events\ExportEvent` with phases `progress`, `completed` and `failed`. Use the event's `summary` and your application's notification channels for alerts.

The read-only dashboard is disabled by default. Define the `viewParqBridge` gate in your application, set `PARQBRIDGE_DASHBOARD=true` and rebuild configuration and route caches. Visit `/parqbridge` to filter by source and status and expand a run. The default middleware requires an authenticated user and the gate. Keep the dashboard restricted to operators. The run tables contain filter values and cursors.

[Dashboard preview with sample exports](docs/dashboard.png)

## Writers and resource limits

- PyArrow is the default writer and verifies every backend. DuckDB uses its own COPY engine with Arrow batches. Both receive a stream on standard input. Set `PARQBRIDGE_WRITER`, `PARQBRIDGE_PYTHON` and `PARQBRIDGE_TRANSPORT` (JSONL or TSV in lowercase). Custom command changes are described in the [upgrade guide](docs/upgrade.md).
- Types include signed and unsigned integers, floats, bool, string, binary, date, time, timestamp, UTC timestamp and fixed decimals. The exact override names are in [SchemaInferrer](src/Schema/SchemaInferrer.php). Unsupported mappings fail. DuckDB has a narrower decimal range. Use PyArrow for precision above 38.
- `PARQUET_DISK`, `PARQUET_OUTPUT_DIR`, `PARQUET_CHUNK_SIZE` and `PARQUET_COMPRESSION` control common defaults. PyArrow supports NONE, SNAPPY, GZIP, ZSTD, BROTLI and LZ4_RAW when installed. Test your selected writer and codec with doctor.
- Tune `chunk_size` for database pages, `row_group_size` and `batch_bytes` for conversion, and `part_rows` and `part_bytes` for managed pages. Part limits count encoded inputs before compression. Oversized rows fail. The default scratch allowance is 2 GiB. Reserve space for local output, compaction inputs and concurrent workers. Set disk quotas for custom subprocesses.

## Development

```sh
composer install
python3 -m venv .venv
.venv/bin/python -m pip install 'pyarrow>=21' 'duckdb>=1.4'
composer test
composer lint
```

The core suite uses SQLite and local storage. External fixtures are opt-in via the port variables in [ServicesTest](tests/ServicesTest.php). Use isolated test services only. MySQL, MariaDB, PostgreSQL, SQLite, MinIO and FTP were tested locally. SQL Server has an optional fixture and requires separate verification. [CI](.github/workflows/ci.yml) also checks clean Laravel consumers.
