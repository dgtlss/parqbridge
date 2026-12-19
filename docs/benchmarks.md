# Export measurements

Local development run on macOS (Apple silicon). PHP 8.5.14, SQLite, Python 3.12, PyArrow 26.0.1 and DuckDB 2.0.1. Each row had an integer key and a fixed-width text label. Local disk, 1,000-row database pages and Snappy compression. The v2 worker used 8,192-row groups, a 16 MiB input batch limit and upload read-back.

| Version and writer | Rows | Wall time | PHP peak | Python peak RSS | Parquet bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1.2.0 PyArrow | 100,000 | 0.92 s | 16 MiB | 119.3 MiB | — |
| 1.2.0 PyArrow | 1,000,000 | 5.58 s | 16 MiB | 614.9 MiB | — |
| 2.x PyArrow | 100,000 | 0.76 s | 22 MiB | 53.8 MiB | 1,227,174 |
| 2.x PyArrow | 1,000,000 | 3.18 s | 22 MiB | 64.4 MiB | 12,258,829 |
| 2.x DuckDB | 100,000 | 0.47 s | 22 MiB | 81.1 MiB | 901,526 |
| 2.x DuckDB | 1,000,000 | 3.25 s | 22 MiB | 90.5 MiB | 8,990,743 |

These are individual observations, including conversion, local upload and verification for v2. They exclude fixture creation and the separate DuckDB key check. Version 1 used its original minimal Illuminate 12 test container and the real PyArrow writer. Version 2 used Laravel 13 Testbench. PHP peak measures allocated PHP memory. Python peak came from a wrapper measuring child process RSS with `resource.getrusage` on macOS. The peaks are separate measurements. The standalone benchmark below reports PHP memory, time, output bytes and checksum. It validates the distinct key count and both endpoints and removes the disposable database and exported file.

```sh
for engine in pyarrow duckdb; do
    php benchmarks/export.php 100000 "$engine"
    php benchmarks/export.php 1000000 "$engine"
done
```

For this fixture investigate a peak above 64 MiB in PHP or 192 MiB in the Python writer. These are regression targets for this machine. Run a representative benchmark with your own text widths, codecs, drivers and remote storage. Managed runs buffer a bounded page of encoded rows for partitioning and retain metadata per part. They have a different memory profile. Single-file exports stage the output Parquet file on scratch disk. The custom writer additionally stages the transport file.
