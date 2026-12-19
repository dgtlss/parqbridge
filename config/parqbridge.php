<?php

return [
    'disk' => env('PARQUET_DISK', env('FILESYSTEM_DISK', 'local')),
    'output_directory' => env('PARQUET_OUTPUT_DIR', 'parquet-exports'),
    'connection' => env('PARQBRIDGE_CONNECTION'),
    'chunk_size' => (int) env('PARQUET_CHUNK_SIZE', 1000),
    'row_group_size' => (int) env('PARQBRIDGE_ROW_GROUP_SIZE', 8192),
    'batch_bytes' => (int) env('PARQBRIDGE_PYARROW_BLOCK_SIZE', 16777216),
    'scratch_bytes' => (int) env('PARQBRIDGE_SCRATCH_BYTES', 2147483648),
    'part_rows' => 50000,
    'part_bytes' => 67108864,
    'max_partitions' => 256,
    'compression' => env('PARQUET_COMPRESSION', 'SNAPPY'),
    'writer' => env('PARQBRIDGE_WRITER', 'pyarrow'),
    'pyarrow_python' => env('PARQBRIDGE_PYTHON', 'python3'),
    'custom_command' => env('PARQBRIDGE_CUSTOM_CMD', ''),
    'transport' => env('PARQBRIDGE_TRANSPORT', 'jsonl'),
    'timeout' => 300,
    'verify_upload' => true,
    'export' => ['include' => [], 'exclude' => []],
    'profiles' => [],
    'dashboard' => [
        'enabled' => env('PARQBRIDGE_DASHBOARD', false),
        'path' => 'parqbridge',
        'middleware' => ['web', 'auth', 'can:viewParqBridge'],
    ],
];
