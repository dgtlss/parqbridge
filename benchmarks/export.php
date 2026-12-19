<?php

// Run from the package root. The benchmark uses its own SQLite file and local disk.
use Illuminate\Filesystem\Filesystem;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Storage;
use Orchestra\Testbench\Foundation\Application;
use ParqBridge\Exporter;
use Symfony\Component\Process\Process;

require __DIR__.'/../vendor/autoload.php';

$n = filter_var($argv[1] ?? 100000, FILTER_VALIDATE_INT);
if (! $n || $n < 1) {
    exit(2);
}
$dir = sys_get_temp_dir().'/benchmark-'.bin2hex(random_bytes(8));
mkdir($dir, 0700);
touch("$dir/bench.sqlite");
$app = Application::create();
config(['database.default' => 'bench', 'database.connections.bench' => ['driver' => 'sqlite', 'database' => "$dir/bench.sqlite"],
    'filesystems.disks.benchmark' => ['driver' => 'local', 'root' => $dir],
    'parqbridge.pyarrow_python' => getenv('PARQBRIDGE_PYTHON') ?: __DIR__.'/../.venv/bin/python']);
try {
    DB::statement('create table items(id INTEGER PRIMARY KEY, label TEXT NOT NULL)');
    DB::statement("WITH RECURSIVE seq(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM seq WHERE x < $n) INSERT INTO items SELECT x, printf('item-%012d', x) FROM seq");
    $start = microtime(true);
    $result = app(Exporter::class)->export('items', ['writer' => $argv[2] ?? 'pyarrow', 'disk' => 'benchmark', 'compression' => 'SNAPPY']);
    $result['wall_seconds'] = round(microtime(true) - $start, 3);
    $result['php_peak_mib'] = memory_get_peak_usage(true) / 1048576;
    $reader = new Process([config('parqbridge.pyarrow_python'), '-c',
        'import duckdb,sys; print(duckdb.connect().execute("select count(*),count(distinct id),min(id),max(id) from read_parquet(?)",[sys.argv[1]]).fetchone())',
        Storage::disk('benchmark')->path($result['path'])]);
    if (trim($reader->mustRun()->getOutput()) !== "($n, $n, 1, $n)") {
        throw new RuntimeException('Key mismatch');
    }
    echo json_encode($result, JSON_PRETTY_PRINT).PHP_EOL;
} finally {
    DB::disconnect('bench');
    (new Filesystem)->deleteDirectory($dir);
}
