<?php

namespace ParqBridge\Tests;

use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Storage;
use ParqBridge\ParqBridgeServiceProvider;
use Symfony\Component\Process\Process;

abstract class TestCase extends \Orchestra\Testbench\TestCase
{
    protected function getPackageProviders($app): array
    {
        return [ParqBridgeServiceProvider::class];
    }

    protected function defineEnvironment($app): void
    {
        $app['config']->set('app.key', 'base64:'.base64_encode(random_bytes(32)));
        $app['config']->set('database.default', 'testing');
        $app['config']->set('parqbridge.pyarrow_python', getenv('PARQBRIDGE_PYTHON') ?: dirname(__DIR__).'/.venv/bin/python');
        $app['config']->set('parqbridge.disk', 'exports');
        $app['config']->set('parqbridge.chunk_size', 2);
        $app['config']->set('parqbridge.part_rows', 2);
        $app['config']->set('parqbridge.dashboard.enabled', true);
    }

    protected function setUp(): void
    {
        parent::setUp();
        Storage::fake('exports');
        (require dirname(__DIR__).'/database/migrations/2026_12_19_000000_create_parqbridge_runs.php')->up();
        DB::statement('create table sample(id INTEGER PRIMARY KEY, label TEXT, optional INTEGER, stamp DATETIME NOT NULL, region TEXT)');
        foreach (['TWFu', '', null, 'hello', 'Edale'] as $i => $label) {
            DB::table('sample')->insert(['label' => $label, 'stamp' => '2026-12-01 00:00:00', 'region' => $i % 2 ? 'a/b' : 'west']);
        }
    }

    protected function read(string $path): array
    {
        $script = <<<'PY'
import json,duckdb,sys
rows = duckdb.connect().execute('select * from read_parquet(?, hive_partitioning=false)', [sys.argv[1]])
print(json.dumps([[(c[0],str(c[1])) for c in rows.description], rows.fetchall()],default=str))
PY;
        $proc = new Process([config('parqbridge.pyarrow_python'), '-c', $script, Storage::disk('exports')->path($path)]);

        return json_decode($proc->mustRun()->getOutput(), true, flags: JSON_THROW_ON_ERROR);
    }
}
