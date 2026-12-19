<?php

namespace ParqBridge\Tests;

use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Storage;
use ParqBridge\Exporter;
use RuntimeException;

class IntegrityTest extends TestCase
{
    public function test_empty_and_filtered_exports(): void
    {
        $exporter = app(Exporter::class);
        foreach (['pyarrow', 'duckdb'] as $writer) {
            $empty = $exporter->export('sample', ['writer' => $writer, 'filters' => [['id', '>', 9]]]);
            [$columns,$rows] = $this->read($empty['path']);
            $this->assertSame([], $rows);
            $this->assertSame(['id', 'BIGINT'], $columns[0]);
        }
        $result = $exporter->export('sample', ['filters' => [['id', '>=', 2]], 'limit' => 3, 'columns' => ['label', 'region'], 'exclude' => ['region']]);
        $this->assertSame([[''], [null], ['hello']], $this->read($result['path'])[1]);
    }

    public function test_binary_time_decimal_and_text(): void
    {
        DB::statement('create table types(id integer primary key, value blob, price text, body text, t time, d date, enabled boolean)');
        DB::statement("insert into types values (1,x'00ff00','1234.5678','test','11:33:00.001234','2026-01-10',1), (2,x'','0.1000','',null,null,0)");
        $message = "á\t😀\n\"test\"\\";
        DB::table('types')->where('id', 1)->update(['body' => $message]);
        foreach (['tsv', 'jsonl'] as $transport) {
            $result = app(Exporter::class)->export('types', ['types' => ['price' => 'decimal(16,4)'], 'transport' => $transport]);
            [$columns,$rows] = $this->read($result['path']);
            $this->assertSame('DECIMAL(16,4)', $columns[2][1]);
            $this->assertSame([1, "b'\\x00\\xff\\x00'", '1234.5678', $message, '11:33:00.001234', '2026-01-10', true], $rows[0]);
            $this->assertSame([2, "b''", '0.1000', '', null, null, false], $rows[1]);
        }
    }

    public function test_keyless_and_composite_scans(): void
    {
        DB::statement('create table keys_test (a integer not null, b integer not null, unique(a,b))');
        DB::statement('insert into keys_test values (1,3),(1,1),(2,0),(1,2)');
        $this->artisan('parqbridge:export keys_test')->assertFailed();
        $result = app(Exporter::class)->export('keys_test', ['key' => ['a', 'b']]);
        $this->assertSame([[1, 1], [1, 2], [1, 3], [2, 0]], $this->read($result['path'])[1]);
        $this->artisan('parqbridge:export keys_test --single-pass')->assertSuccessful();
        $this->artisan('parqbridge:export keys_test --single-pass --managed')->assertFailed();
    }

    public function test_invalid_encoding_stops_and_cleans_up(): void
    {
        $before = glob(sys_get_temp_dir().'/parqbridge-*');
        DB::table('sample')->where('id', 5)->update(['label' => "secret\xff"]);
        try {
            app(Exporter::class)->export('sample');
            $this->fail('Should reject invalid text');
        } catch (RuntimeException $e) {
            $this->assertStringContainsString('label', $e->getMessage());
            $this->assertStringNotContainsString('secret', $e->getMessage());
        }
        $this->assertSame([], Storage::disk('exports')->allFiles());
        $this->assertSame($before, glob(sys_get_temp_dir().'/parqbridge-*'));
    }

    public function test_rejected_upload_is_a_failure(): void
    {
        Storage::set('refused', new class
        {
            public function writeStream($path, $stream): bool
            {
                return false;
            }

            public function delete($path): bool
            {
                return true;
            }
        });
        $this->artisan('parqbridge:export sample --disk=refused')->assertFailed();
        $this->artisan('parqbridge:export-all --disk=refused')->assertFailed();
    }

    public function test_short_and_modified_uploads_are_rejected(): void
    {
        $disk = new class(Storage::disk('exports'))
        {
            public bool $truncate = true;

            public function __construct(private $local) {}

            public function __call($method, $args)
            {
                return $this->local->$method(...$args);
            }

            public function writeStream($path, $resource)
            {
                $contents = stream_get_contents($resource);
                $contents[0] = 'X';

                return $this->local->put($path, $this->truncate ? substr($contents, 0, -1) : $contents);
            }
        };
        Storage::set('modified', $disk);
        $this->artisan('parqbridge:export sample --disk=modified')->assertFailed();
        $disk->truncate = false;
        $this->artisan('parqbridge:export sample --disk=modified')->assertFailed();
        $this->assertEmpty($disk->allFiles());
    }

    public function test_writer_failures_and_resource_limits(): void
    {
        $this->artisan('parqbridge:export sample --limit=0')->assertFailed();
        $this->artisan('parqbridge:export sample --writer=unknown')->assertFailed();
        config(['parqbridge.custom_command' => 'printf PAR1 > {output} < {input}']);
        $this->artisan('parqbridge:export sample --writer=custom')->assertFailed();
        config(['parqbridge.timeout' => 1, 'parqbridge.custom_command' => 'sleep 3 && cat {input} > {output}']);
        $this->artisan('parqbridge:export sample --writer=custom')->assertFailed();
        config(['parqbridge.batch_bytes' => 4]);
        $this->artisan('parqbridge:export sample')->assertFailed();
        $this->assertEmpty(Storage::disk('exports')->allFiles());
    }

    public function test_custom_writer_and_verify(): void
    {
        $py = escapeshellarg(config('parqbridge.pyarrow_python'));
        $code = escapeshellarg('import pyarrow.json as j, pyarrow.parquet as p, sys;p.write_table(j.read_json(sys.argv[1]),sys.argv[2])');
        config(['parqbridge.custom_command' => "$py -c $code {input} {output}"]);
        $result = app(Exporter::class)->export('sample', ['writer' => 'custom', 'columns' => ['id', 'label']]);
        $path = $result['path'];
        $this->artisan("parqbridge:verify $path")->assertSuccessful();
        Storage::disk('exports')->put($path, 'PAR1');
        $this->artisan("parqbridge:verify $path")->assertFailed();
    }

    public function test_cli_precedence_and_dry_run(): void
    {
        config(['parqbridge.export.include' => ['ignored'], 'parqbridge.export.exclude' => ['sample']]);
        $this->artisan('parqbridge:export-all --include=sample --exclude=ignored --dry-run')->assertSuccessful();
        $this->assertEmpty(Storage::disk('exports')->allFiles());
        $this->artisan('parqbridge:export-all --include=sample --exclude=ignored')->assertSuccessful();
        $this->assertCount(1, Storage::disk('exports')->allFiles());
        $this->artisan('parqbridge:export sample --managed --where=id=1')->assertFailed();
        $this->artisan('parqbridge:setup --duckdb --dry-run')->assertSuccessful();
    }
}
