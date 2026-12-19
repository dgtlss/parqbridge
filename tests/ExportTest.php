<?php

namespace ParqBridge\Tests;

use Illuminate\Support\Facades\Storage;
use ParqBridge\Exporter;
use ParqBridge\Run;
use ParqBridge\Runs;
use PHPUnit\Framework\Attributes\DataProvider;

class ExportTest extends TestCase
{
    public static function writers(): array
    {
        return [['pyarrow', 'jsonl'], ['pyarrow', 'tsv'], ['duckdb', 'jsonl'], ['duckdb', 'tsv']];
    }

    #[DataProvider('writers')]
    public function test_round_trip($writer, $transport): void
    {
        $result = app(Exporter::class)->export('sample', compact('writer', 'transport'));
        [$schema,$rows] = $this->read($result['path']);
        $this->assertSame(5, $result['rows']);
        $this->assertSame(['TWFu', '', null, 'hello', 'Edale'], array_column($rows, 1));
        $this->assertSame(['optional', 'BIGINT'], $schema[2]);
        $this->assertSame(['stamp', 'TIMESTAMP'], $schema[3]);
    }

    public function test_profile(): void
    {
        config(['parqbridge.profiles.demo' => ['table' => 'sample', 'incremental' => 'stamp', 'partition_by' => 'region']]);
        $this->artisan('parqbridge:run demo')->assertSuccessful();
        $r = Run::firstOrFail();
        $this->assertSame(5, $r->rows);
        $this->assertSame('completed', $r->status);
        $this->assertCount(5, $r->state['parts']);
        $this->artisan('parqbridge:verify '.$r->id)->assertSuccessful();
        $this->assertSame(2, app(Runs::class)->compact($r->id)['parts']);
        $this->assertSame(0, app(Exporter::class)->profile('demo')['rows']);
    }

    public function test_commands(): void
    {
        $this->artisan('parqbridge:tables')->expectsOutput('sample')->assertSuccessful();
        $this->artisan('parqbridge:export sample --limit=3 --columns=id,label')->assertSuccessful();
        $this->artisan('parqbridge:doctor')->assertSuccessful();
        $this->artisan('parqbridge:status')->assertSuccessful();
        $this->assertCount(1, Storage::disk('exports')->allFiles());
    }
}
