<?php

namespace ParqBridge\Tests;

use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Facades\Storage;
use ParqBridge\Exporter;
use ParqBridge\ExportJob;
use ParqBridge\Run;
use ParqBridge\Runs;

class RunTest extends TestCase
{
    private function start(array $options = []): Run
    {
        $id = app(Exporter::class)->export('sample', $options + ['queue' => 'warehouse', 'incremental' => 'stamp'])['id'];

        return Run::findOrFail($id);
    }

    public function test_queue_pins_upper_bound_and_rejects_overlap(): void
    {
        Queue::fake();
        $run = $this->start();
        Queue::assertPushedOn('warehouse', ExportJob::class);
        $this->artisan('parqbridge:export sample --incremental=stamp')->assertFailed();
        DB::table('sample')->insert(['stamp' => '2026-12-01 00:00:00']);
        $job = Queue::pushed(ExportJob::class)->first();
        $job->handle(app(Runs::class));
        $job->handle(app(Runs::class));
        $this->assertSame(5, $run->refresh()->rows);
        $this->assertSame(1, app(Exporter::class)->export('sample', ['incremental' => 'stamp'])['rows']);
        DB::table('sample')->where('id', 2)->update(['stamp' => '2026-12-02 00:00:00']);
        $this->assertSame(1, app(Exporter::class)->export('sample', ['incremental' => 'stamp'])['rows']);
    }

    public function test_worker_page_recovery_schema_drift_and_cancel(): void
    {
        config(['queue.default' => 'database']);
        Queue::fake();
        $r = $this->start();
        $job = Queue::pushed(ExportJob::class)->first();
        $job->handle(app(Runs::class));
        $job->handle(app(Runs::class));
        $this->assertSame(2, $r->refresh()->rows);
        DB::statement('alter table sample add column changed text');
        $this->expectExceptionMessage('schema changed');
        try {
            app(Runs::class)->execute($r->id);
        } finally {
            $this->assertSame('failed', $r->refresh()->status);
            $this->artisan('parqbridge:cancel '.$r->id)->assertSuccessful();
            $this->assertNull(DB::table('parqbridge_datasets')->value('watermark'));
            $this->travel(8)->days();
            $this->artisan('parqbridge:prune')->assertSuccessful();
            $this->assertSame(1, Run::count());
            $this->artisan('parqbridge:prune --apply')->assertSuccessful();
            $this->assertSame(0, Run::count());
        }
    }

    public function test_failure_after_upload_and_during_manifest_can_resume(): void
    {
        $disk = new class(Storage::disk('exports'))
        {
            public int $writes = 0;

            public bool $refuse = true;

            public function __construct(public $disk) {}

            public function __call($method, $arguments)
            {
                return $this->disk->$method(...$arguments);
            }

            public function writeStream($path, $stream)
            {
                $ok = $this->disk->writeStream($path, $stream);
                if (++$this->writes === 2) {
                    throw new \RuntimeException('simulated interruption');
                }

                return $ok;
            }

            public function put($path, $value)
            {
                return ! $this->refuse && $this->disk->put($path, $value);
            }
        };
        Storage::set('broken', $disk);
        $this->artisan('parqbridge:export sample --incremental=id --disk=broken')->assertFailed();
        $run = Run::firstOrFail();
        $this->assertSame(2, $run->rows);
        $this->artisan('parqbridge:resume '.$run->id)->assertFailed();
        $this->assertSame(5, $run->refresh()->rows);
        $this->assertNull(DB::table('parqbridge_datasets')->value('watermark'));
        $this->artisan('parqbridge:cancel '.$run->id)->assertFailed();
        $disk->refuse = false;
        $this->artisan('parqbridge:resume '.$run->id)->assertSuccessful();
        $this->assertSame('[5]', DB::table('parqbridge_datasets')->value('watermark'));
        $this->assertSame(4, $disk->writes);
        $this->assertCount(4, $disk->allFiles());
        $ids = [];
        foreach ($run->refresh()->state['parts'] as $part) {
            array_push($ids, ...array_column($this->read($part['path'])[1], 0));
        }
        $this->assertSame([1, 2, 3, 4, 5], $ids);
    }

    public function test_temporal_partitions_overlap_and_compaction(): void
    {
        $o = ['incremental' => 'stamp', 'overlap' => 120, 'partition_by' => 'stamp', 'partition' => 'day', 'compact' => true];
        $result = app(Exporter::class)->export('sample', $o);
        $this->assertSame(1, $result['parts']);
        $run = Run::findOrFail($result['id']);
        $this->assertStringContainsString('year=2026/month=12/day=01/', $run->state['parts'][0]['path']);
        $this->assertSame(5, app(Exporter::class)->export('sample', $o)['rows']);
        Storage::disk('exports')->put($run->state['parts'][0]['path'], 'truncated');
        $this->artisan('parqbridge:verify '.$run->id)->assertFailed();
    }

    public function test_same_second_files_are_distinct_and_keyless_options_rejected(): void
    {
        $this->freezeTime();
        $this->artisan('parqbridge:export sample')->assertSuccessful();
        $this->artisan('parqbridge:export sample')->assertSuccessful();
        $this->assertCount(2, Storage::disk('exports')->allFiles());
        $this->artisan('parqbridge:export sample --key=label')->assertFailed();
    }
}
