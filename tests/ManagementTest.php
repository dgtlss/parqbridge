<?php

namespace ParqBridge\Tests;

use Illuminate\Console\Scheduling\Schedule;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Queue;
use Illuminate\Support\Facades\Storage;
use Illuminate\Support\Str;
use ParqBridge\Datasets;
use ParqBridge\Exporter;
use ParqBridge\Run;
use ParqBridge\Runs;

class ManagementTest extends TestCase
{
    public function test_null_and_reserved_partition_values_are_distinct(): void
    {
        DB::table('sample')->where('id', 1)->update(['region' => null]);
        DB::table('sample')->where('id', 2)->update(['region' => '__NULL__']);
        $result = app(Exporter::class)->export('sample', ['partition_by' => 'region', 'part_rows' => 10]);
        $totals = app(Datasets::class)->inspect($result['id'])['partitions'];
        $this->assertSame(1, $totals['region=__NULL__/']['rows']);
        $this->assertSame(1, $totals['region=%5F_NULL__/']['rows']);
        $this->assertSame(5, array_sum(array_column($totals, 'rows')));
    }

    public function test_schedule_is_registered_with_overlap_protection(): void
    {
        config(['parqbridge.profiles.nightly' => ['table' => 'sample', 'schedule' => '30 1 * * *']]);
        $events = app(Schedule::class)->events();
        $event = collect($events)->first(fn ($e) => str_contains($e->command, 'parqbridge:run'));
        $this->assertNotNull($event);
        $this->assertTrue($event->withoutOverlapping);
        $this->assertSame('30 1 * * *', $event->expression);
    }

    public function test_dataset_inspection_and_immutable_compaction(): void
    {
        $first = app(Exporter::class)->export('sample', ['partition_by' => 'region']);
        $next = app(Runs::class)->compact($first['id']);
        $view = app(Datasets::class)->inspect($next['id'], $first['id']);
        $this->assertSame(0, $view['changes']['rows']);
        $this->assertSame(2, $view['partitions']['region=a%2Fb/']['rows']);
        $this->assertSame(3, $view['partitions']['region=west/']['rows']);
        $this->assertSame(2, app(Datasets::class)->listing('sample')[0]->runs);
        $this->assertNotSame($first['path'], $next['path']);
        $this->artisan('parqbridge:datasets')->assertSuccessful();
        $this->artisan('parqbridge:inspect '.$next['id'].' --compare='.$first['id'])->assertSuccessful();
        $this->artisan('parqbridge:verify '.$first['id'])->assertSuccessful();
    }

    public function test_resume_after_expired_lease_with_unrecorded_part(): void
    {
        Queue::fake();
        $id = app(Exporter::class)->export('sample', ['queue' => 'warehouse'])['id'];
        $run = Run::findOrFail($id);
        $run->update(['lease' => (string) Str::uuid(), 'expires' => time() - 1, 'status' => 'running']);
        Storage::disk('exports')->put($run->state['root'].'/part-00000000.parquet', 'incomplete');
        app(Runs::class)->execute($id);
        $this->assertSame(5, app(Runs::class)->verify($id)['rows']);
        $this->assertCount(4, Storage::disk('exports')->allFiles());
    }

    public function test_retry_only_failed_tables(): void
    {
        DB::statement('create table bad (id integer primary key, value text)');
        DB::table('bad')->insert(['value' => "oops\xff"]);
        $this->artisan('parqbridge:export-all --managed')->assertFailed();
        $batch = Run::where('status', 'failed')->firstOrFail()->batch;
        $ok = Run::where('source', 'sample')->firstOrFail()->summary();
        DB::table('bad')->update(['value' => 'fixed']);
        $this->artisan('parqbridge:export-all --retry-failed='.$batch)->assertSuccessful();
        $this->assertSame(2, Run::where('status', 'completed')->count());
        $this->assertSame($ok['path'], Run::where('source', 'sample')->firstOrFail()->summary()['path']);
    }

    public function test_incremental_drift_requires_new_baseline(): void
    {
        $this->artisan('parqbridge:export sample --incremental=id')->assertSuccessful();
        DB::statement('alter table sample add column tag text');
        $this->artisan('parqbridge:export sample --incremental=id')->assertFailed();
        $this->artisan('parqbridge:export sample --incremental=id --dataset=next')->assertSuccessful();
    }
}
