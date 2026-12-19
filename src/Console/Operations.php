<?php

namespace ParqBridge\Console;

use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;
use Illuminate\Support\Str;
use ParqBridge\Datasets;
use ParqBridge\Exporter;
use ParqBridge\Options;
use ParqBridge\Run;
use ParqBridge\Runs;
use ParqBridge\Storage;
use ParqBridge\Writer;

final class Operations extends Command
{
    public const COMMANDS = [
        'run' => ['{profile} {--queue=} {--dry-run}', 'Execute a named export profile'],
        'resume' => ['{id} {--queue=}', 'Continue an interrupted run'],
        'cancel' => ['{id}', 'Stop a run and release its dataset'],
        'compact' => ['{id}', 'Publish a compacted copy of a completed dataset'],
        'status' => ['{id?} {--batch=}', 'Show recent runs or one checkpoint history'],
        'verify' => ['{target} {--disk=}', 'Read back a parquet path or a completed run ID'],
        'doctor' => ['{--disk=} {--writer=} {--connection=}', 'Check Python, codecs, database and storage'],
        'datasets' => ['{--table=}', 'List dataset definitions and active runs'],
        'inspect' => ['{id} {--compare=}', 'Inspect a dataset and compare schema and partition counts'],
        'prune' => ['{--days=7} {--apply}', 'Preview or remove cancelled runs and superseded files'],
    ];

    public function __construct(private string $action)
    {
        [$args,$this->description] = self::COMMANDS[$action];
        $this->signature = "parqbridge:$action $args";
        parent::__construct();
    }

    public function handle(Runs $runs, Exporter $exporter): int
    {
        return $this->attempt(function () use ($runs, $exporter) {
            $result = match ($this->action) {
                'run' => $exporter->profile($this->argument('profile'), array_filter(['queue' => $this->queueName(), 'dry_run' => $this->option('dry-run')])),
                'resume' => $runs->resume($this->argument('id'), $this->queueName()),
                'cancel' => $runs->cancel($this->argument('id')),
                'compact' => $runs->compact($this->argument('id')),
                'status' => $this->status(),
                'verify' => $this->verify($runs),
                'doctor' => $this->doctor(),
                'datasets' => app(Datasets::class)->listing($this->option('table')),
                'inspect' => app(Datasets::class)->inspect($this->argument('id'), $this->option('compare')),
                'prune' => $this->prune(),
            };

            return $this->reportResult($result);
        });
    }

    private function status(): array
    {
        if ($id = $this->argument('id')) {
            $run = Run::findOrFail($id);

            return $run->summary() + ['history' => $run->state['history']];
        }

        return Run::when($this->option('batch'), fn ($q, $id) => $q->where('batch', $id))->latest('updated_at')->limit(30)->get()->map->summary()->all();
    }

    private function verify(Runs $runs): array
    {
        $target = $this->argument('target');
        if (Str::isUuid($target)) {
            return $runs->verify($target);
        }

        return (new Writer(Options::resolve(array_filter(['disk' => $this->option('disk')]))))->verify($target);
    }

    private function doctor(): array
    {
        $o = Options::resolve(array_filter(['disk' => $this->option('disk'), 'writer' => $this->option('writer'), 'connection' => $this->option('connection')]));
        $db = DB::connection($o['connection']);
        $db->getPdo();
        $writer = new Writer($o, [['name' => 'probe', 'type' => 'int64', 'nullable' => false]]);
        $versions = $writer->doctor();
        $disk = Storage::disk($o['disk']);
        $path = $o['output'].'/probe-'.Str::uuid().'.parquet';
        try {
            $writer->write($path, [$writer->encode((object) ['probe' => 1], 1)]);
            $writer->verify($path);
        } finally {
            if (! $disk->delete($path)) {
                throw new \RuntimeException('Probe cleanup failed.');
            }
        }

        return $versions + ['driver' => $db->getDriverName(), 'disk' => $o['disk'], 'managed' => Schema::hasTable('parqbridge_runs')];
    }

    private function prune(): array
    {
        $days = filter_var($this->option('days'), FILTER_VALIDATE_INT);
        if ($days < 1) {
            throw new \InvalidArgumentException('Retention must be at least one day.');
        }
        $count = 0;
        foreach (Run::whereIn('status', ['completed', 'cancelled'])->where('updated_at', '<', now()->subDays($days))->lazyById(50) as $run) {
            $state = $run->state;
            if ($run->status === 'completed' && empty($state['obsolete'])) {
                continue;
            }
            $count++;
            if (! $this->option('apply')) {
                continue;
            }
            $disk = Storage::disk($state['options']['disk']);
            if (! str_ends_with($state['root'], '/'.$run->id)) {
                throw new \RuntimeException('Unexpected run path.');
            }
            if ($run->status === 'cancelled') {
                if (! $disk->deleteDirectory($state['root'])) {
                    throw new \RuntimeException('Directory cleanup failed.');
                }
                $run->delete();
            } else {
                foreach ($state['obsolete'] as $path) {
                    if (! str_starts_with($path, $state['root'].'/') || ! $disk->delete($path)) {
                        throw new \RuntimeException('Part cleanup failed.');
                    }
                }
                unset($state['obsolete']);
                $run->update(['state' => $state]);
            }
        }

        return ['eligible' => $count, 'applied' => $this->option('apply')];
    }
}
