<?php

namespace ParqBridge;

use Illuminate\Contracts\Bus\Dispatcher;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Str;
use ParqBridge\Events\ExportEvent;
use RuntimeException;

final class Runs
{
    private function dataset(string $series)
    {
        return DB::table('parqbridge_datasets')->where('series', $series);
    }

    public function start(Source $source): array
    {
        $o = $source->options;
        $scope = array_intersect_key($o, array_flip(['connection', 'output', 'disk', 'profile', 'filters', 'incremental', 'key', 'partition_by', 'partition', 'columns', 'exclude', 'types', 'dataset']));
        $scope = array_filter($scope, fn ($value) => $value !== [] && $value !== null);
        ksort($scope);
        $series = hash('sha256', json_encode([$source->table, $scope], JSON_THROW_ON_ERROR));

        $id = (string) Str::uuid();
        $run = DB::transaction(function () use ($source, $o, $series, $id) {
            $dataset = $this->dataset($series)->lockForUpdate()->first();
            if ($dataset?->active) {
                throw new RuntimeException('An unfinished run exists. Resume or cancel '.$dataset->active);
            }
            if (! $dataset) {
                DB::table('parqbridge_datasets')->insert(['series' => $series]);
            }
            $this->dataset($series)->update(['active' => $id]);
            if ($dataset?->fingerprint && $dataset->fingerprint !== $source->fingerprint) {
                throw new RuntimeException('Schema changed. Start a new dataset baseline.');
            }
            $upper = $source->upper();
            $cursor = $dataset?->watermark ? json_decode($dataset->watermark, true, flags: JSON_THROW_ON_ERROR) : null;
            $since = null;
            $advance = true;
            if (isset($o['overlap']) && $cursor) {
                if (! is_string($cursor[0]) || ! preg_match('/^\d{4}-\d\d-\d\d[ T]/', $cursor[0])) {
                    throw new RuntimeException('Overlap requires a timestamp.');
                }
                $advance = $upper && $source->hasNewRows($cursor, $upper);
                $instant = new \DateTimeImmutable($cursor[0]);
                $since = $instant->modify('-'.$o['overlap'].' seconds')->format(preg_match('/(?:Z|[+-]\d\d(?::?\d\d)?)$/', $cursor[0]) ? 'Y-m-d H:i:sP' : 'Y-m-d H:i:s');
                $cursor = null;
            }

            return Run::create(['id' => $id, 'source' => $source->table, 'series' => $series, 'batch' => $o['batch'] ?? null, 'status' => 'pending', 'state' => [
                'root' => $o['output'].'/'.$source->table.'/'.$id, 'schema' => $source->schema, 'fingerprint' => $source->fingerprint,
                'options' => $o, 'cursor' => $cursor, 'since' => $since, 'advance' => $advance, 'upper' => $upper, 'parts' => [], 'page' => 0, 'generation' => 0, 'done' => false, 'history' => [],
            ]]);
        });

        return $this->launch($run);
    }

    private function launch(Run $run): array
    {
        if (! empty($run->state['options']['queue'])) {
            $this->dispatch($run);
        } else {
            $this->execute($run->id);
        }

        return $run->refresh()->summary();
    }

    private function dispatch(Run $run): void
    {
        $state = $run->state;
        $job = new ExportJob($run->id, $state['page'], $state['generation']);
        app(Dispatcher::class)->dispatch($job->onQueue($state['options']['queue'])->afterCommit());
    }

    public function resume(string $id, ?string $queue = null): array
    {
        $run = DB::transaction(function () use ($id, $queue) {
            $run = Run::lockForUpdate()->findOrFail($id);
            if (in_array($run->status, ['completed', 'cancelled']) || $run->expires > time()) {
                throw new RuntimeException('Run is terminal or still leased.');
            }
            $s = $run->state;
            $s['generation']++;
            if ($queue !== null) {
                $s['options']['queue'] = $queue;
            }
            $run->update(['state' => $s, 'lease' => null, 'expires' => 0, 'status' => 'pending']);

            return $run;
        });

        return $this->launch($run);
    }

    public function cancel(string $id): array
    {
        return DB::transaction(function () use ($id) {
            $run = Run::lockForUpdate()->findOrFail($id);
            if (in_array($run->status, ['completed', 'publishing']) || $run->stage === 'publish') {
                throw new RuntimeException('Publication already started. Resume to reconcile.');
            }
            $run->update(['status' => 'cancelled', 'lease' => null, 'expires' => 0]);
            $this->dataset($run->series)->where('active', $id)->update(['active' => null]);

            return $run->summary();
        });
    }

    private function save(Run $run, array $values): void
    {
        // Fence stale workers and cancellation at each durable boundary.
        $run->fill($values);
        $update = $run->getDirty();
        if (! $update) {
            return;
        }
        if (Run::whereKey($run->id)->where('lease', $run->getOriginal('lease'))->update($update) !== 1) {
            throw new RuntimeException('Run lease lost.');
        }
        $run->syncOriginal();
    }

    public function execute(string $id, bool $queued = false, ?int $page = null, ?int $generation = null): void
    {
        $token = (string) Str::uuid();
        $run = DB::transaction(function () use ($id, $token, $page, $generation) {
            $run = Run::lockForUpdate()->findOrFail($id);
            if (in_array($run->status, ['completed', 'cancelled']) || $run->expires > time()) {
                return null;
            }
            $s = $run->state;
            if ($page !== null && ($page !== $s['page'] || $generation !== $s['generation'])) {
                return null;
            }
            $s['history'][] = ['at' => now()->toIso8601String(), 'page' => $s['page'], 'stage' => $run->stage];
            $run->update(['state' => $s, 'lease' => $token, 'expires' => time() + $s['options']['timeout'] + 90, 'attempts' => $run->attempts + 1, 'status' => 'running']);

            return $run;
        });
        if (! $run) {
            return;
        }
        $s = $run->state;
        $o = $s['options'];
        $heartbeat = function () use ($run, $o, $token) {
            if (! Run::whereKey($run->id)->where('lease', $token)->exists()) {
                throw new RuntimeException('Cancelled or expired.');
            }
            $this->save($run, ['expires' => time() + $o['timeout'] + 90]);
        };
        try {
            if (($run->attempts === 1 || $run->stage === 'publish' || ($s['generation'] > 0 && ($s['verified_generation'] ?? 0) !== $s['generation'])) && ! empty($s['parts']) && ! isset($s['compacted_from'])) {
                foreach ($s['parts'] as $part) {
                    $heartbeat();
                    Storage::check(Storage::disk($o['disk']), $part, $o['verify_upload']);
                }
                $s['verified_generation'] = $s['generation'];
                $this->save($run, ['state' => $s]);
            }
            if (! isset($s['compacted_from']) && $run->stage !== 'publish') {
                $source = new Source($run->source, $o);
                if ($s['fingerprint'] !== $source->fingerprint) {
                    throw new RuntimeException('Source schema changed since start.');
                }
                while (! $s['done']) {
                    $this->save($run, ['stage' => 'convert']);
                    $s = Parts::page($run, $source, $heartbeat);
                    $this->save($run, ['state' => $s, 'rows' => array_sum(array_column($s['parts'], 'rows')), 'bytes' => array_sum(array_column($s['parts'], 'bytes'))]);
                    event(new ExportEvent('progress', $run->summary()));
                    if ($queued && ! $s['done'] && config('queue.default') !== 'sync') {
                        $this->save($run, ['lease' => null, 'expires' => 0, 'status' => 'pending']);
                        $this->dispatch($run);

                        return;
                    }
                }
            }
            if ((! empty($o['compact']) || isset($s['compacted_from'])) && empty($s['consolidated'])) {
                $this->save($run, ['stage' => 'compact']);
                $before = $s['parts'];
                $s = Parts::consolidate($s, $heartbeat);
                if (! isset($s['compacted_from'])) {
                    $s['obsolete'] = array_column($before, 'path');
                }
                $s['consolidated'] = true;
                $this->save($run, ['state' => $s, 'bytes' => array_sum(array_column($s['parts'], 'bytes'))]);
            }
            $heartbeat();
            if ($run->stage !== 'publish' && ! isset($s['compacted_from']) && (new Source($run->source, $o))->fingerprint !== $s['fingerprint']) {
                throw new RuntimeException('Source schema changed during export.');
            }
            $this->save($run, ['stage' => 'publish', 'status' => 'publishing']);
            $this->publish($run);
        } catch (\Throwable $e) {
            if (Run::whereKey($id)->where('lease', $token)->update(['status' => 'failed', 'lease' => null, 'expires' => 0])) {
                event(new ExportEvent('failed', $run->refresh()->summary()));
            }
            throw $e;
        }
        event(new ExportEvent('completed', $run->refresh()->summary()));
    }

    private function publish(Run $run): void
    {
        $s = $run->state;
        $disk = Storage::disk($s['options']['disk']);
        // A checkpoint may outlive its object (storage lifecycle or interrupted upload).
        foreach ($s['parts'] as $part) {
            Storage::check($disk, $part, false);
        }
        $path = $s['root'].'/manifest.json';
        $manifest = ['version' => 2, 'id' => $run->id, 'source' => $run->source, 'rows' => $run->rows, 'bytes' => $run->bytes, 'schema' => $s['schema'], 'parts' => $s['parts'], 'compacted_from' => $s['compacted_from'] ?? null];
        $json = json_encode($manifest, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES);
        if (! $disk->put($path, $json) || $disk->get($path) !== $json) {
            throw new RuntimeException('Manifest publication failed.');
        }
        DB::transaction(function () use ($run, $s) {
            $dataset = $this->dataset($run->series)->where('active', $run->id);
            $update = ['active' => null];
            if (isset($s['options']['incremental']) && $run->rows && $s['advance'] && ! isset($s['compacted_from'])) {
                $update['fingerprint'] = $s['fingerprint'];
                $update['watermark'] = json_encode($s['cursor'], JSON_THROW_ON_ERROR);
            }
            if ($dataset->update($update) !== 1) {
                throw new RuntimeException('Dataset no longer owned by this run.');
            }
            $this->save($run, ['status' => 'completed', 'stage' => 'done', 'lease' => null, 'expires' => 0]);
        });
    }

    public function compact(string $id): array
    {
        $original = Run::findOrFail($id);
        if ($original->status !== 'completed') {
            throw new RuntimeException('Only published runs can be compacted.');
        }
        $s = $original->state;
        $new = (string) Str::uuid();
        $s['root'] = $s['options']['output'].'/'.$original->source.'/'.$new;
        $s['compacted_from'] = $id;
        $s['history'] = [];
        unset($s['obsolete'],$s['consolidated'],$s['options']['queue']);
        $run = DB::transaction(function () use ($original, $new, $s) {
            if (! $this->dataset($original->series)->whereNull('active')->update(['active' => $new])) {
                throw new RuntimeException('Dataset busy.');
            }

            return Run::create(['id' => $new, 'series' => $original->series, 'source' => $original->source, 'rows' => $original->rows, 'bytes' => $original->bytes, 'status' => 'pending', 'state' => $s]);
        });

        return $this->launch($run);
    }

    public function verify(string $id): array
    {
        $run = Run::findOrFail($id);
        if ($run->status !== 'completed') {
            throw new RuntimeException('Run is incomplete.');
        }
        $s = $run->state;
        $manifest = json_decode(Storage::disk($s['options']['disk'])->get($s['root'].'/manifest.json'), true, flags: JSON_THROW_ON_ERROR);
        if ($manifest['id'] !== $id || $manifest['schema'] !== $s['schema'] || $manifest['parts'] !== $s['parts'] || $manifest['rows'] !== $run->rows || $manifest['bytes'] !== $run->bytes) {
            throw new RuntimeException('Manifest mismatch.');
        }
        $writer = new Writer($s['options'], $s['schema']);
        foreach ($s['parts'] as $part) {
            $writer->verify($part['path'], $part);
        }

        return $run->summary();
    }
}
