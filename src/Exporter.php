<?php

namespace ParqBridge;

use Illuminate\Support\Str;
use ParqBridge\Events\ExportEvent;
use RuntimeException;

final class Exporter
{
    public function export(string $table, array $options = []): array
    {
        $o = Options::resolve($options);
        if (isset($o['where']) && empty($o['trusted_cli'])) {
            throw new RuntimeException('Use structured filters.');
        }
        $source = new Source($table, $o);
        Storage::disk($o['disk']);
        if (! empty($o['dry_run'])) {
            return ['source' => $table, 'disk' => $o['disk'], 'output' => $o['output'], 'schema' => $source->schema, 'order' => $source->keys, 'managed' => Options::managed($o), 'writer' => $o['writer'], 'limit' => $o['limit'] ?? null];
        }
        if (Options::managed($o)) {
            return app(Runs::class)->start($source);
        }
        $writer = new Writer($o, $source->schema);
        $start = microtime(true);
        $id = (string) Str::uuid();
        $info = ['id' => $id, 'source' => $table];
        $path = $o['output'].'/'.$table.'-'.now()->format('Ymd_His').'-'.$id.'.parquet';
        $input = (function () use ($source, $writer, $o, $info) {
            $n = 0;
            foreach ($source->rows(null, $source->upper(), $o['limit'] ?? PHP_INT_MAX) as $row) {
                yield $writer->encode($row, ++$n);
                if ($n % $o['chunk_size'] === 0) {
                    event(new ExportEvent('progress', $info + ['rows' => $n]));
                }
            }
        })();
        try {
            $result = $writer->write($path, $input);
        } catch (\Throwable $e) {
            try {
                Storage::disk($o['disk'])->delete($path);
            } catch (\Throwable) {
            }
            event(new ExportEvent('failed', $info));
            throw $e;
        }
        $result += $info + ['status' => 'completed', 'elapsed_seconds' => round(microtime(true) - $start, 3)];
        event(new ExportEvent('completed', $result));

        return $result;
    }

    public function profile(string $name, array $overrides = []): array
    {
        $profile = config('parqbridge.profiles', [])[$name] ?? throw new RuntimeException('Unknown export profile.');
        if (isset($profile['where']) || isset($overrides['where'])) {
            throw new RuntimeException('Use structured filters for profiles.');
        }
        $table = $profile['table'];
        unset($profile['table'],$profile['schedule']);

        return $this->export($table, ['profile' => $name, 'managed' => true] + $overrides + $profile);
    }
}
