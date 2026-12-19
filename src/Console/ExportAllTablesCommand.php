<?php

namespace ParqBridge\Console;

use Illuminate\Support\Str;
use ParqBridge\Exporter;
use ParqBridge\Run;
use ParqBridge\Runs;
use ParqBridge\Schema\SchemaInferrer;

class ExportAllTablesCommand extends Command
{
    protected $signature = 'parqbridge:export-all {--include=} {--exclude=} {--disk=} {--output=} {--connection=} {--managed} {--queue=} {--retry-failed=} {--dry-run}';

    protected $description = 'Export selected tables, reporting failures per table';

    public function handle(Exporter $exporter, Runs $runs): int
    {
        return $this->attempt(function () use ($exporter, $runs) {
            $retry = $this->option('retry-failed');
            $connection = $this->option('connection') ?: config('parqbridge.connection');
            $batch = $retry ?: (string) Str::uuid();
            $root = trim($this->option('output') ?: config('parqbridge.output_directory'), '/').'/'.$batch;
            if ($retry) {
                if ($this->option('dry-run')) {
                    throw new \InvalidArgumentException('Retry cannot be combined with dry-run.');
                }
                $targets = Run::where('batch', $retry)->where('status', 'failed')->pluck('source', 'id')->all();
            } else {
                $list = fn ($key) => $this->csv($this->option($key)) ?: config("parqbridge.export.$key", []);
                $tables = SchemaInferrer::tables($connection);
                $include = $list('include');
                if (array_diff($include, $tables)) {
                    throw new \InvalidArgumentException('Unknown included table.');
                }
                $targets = array_diff($include ? array_intersect($tables, $include) : $tables, $list('exclude'));
            }
            $this->info("Batch $batch");
            $failed = 0;
            foreach ($targets as $id => $table) {
                $this->line($table);
                $failed += $this->attempt(function () use ($retry, $id, $runs, $table, $root, $batch, $connection, $exporter) {
                    return $this->reportResult($retry ? $runs->resume($id, $this->queueName()) : $exporter->export($table, [
                        'batch' => $batch, 'output' => $root, 'connection' => $connection ?: config('database.default'),
                        'disk' => $this->option('disk') ?: config('parqbridge.disk'),
                        'dry_run' => $this->option('dry-run'), 'queue' => $this->queueName(), 'managed' => $this->option('managed'),
                    ]));
                });
            }
            $this->line(count($targets)." tables, $failed failed.");
            if (! $retry) {
                $this->line($root);
            }

            return $failed ? self::FAILURE : self::SUCCESS;
        });
    }
}
