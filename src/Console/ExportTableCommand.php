<?php

namespace ParqBridge\Console;

use ParqBridge\Exporter;

class ExportTableCommand extends Command
{
    protected $signature = 'parqbridge:export {table}
        {--connection=} {--disk=} {--output=} {--limit=} {--columns=} {--exclude=}
        {--filter=* : JSON [column,operator,value]} {--where= : Deprecated trusted CLI SQL}
        {--key= : Comma-separated unique cursor} {--single-pass} {--writer=} {--compression=}
        {--managed} {--queue=} {--incremental=} {--overlap=} {--partition-by=} {--partition=}
        {--part-rows=} {--part-bytes=} {--compact} {--dataset=} {--dry-run}';

    protected $description = 'Export a table to Parquet or start a managed dataset';

    public function handle(Exporter $exporter): int
    {
        return $this->attempt(function () use ($exporter) {
            $o = [];
            foreach (['connection', 'disk', 'output', 'limit', 'writer', 'compression', 'incremental', 'overlap', 'partition-by', 'partition', 'part-rows', 'part-bytes', 'where', 'dataset'] as $name) {
                if ($this->option($name) !== null) {
                    $o[str_replace('-', '_', $name)] = $this->option($name);
                }
            }
            foreach (['columns', 'exclude', 'key'] as $name) {
                if ($this->option($name) !== null) {
                    $o[$name] = $this->csv($this->option($name));
                    if (! $o[$name]) {
                        throw new \InvalidArgumentException("Empty --$name.");
                    }
                }
            }
            if (isset($o['where'])) {
                $this->warn('Raw SQL is deprecated. Use --filter with a JSON array.');
                $o['trusted_cli'] = true;
            }
            $o['filters'] = array_map(fn ($f) => json_decode($f, true, flags: JSON_THROW_ON_ERROR), $this->option('filter'));
            $o['queue'] = $this->queueName();
            $o['managed'] = $this->option('managed') || isset($o['part_rows']) || isset($o['part_bytes']);
            $o['compact'] = $this->option('compact');
            $o['single_pass'] = $this->option('single-pass');
            $o['dry_run'] = $this->option('dry-run');

            return $this->reportResult($exporter->export($this->argument('table'), $o));
        });
    }
}
