<?php

namespace ParqBridge\Console;

use ParqBridge\Schema\SchemaInferrer;

class ListTablesCommand extends Command
{
    protected $signature = 'parqbridge:tables {--connection=}';

    protected $description = 'List available source tables';

    public function handle(): int
    {
        return $this->attempt(function () {
            foreach (SchemaInferrer::tables($this->option('connection') ?: config('parqbridge.connection')) as $table) {
                $this->line($table);
            }

            return self::SUCCESS;
        });
    }
}
