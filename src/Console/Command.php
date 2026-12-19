<?php

namespace ParqBridge\Console;

use Illuminate\Database\QueryException;

abstract class Command extends \Illuminate\Console\Command
{
    protected function csv(?string $value): array
    {
        return array_values(array_filter(array_map('trim', explode(',', $value ?? '')), fn ($s) => $s !== ''));
    }

    protected function queueName(): ?string
    {
        return $this->option('queue') ?: ($this->input->hasParameterOption('--queue') ? 'default' : null);
    }

    protected function reportResult(array $result): int
    {
        $this->line(json_encode($result, JSON_THROW_ON_ERROR | JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES));
        if (! empty($result['path'])) {
            $this->line($result['path']);
        }

        return self::SUCCESS;
    }

    protected function attempt(callable $fn): int
    {
        try {
            return $fn();
        } catch (\Throwable $e) {
            $this->error($e instanceof QueryException ? 'Database operation failed. Check connection, migrations and column types.' : $e->getMessage());

            return self::FAILURE;
        }
    }
}
