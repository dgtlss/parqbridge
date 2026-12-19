<?php

namespace ParqBridge\Console;

use Symfony\Component\Process\Process;

class SetupCommand extends Command
{
    protected $signature = 'parqbridge:setup {--python=} {--venv=} {--no-venv} {--write-env} {--upgrade} {--duckdb} {--dry-run}';

    protected $description = 'Prepare a Python environment for Parquet conversion';

    public function handle(): int
    {
        return $this->attempt(function () {
            $python = $this->option('python') ?: config('parqbridge.pyarrow_python', 'python3');
            $venv = $this->option('venv') ?: base_path('parqbridge-venv');
            $steps = [];
            if (! $this->option('no-venv')) {
                $steps[] = [$python, '-m', 'venv', $venv];
                $python = $venv.(PHP_OS_FAMILY === 'Windows' ? '/Scripts/python.exe' : '/bin/python');
            }
            $duck = $this->option('duckdb') || config('parqbridge.writer') === 'duckdb';
            $steps[] = array_values(array_filter([$python, '-m', 'pip', 'install', $this->option('upgrade') ? '--upgrade' : null, 'pyarrow>=21', $duck ? 'duckdb>=1.4' : null]));
            $steps[] = [$python, '-c', 'import pyarrow.parquet'.($duck ? ', duckdb' : '')];
            foreach ($steps as $step) {
                $process = new Process($step);
                $this->line($process->getCommandLine());
                if (! $this->option('dry-run')) {
                    $process->setTimeout(600)->mustRun();
                }
            }
            if (! $this->option('dry-run') && $this->option('write-env')) {
                $path = app()->environmentFilePath();
                $env = file_get_contents($path);
                if (preg_match('/^PARQBRIDGE_(?:PYTHON|WRITER)=/m', $env)) {
                    throw new \RuntimeException('Existing ParqBridge settings found. Update them manually.');
                }
                if (preg_match('/[\r\n"]/', $python)) {
                    throw new \InvalidArgumentException('Invalid executable path.');
                }
                $driver = $duck ? 'duckdb' : 'pyarrow';
                if (! file_put_contents($path, "\nPARQBRIDGE_PYTHON=\"$python\"\nPARQBRIDGE_WRITER=$driver\n", FILE_APPEND | LOCK_EX)) {
                    throw new \RuntimeException('Cannot update environment.');
                }
            }

            return self::SUCCESS;
        });
    }
}
