<?php

namespace ParqBridge;

use RuntimeException;
use Symfony\Component\Process\Process;

final class Writer
{
    public function __construct(private array $options, private array $schema = []) {}

    public function encode(object $row, int $number): string
    {
        $cells = [];
        foreach ($this->schema as $field) {
            $name = $field['name'];
            $value = $row->$name;
            if (is_resource($value)) {
                $value = stream_get_contents($value);
                if ($value === false) {
                    throw new RuntimeException("Unreadable $name at row $number.");
                }
            }
            if ($value !== null && $field['type'] === 'binary') {
                $value = base64_encode((string) $value);
            }
            if ($value instanceof \DateTimeInterface) {
                $value = $value->format($field['type'] === 'utc' ? 'Y-m-d H:i:s.uP' : 'Y-m-d H:i:s.u');
            }
            try {
                $cells[$name] = json_encode($value, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
            } catch (\JsonException) {
                throw new RuntimeException("Invalid encoding in $name at row $number.");
            }
        }
        if ($this->options['transport'] === 'jsonl') {
            $line = '{'.implode(',', array_map(fn ($k, $v) => json_encode((string) $k).':'.$v, array_keys($cells), $cells))."}\n";
        } else {
            $line = implode("\t", $cells)."\n";
        }
        if (strlen($line) > $this->options['batch_bytes']) {
            throw new RuntimeException("Row $number exceeds batch_bytes.");
        }

        return $line;
    }

    private function workspace(callable $work): mixed
    {
        $dir = sys_get_temp_dir().'/parqbridge-'.bin2hex(random_bytes(12));
        if (! mkdir($dir, 0700)) {
            throw new RuntimeException('Cannot allocate temporary storage.');
        }
        try {
            return $work($dir);
        } finally {
            foreach (glob("$dir/*") as $file) {
                @unlink($file);
            }
            @rmdir($dir);
        }
    }

    private function python(string $mode, string $dir, ?iterable $input = null, array $extra = []): array
    {
        $o = $this->options;
        $spec = $extra + ['schema' => $this->schema] + array_intersect_key($o, array_flip(['transport', 'writer', 'compression', 'row_group_size', 'batch_bytes', 'scratch_bytes']));
        $json = json_encode($spec, JSON_THROW_ON_ERROR);
        if (file_put_contents("$dir/spec.json", $json) !== strlen($json)) {
            throw new RuntimeException('Could not write schema.');
        }
        $process = new Process([config('parqbridge.pyarrow_python', 'python3'), __DIR__.'/../resources/parquet.py', $mode, "$dir/spec.json", "$dir/data.parquet"]);
        $process->setTimeout($o['timeout']);
        if ($input !== null) {
            $process->setInput($input);
        }
        try {
            $status = $process->run();
        } finally {
            if ($process->isRunning()) {
                $process->stop(0);
            }
        }
        if ($status !== 0) {
            throw new RuntimeException('Parquet '.$mode.' failed. '.substr(trim($process->getErrorOutput()), -250));
        }

        return json_decode($process->getOutput(), true, flags: JSON_THROW_ON_ERROR);
    }

    public function doctor(): array
    {
        return $this->workspace(fn ($dir) => $this->python('doctor', $dir));
    }

    private function custom(string $dir, iterable $lines): int
    {
        $tmp = fopen("$dir/input", 'wb');
        $bytes = 0;
        try {
            foreach ($lines as $line) {
                $bytes += strlen($line);
                if ($bytes > $this->options['scratch_bytes'] || fwrite($tmp, $line) !== strlen($line)) {
                    throw new RuntimeException('Custom writer scratch space exceeded.');
                }
            }
        } finally {
            fclose($tmp);
        }
        $command = strtr(config('parqbridge.custom_command'), ['{input}' => escapeshellarg("$dir/input"), '{output}' => escapeshellarg("$dir/data.parquet")]);
        $process = Process::fromShellCommandline($command);
        $process->setTimeout($this->options['timeout'])->disableOutput();
        if ($process->run() !== 0) {
            throw new RuntimeException('Custom converter failed.');
        }
        if ($bytes + filesize("$dir/data.parquet") > $this->options['scratch_bytes']) {
            throw new RuntimeException('Scratch space exceeded.');
        }

        return $this->python('check', $dir)['rows'];
    }

    public function write(string $path, iterable $lines): array
    {
        return $this->workspace(function ($dir) use ($path, $lines) {
            $count = 0;
            $input = (function () use ($lines, &$count) {
                foreach ($lines as $line) {
                    $count++;
                    yield $line;
                }
            })();
            $rows = $this->options['writer'] === 'custom' ? $this->custom($dir, $input) : $this->python('write', $dir, $input)['rows'];
            if ($input->valid() || $rows !== $count) {
                throw new RuntimeException('Converted row count mismatch.');
            }

            return $this->upload($dir, $path, $rows);
        });
    }

    private function upload(string $dir, string $path, int $rows): array
    {
        $o = $this->options;
        if (filesize("$dir/data.parquet") > $o['scratch_bytes']) {
            throw new RuntimeException('Scratch space exceeded.');
        }

        return Storage::put(Storage::disk($o['disk']), $path, "$dir/data.parquet", $o['verify_upload']) + ['rows' => $rows];
    }

    public function compact(array $parts, string $path): array
    {
        return $this->workspace(function ($dir) use ($parts, $path) {
            $disk = Storage::disk($this->options['disk']);
            $left = $this->options['scratch_bytes'];
            $files = [];
            foreach ($parts as $i => $part) {
                $file = "$dir/$i.parquet";
                Storage::copy($disk, $part['path'], $file, $left);
                if (hash_file('sha256', $file) !== $part['sha256']) {
                    throw new RuntimeException('Input checksum mismatch.');
                }
                $left -= filesize($file);
                $files[] = $file;
            }
            $rows = $this->python('compact', $dir, null, ['inputs' => $files, 'scratch_bytes' => $left])['rows'];
            if ($rows !== array_sum(array_column($parts, 'rows'))) {
                throw new RuntimeException('Compaction row count mismatch.');
            }

            return $this->upload($dir, $path, $rows);
        });
    }

    public function verify(string $path, ?array $expected = null): array
    {
        return $this->workspace(function ($dir) use ($path, $expected) {
            $file = "$dir/data.parquet";
            Storage::copy(Storage::disk($this->options['disk']), $path, $file, $this->options['scratch_bytes']);
            $result = ['path' => $path, 'bytes' => filesize($file), 'sha256' => hash_file('sha256', $file)] + $this->python('check', $dir);
            foreach ($result as $k => $v) {
                if ($expected !== null && $expected[$k] !== $v) {
                    throw new RuntimeException("Verification failed for $k.");
                }
            }

            return $result;
        });
    }
}
