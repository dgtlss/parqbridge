<?php

namespace ParqBridge;

use InvalidArgumentException;

final class Options
{
    public static function resolve(array $options = []): array
    {
        $defaults = require __DIR__.'/../config/parqbridge.php';
        $base = array_intersect_key(array_replace($defaults, config('parqbridge', [])), $defaults + ['pyarrow_block_size' => null]);
        unset($base['profiles'],$base['dashboard'],$base['export'],$base['custom_command'],$base['pyarrow_python']);
        if (isset($base['pyarrow_block_size'])) {
            $base['batch_bytes'] = $base['pyarrow_block_size'];
        }
        $base['connection'] ??= config('database.default');
        $base['output'] = $base['output_directory'];
        $o = array_replace($base, $options);
        if (isset($options['part_rows']) || isset($options['part_bytes'])) {
            $o['managed'] = true;
        }
        $o['output'] = trim($o['output'], '/');
        if (! $o['output'] || preg_match('~(?:^|/)\.{1,2}(?:/|$)|[\\\\\x00-\x1f]~', $o['output'])) {
            throw new InvalidArgumentException('Invalid output path.');
        }
        foreach (['chunk_size', 'row_group_size', 'batch_bytes', 'part_rows', 'part_bytes', 'scratch_bytes', 'timeout', 'max_partitions', 'limit', 'overlap'] as $key) {
            if (! isset($o[$key])) {
                continue;
            }
            if (filter_var($o[$key], FILTER_VALIDATE_INT) === false || $o[$key] < 1) {
                throw new InvalidArgumentException("Invalid $key.");
            }
            $o[$key] = (int) $o[$key];
        }
        foreach (['incremental', 'partition_by', 'connection', 'disk'] as $key) {
            if (isset($o[$key]) && (! is_string($o[$key]) || trim($o[$key]) === '')) {
                throw new InvalidArgumentException("Empty $key.");
            }
        }
        if (isset($o['partition']) && ! isset($o['partition_by'])) {
            throw new InvalidArgumentException('Set partition_by before selecting the partition mode.');
        }
        $o['compression'] = strtoupper($o['compression']);
        foreach (['compression' => ['NONE', 'UNCOMPRESSED', 'SNAPPY', 'GZIP', 'ZSTD', 'BROTLI', 'LZ4_RAW'], 'writer' => ['pyarrow', 'duckdb', 'custom'], 'transport' => ['tsv', 'jsonl'], 'partition' => ['auto', 'month', 'day', 'value']] as $k => $allowed) {
            if (! in_array($o[$k] ?? $allowed[0], $allowed, true)) {
                throw new InvalidArgumentException("Invalid $k.");
            }
        }
        if ($o['writer'] === 'custom' && (! str_contains(config('parqbridge.custom_command', ''), '{input}') || ! str_contains(config('parqbridge.custom_command', ''), '{output}'))) {
            throw new InvalidArgumentException('Configure the custom writer with {input} and {output}.');
        }
        if (! empty($o['overlap']) && (empty($o['incremental']) || isset($o['limit']))) {
            throw new InvalidArgumentException('Overlap requires an unlimited temporal incremental run.');
        }
        if (self::managed($o) && (! empty($o['single_pass']) || isset($o['where']))) {
            throw new InvalidArgumentException('Single-pass and raw SQL are for one-off CLI exports only.');
        }

        return $o;
    }

    public static function managed(array $o): bool
    {
        return ! empty($o['managed']) || ! empty($o['queue']) || isset($o['incremental']) || isset($o['partition_by']) || ! empty($o['compact']);
    }
}
