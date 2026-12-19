<?php

namespace ParqBridge;

use RuntimeException;

final class Parts
{
    public static function partition(object $row, array $o, array $schema): string
    {
        $name = $o['partition_by'] ?? null;
        if (! $name) {
            return '';
        }
        $value = $row->$name;
        if ($value === null) {
            return "$name=__NULL__/";
        }
        if (! is_scalar($value)) {
            throw new RuntimeException('Partition columns must be scalar.');
        }
        $mode = $o['partition'] ?? 'auto';
        $type = array_column($schema, 'type', 'name')[$name];
        if ($mode === 'auto') {
            $mode = in_array($type, ['date', 'timestamp', 'utc']) ? 'month' : 'value';
        }
        if ($mode === 'value') {
            if (! is_scalar($value) || strlen((string) $value) > 120) {
                throw new RuntimeException('Invalid partition value.');
            }
            $encoded = rawurlencode((string) $value);
            if ($encoded === '__NULL__') {
                $encoded = '%5F_NULL__';
            }

            return "$name=$encoded/";
        }
        if (! preg_match('/^(\d{4})-(\d\d)-(\d\d)/', (string) $value, $m) || ! checkdate((int) $m[2], (int) $m[3], (int) $m[1])) {
            throw new RuntimeException('Invalid date partition.');
        }

        return "year=$m[1]/month=$m[2]/".($mode === 'day' ? "day=$m[3]/" : '');
    }

    public static function page(Run $run, Source $source, callable $heartbeat): array
    {
        $state = $run->state;
        $o = $state['options'];
        $writer = new Writer($o, $source->schema);
        $remaining = ($o['limit'] ?? PHP_INT_MAX) - $run->rows;
        $paths = array_fill_keys(array_column($state['parts'], 'partition'), true);
        $groups = [];
        $size = $count = 0;
        $limit = min($o['part_rows'], $remaining);
        foreach ($source->rows($state['cursor'], $state['upper'], $limit, $state['since']) as $row) {
            $line = $writer->encode($row, $run->rows + $count + 1);
            if ($size + strlen($line) > $o['part_bytes']) {
                if (! $count) {
                    throw new RuntimeException('One row exceeds part_bytes.');
                }
                break;
            }
            $partition = self::partition($row, $o, $source->schema);
            $paths[$partition] = true;
            if (count($paths) > $o['max_partitions']) {
                throw new RuntimeException('Partition limit exceeded.');
            }
            $groups[$partition][] = $line;
            $size += strlen($line);
            $count++;
            $state['cursor'] = $source->tuple($row);
        }
        if (! $count && ! $run->rows && ! isset($o['incremental'])) {
            $groups[''] = [];
        }
        foreach ($groups as $partition => $lines) {
            $heartbeat();
            $path = sprintf('%s/%spart-%08d.parquet', $state['root'], $partition, $state['page']);
            $state['parts'][] = ['partition' => $partition] + $writer->write($path, $lines);
        }
        $state['page']++;
        $state['done'] = ! $count || $count === $remaining || $state['cursor'] === $state['upper'];

        return $state;
    }

    public static function consolidate(array $state, callable $heartbeat): array
    {
        $o = $state['options'];
        $writer = new Writer($o, $state['schema']);
        $groups = [];
        foreach ($state['parts'] as $part) {
            $groups[$part['partition']][] = $part;
        }
        $state['parts'] = [];
        foreach ($groups as $partition => $parts) {
            $sets = [];
            $bytes = 0;
            $i = 0;
            foreach ($parts as $part) {
                if ($bytes && $bytes + $part['bytes'] > min($o['part_bytes'], intdiv($o['scratch_bytes'], 2))) {
                    $i++;
                    $bytes = 0;
                }
                $sets[$i][] = $part;
                $bytes += $part['bytes'];
            }
            foreach ($sets as $n => $set) {
                $heartbeat();
                $target = sprintf('%s/%scompact-%08d.parquet', $state['root'], $partition, $n);
                $state['parts'][] = ['partition' => $partition] + $writer->compact($set, $target);
            }
        }

        return $state;
    }
}
