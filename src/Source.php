<?php

namespace ParqBridge;

use Illuminate\Database\Query\Builder;
use Illuminate\Support\Facades\DB;
use InvalidArgumentException;
use ParqBridge\Schema\SchemaInferrer as Schema;

final class Source
{
    public readonly array $schema;

    public readonly array $keys;

    public readonly string $fingerprint;

    private Builder $query;

    public function __construct(public readonly string $table, public readonly array $options)
    {
        $o = $options;
        $connection = $o['connection'];
        $db = DB::connection($connection);
        $this->schema = Schema::inferForTable($table, $connection, $o['types'] ?? [], $o['columns'] ?? [], $o['exclude'] ?? []);
        $builder = $db->getSchemaBuilder();
        $columns = array_column($builder->getColumns($table), null, 'name');
        $indexes = $builder->getIndexes($table);
        $primary = collect($indexes)->firstWhere('primary', true)['columns'] ?? [];
        $key = $o['key'] ?? $primary;
        if (! empty($o['single_pass'])) {
            $key = [];
        } elseif (! $key || ! collect($indexes)->contains(fn ($i) => $i['unique'] && $i['columns'] === $key)) {
            throw new InvalidArgumentException('Choose a unique --key or use --single-pass for a one-off export.');
        }
        $increment = $o['incremental'] ?? null;
        if (isset($o['overlap']) && ! in_array(strtolower($columns[$increment]['type_name'] ?? ''), ['timestamp', 'timestamptz', 'datetime', 'datetime2', 'datetimeoffset'], true)) {
            throw new InvalidArgumentException('Overlap requires a timestamp column.');
        }
        $this->keys = array_values(array_unique(array_merge($increment ? [$increment] : [], $key)));
        foreach ($this->keys as $name) {
            Schema::identifier($name);
            if (! isset($columns[$name]) || ($columns[$name]['nullable'] && ! $columns[$name]['auto_increment'])) {
                throw new InvalidArgumentException("Cursor column $name must exist and be non-nullable.");
            }
        }
        // Partial unique indexes are only unique inside their predicate.
        if ($key && $key !== $primary && in_array($db->getDriverName(), ['sqlite', 'pgsql', 'sqlsrv'], true)) {
            $duplicates = $db->table($table)->select($key)->groupBy($key)->havingRaw('COUNT(*) > 1')->first();
            if ($duplicates) {
                throw new InvalidArgumentException('Cursor is not unique across the whole table.');
            }
        }
        if (isset($o['partition_by']) && ! in_array($o['partition_by'], array_column($this->schema, 'name'), true)) {
            throw new InvalidArgumentException('Select the partition column.');
        }
        $this->query = $db->table($table)->useWritePdo()->select(array_values(array_unique(array_merge(array_column($this->schema, 'name'), $this->keys))));
        foreach ($o['filters'] ?? [] as $filter) {
            if (! is_array($filter) || ! array_is_list($filter) || count($filter) !== 3 || ! is_string($filter[0]) || ! isset($columns[$filter[0]]) || ! in_array($filter[1], ['=', '!=', '<', '<=', '>', '>=', 'like'], true) || ! (is_scalar($filter[2]) || is_null($filter[2]))) {
                throw new InvalidArgumentException('Filters require a valid [column, operator, value].');
            }
            Schema::identifier($filter[0]);
            $this->query->where(...$filter);
        }
        if (isset($o['where'])) {
            $this->query->whereRaw('('.$o['where'].')');
        }
        $this->fingerprint = hash('sha256', json_encode([$db->getDriverName(), $db->getDatabaseName(), $db->getTablePrefix(), $this->schema, $this->keys, array_intersect_key($columns, array_flip($this->keys))], JSON_THROW_ON_ERROR));
    }

    public function tuple(object $row): array
    {
        return array_map(fn ($k) => $row->$k ?? throw new InvalidArgumentException('NULL cursor.'), $this->keys);
    }

    public function upper(): ?array
    {
        if (! $this->keys) {
            return null;
        }
        $q = clone $this->query;
        foreach ($this->keys as $k) {
            $q->orderByDesc($k);
        }

        return ($last = $q->first()) ? $this->tuple($last) : null;
    }

    private function bound(Builder $query, array $values, bool $upper): void
    {
        // Lexicographic comparison, including engines without tuple operators.
        $query->where(function ($q) use ($values, $upper) {
            foreach ($this->keys as $i => $key) {
                $q->orWhere(function ($sub) use ($values, $upper, $key, $i) {
                    for ($j = 0; $j < $i; $j++) {
                        $sub->where($this->keys[$j], '=', $values[$j]);
                    }
                    $op = $upper ? ($i === count($this->keys) - 1 ? '<=' : '<') : '>';
                    $sub->where($key, $op, $values[$i]);
                });
            }
        });
    }

    public function hasNewRows(array $cursor, array $upper): bool
    {
        $query = clone $this->query;
        $this->bound($query, $cursor, false);
        $this->bound($query, $upper, true);

        return $query->exists();
    }

    public function rows(?array $after, ?array $upper, int $remaining, ?string $since = null): \Generator
    {
        if (! $this->keys) {
            $q = clone $this->query;
            if ($remaining < PHP_INT_MAX) {
                $q->limit($remaining);
            }
            yield from $q->cursor();

            return;
        }
        if (! $upper) {
            return;
        }
        while ($remaining > 0) {
            $q = clone $this->query;
            if ($after) {
                $this->bound($q, $after, false);
            }
            if ($since !== null) {
                $q->where($this->keys[0], '>=', $since);
            }
            $this->bound($q, $upper, true);
            foreach ($this->keys as $k) {
                $q->orderBy($k);
            }
            $size = min($remaining, $this->options['chunk_size']);
            $page = $q->limit($size)->get();
            foreach ($page as $row) {
                $after = $this->tuple($row);
                $remaining--;
                yield $row;
            }
            if (count($page) < $size) {
                break;
            }
        }
    }
}
