<?php

namespace ParqBridge\Schema;

use Illuminate\Support\Facades\DB;
use InvalidArgumentException;

final class SchemaInferrer
{
    public static function tables(?string $connection = null): array
    {
        $db = DB::connection($connection);
        $prefix = $db->getTablePrefix();
        $tables = [];
        foreach ($db->getSchemaBuilder()->getTables() as $table) {
            if (! str_starts_with($table['name'], $prefix)) {
                continue;
            }
            $name = substr($table['name'], strlen($prefix));
            if (str_starts_with($name, 'parqbridge_')) {
                continue;
            }
            $schema = $table['schema'] ?? null;
            $tables[] = $schema && in_array($db->getDriverName(), ['pgsql', 'sqlsrv']) && ! in_array($schema, ['public', 'dbo'])
                ? $schema.'.'.$name : $name;
        }
        sort($tables);

        return $tables;
    }

    public static function inferForTable(string $table, ?string $connection = null, array $types = [], array $only = [], array $except = []): array
    {
        self::identifier($table, true);
        $db = DB::connection($connection);
        $columns = $db->getSchemaBuilder()->getColumns($table);
        $names = array_column($columns, 'name');
        if (! $names || array_diff(array_merge($only, $except, array_keys($types)), $names)) {
            throw new InvalidArgumentException('Missing table or unknown export column.');
        }
        $fields = [];
        foreach ($columns as $column) {
            $name = $column['name'];
            if (($only && ! in_array($name, $only, true)) || in_array($name, $except, true)) {
                continue;
            }
            self::identifier($name);
            $type = $types[$name] ?? self::map($db->getDriverName(), $column);
            if (! preg_match('/^(?:u?int(?:8|16|32|64)|float(?:32|64)|bool|string|binary|date|time|timestamp|utc|decimal\(\d+,\d+\))$/D', $type)) {
                throw new InvalidArgumentException("Unsupported type for $name. Set an explicit type override.");
            }
            $fields[] = ['name' => $name, 'type' => $type, 'nullable' => $column['nullable'] && ! $column['auto_increment']];
        }
        if (! $fields) {
            throw new InvalidArgumentException('No columns selected.');
        }

        return $fields;
    }

    public static function identifier(string $name, bool $table = false): void
    {
        if (! preg_match($table ? '/^\w+(?:\.\w+)?$/D' : '/^\w+$/D', $name)) {
            throw new InvalidArgumentException('Use a simple SQL identifier.');
        }
    }

    private static function map(string $driver, array $column): string
    {
        $type = strtolower($column['type_name']);
        $full = strtolower($column['type']);
        $unsigned = str_contains($full, 'unsigned') ? 'u' : '';
        if ($driver === 'sqlite' && str_contains($type, 'int')) {
            return 'int64';
        }
        if ($driver === 'sqlsrv' && $type === 'timestamp') {
            return 'binary';
        }
        if (preg_match('/^(?:numeric|decimal)\((\d+),\s*(\d+)\)/', $full, $m)) {
            return "decimal($m[1],$m[2])";
        }

        return match ($type) {
            'tinyint' => $driver === 'sqlsrv' ? 'uint8' : (str_starts_with($full, 'tinyint(1)') ? 'bool' : $unsigned.'int8'),
            'bool','boolean','bit' => 'bool',
            'int2','smallint' => $unsigned.'int16',
            'int4','int','integer','mediumint','year' => $unsigned.'int32',
            'int8','bigint' => $unsigned.'int64',
            'float4' => 'float32',
            'float8','double','double precision','real','float' => 'float64',
            'longblob','mediumblob','tinyblob','blob','binary','varbinary','bytea','image','rowversion' => 'binary',
            'date' => 'date',
            'time' => 'time',
            'datetime','datetime2','smalldatetime','timestamp','timestamp without time zone' => 'timestamp',
            'datetimeoffset','timestamptz','timestamp with time zone' => 'utc',
            'text','ntext','char','character','character varying','varchar','nvarchar','nchar','json','jsonb','uuid','uniqueidentifier','enum','set','bpchar','longtext','mediumtext','tinytext','xml','inet','citext' => 'string',
            default => 'unsupported',
        };
    }
}
