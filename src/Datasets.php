<?php

namespace ParqBridge;

use Illuminate\Support\Facades\DB;

final class Datasets
{
    public function listing(?string $table = null): array
    {
        return DB::table('parqbridge_runs as r')->join('parqbridge_datasets as d', 'd.series', '=', 'r.series')
            ->when($table, fn ($q) => $q->where('r.source', $table))
            ->groupBy('r.series', 'r.source', 'd.active')
            ->select(['r.series', 'r.source', 'd.active'])
            ->selectRaw('count(*) as runs, max(r.updated_at) as last_activity')
            ->orderByDesc('last_activity')->get()->all();
    }

    public function inspect(string $id, ?string $compare = null): array
    {
        $run = Run::findOrFail($id);
        $state = $run->state;
        $result = $run->summary() + [
            'series' => $run->series, 'disk' => $state['options']['disk'], 'schema' => $state['schema'],
            'partitions' => $this->totals($state['parts']),
        ];
        if ($compare) {
            $other = Run::findOrFail($compare);
            $left = array_column($other->state['schema'], null, 'name');
            $right = array_column($state['schema'], null, 'name');
            $old = $this->totals($other->state['parts']);
            $delta = [];
            foreach ($result['partitions'] + $old as $partition => $_) {
                $delta[$partition] = ($result['partitions'][$partition]['rows'] ?? 0) - ($old[$partition]['rows'] ?? 0);
            }
            $result['changes'] = [
                'from' => $compare, 'rows' => $run->rows - $other->rows, 'bytes' => $run->bytes - $other->bytes,
                'added' => array_keys(array_diff_key($right, $left)),
                'removed' => array_keys(array_diff_key($left, $right)),
                'changed' => array_keys(array_filter(array_intersect_key($right, $left), fn ($field) => $left[$field['name']] !== $field)),
                'partition_row_delta' => $delta,
            ];
        }

        return $result;
    }

    private function totals(array $parts): array
    {
        $totals = [];
        foreach ($parts as $part) {
            $key = $part['partition'] ?: '/';
            $totals[$key] ??= ['files' => 0, 'rows' => 0, 'bytes' => 0];
            $totals[$key]['files']++;
            $totals[$key]['rows'] += $part['rows'];
            $totals[$key]['bytes'] += $part['bytes'];
        }

        return $totals;
    }
}
