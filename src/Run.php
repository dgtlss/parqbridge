<?php

namespace ParqBridge;

use Illuminate\Database\Eloquent\Model;

final class Run extends Model
{
    public $incrementing = false;

    protected $keyType = 'string';

    protected $table = 'parqbridge_runs';

    protected $guarded = [];

    protected $casts = ['state' => 'array', 'rows' => 'integer', 'bytes' => 'integer', 'attempts' => 'integer', 'expires' => 'integer'];

    protected $hidden = ['state', 'lease'];

    public function summary(): array
    {
        return $this->only(['id', 'source', 'batch', 'status', 'rows', 'bytes', 'attempts', 'stage']) + [
            'path' => $this->status === 'completed' ? $this->state['root'].'/manifest.json' : null,
            'parts' => count($this->state['parts']),
            'elapsed_seconds' => max(0, $this->updated_at->getTimestamp() - $this->created_at->getTimestamp()),
        ];
    }
}
