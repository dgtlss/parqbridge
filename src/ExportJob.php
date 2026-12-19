<?php

namespace ParqBridge;

use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Queue\InteractsWithQueue;

final class ExportJob implements ShouldQueue
{
    use InteractsWithQueue, Queueable;

    public int $tries = 4;

    public array $backoff = [5, 30, 120];

    public function __construct(public string $id, public int $page, public int $generation = 0) {}

    public function handle(Runs $runs): void
    {
        $run = Run::find($this->id);
        if (! $run || $run->state['generation'] !== $this->generation || in_array($run->status, ['completed', 'cancelled'])) {
            return;
        }
        if ($run->expires > time()) {
            $this->release($run->expires - time() + 1);

            return;
        }
        // A redelivery can follow a crash between saving one page and scheduling the next.
        if ($run->state['page'] !== $this->page && $this->attempts() === 1) {
            return;
        }
        $runs->execute($this->id, true, $run->state['page'], $this->generation);
    }
}
