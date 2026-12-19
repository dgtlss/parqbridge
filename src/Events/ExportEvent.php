<?php

namespace ParqBridge\Events;

final readonly class ExportEvent
{
    public function __construct(public string $phase, public array $summary) {}
}
