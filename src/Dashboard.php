<?php

namespace ParqBridge;

use Illuminate\Contracts\View\View;
use Illuminate\Http\Request;

final class Dashboard
{
    public function __invoke(Request $request): View
    {
        $status = $request->string('status')->toString();
        $source = $request->string('source')->toString();
        $runs = Run::query()->when($status, fn ($q) => $q->where('status', $status))
            ->when($source, fn ($q) => $q->where('source', $source))
            ->orderByDesc('updated_at')->orderByDesc('id')->simplePaginate(15)->withQueryString();
        $sources = Run::distinct()->orderBy('source')->pluck('source');

        return view('parqbridge::dashboard', compact('runs', 'status', 'sources', 'source'));
    }
}
