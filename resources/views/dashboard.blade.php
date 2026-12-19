<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Export history · ParqBridge</title>
<style>
*{box-sizing:border-box}
:root{--ink:#172f39;--muted:#526973;--rule:#d9e1e2;--accent:#006954;--paper:#fff;--mono:ui-monospace,"SFMono-Regular",Consolas,monospace}
body{margin:0;color:var(--ink);background:#f7f9f8;font:15px/1.5 system-ui,sans-serif}
main,header div{width:min(1120px,91%);margin:auto}
header{background:var(--ink);color:#fff}
header div{height:68px;display:flex;align-items:center;gap:11px;font-size:20px;letter-spacing:-.04em;font-weight:670}
header small{margin-left:auto;font-size:13px;color:#ccdfdf;font-weight:450;letter-spacing:0}
main{padding:58px 0 80px}
h1{font-size:clamp(34px,5vw,48px);line-height:1.1;letter-spacing:-.055em;margin:0 0 12px}
p{color:var(--muted);margin:0}
form{display:flex;align-items:end;gap:12px;flex-wrap:wrap;margin:35px 0 24px}
label{display:grid;gap:6px;font-size:13px;font-weight:600}
select,button{border-radius:7px;border:1px solid #a8b9bd;color:inherit;padding:0 13px;height:41px;font:500 14px system-ui;background:white;max-width:100%}
select{min-width:170px}
button{background:var(--accent);border-color:transparent;color:white;cursor:pointer}
button:hover{background:#00483b}
a{color:var(--accent);text-underline-offset:4px}
form a{padding:9px}
.grid{display:grid;grid-template-columns:minmax(130px,1.4fr) 1fr .85fr .75fr 1.15fr 18px;gap:20px;align-items:center;padding:17px 24px}
.list{border:1px solid var(--rule);border-radius:13px;background:white;overflow:hidden}
.head{color:var(--muted);background:#eef3f2;padding-block:12px;font-size:13px;font-weight:600}
details{border-top:1px solid var(--rule)}
summary{cursor:pointer;list-style:none;overflow-wrap:anywhere}
summary::-webkit-details-marker{display:none}
summary:hover,details[open] summary{background:#f2f9f6}
summary:focus-visible{outline:3px solid var(--accent);outline-offset:-3px}
summary:after{content:"+";font-size:22px;color:var(--muted)}
details[open] summary:after{content:"−"}
summary strong{font-size:16px;letter-spacing:-.025em;font-weight:630}
summary small{display:block;font:12px/1.6 var(--mono);color:var(--muted)}
.status{display:flex;gap:8px;align-items:center;font-size:14px;font-weight:570;color:#245595}
.status:before{content:"";width:8px;height:8px;border-radius:50%;background:currentColor;flex:none}
.completed{color:var(--accent)}.failed{color:#ae361b}.cancelled{color:var(--muted)}
.num{font-variant-numeric:tabular-nums;text-align:right}
time{font-size:14px;color:var(--muted)}
.info{margin:0 24px;padding:22px 0;display:grid;grid-template-columns:128px 1fr;gap:10px;font-size:14px;overflow-wrap:anywhere}
dt{color:var(--muted)}dd{margin:0}
code{font:13px/1.6 var(--mono)}
nav{display:flex;justify-content:space-between;gap:20px;padding:24px 0}
.empty{padding:42px 24px;text-align:center}
.empty p{margin:7px 0}
@media(max-width:850px){
.head{display:none}.grid:not(.head){grid-template-columns:1.2fr 1fr 20px;gap:8px 14px;padding:18px}
summary:after{grid-area:1/3/3/4}.num{text-align:left;color:var(--muted);font-size:14px}
time{grid-column:1/3}.rows:after{content:" rows"}time small{display:inline;margin-left:6px}
details:first-of-type{border:0}.info{grid-template-columns:100px 1fr;margin:0 18px}
}
@media(max-width:540px){
main{padding-top:34px}header small{display:none}form{display:grid;grid-template-columns:1fr 1fr;gap:10px;margin-top:24px}
label,select{min-width:0;width:100%}form a{text-align:center}.info{display:block}dd{margin-bottom:10px}
}
</style>
</head>
<body>
<header><div>
<svg width="32" height="30" viewBox="0 0 32 30" fill="none" stroke="#81ead0" stroke-width="2.4" aria-hidden="true"><path d="M2 25V6h28v19M2 24a14 14 0 0 1 28 0M9 12V6m7 5V6m7 6V6"/></svg>
ParqBridge <small>Data exports</small></div></header>
<main>
<h1>Export history</h1>
<p>Managed runs, most recently updated first. Select a run to inspect its files and checkpoints.</p>
<form method="get">
<label>Source table<select name="source"><option value="">All tables</option>
@foreach($sources as $name)
<option @selected($source === $name)>{{ $name }}</option>
@endforeach
</select></label>
<label>Status<select name="status"><option value="">Any status</option>
@foreach(['completed','failed','running','publishing','pending','cancelled'] as $value)
<option value="{{ $value }}" @selected($status === $value)>{{ ucfirst($value) }}</option>
@endforeach
</select></label>
<button type="submit">Apply filters</button>
@if($status || $source)<a href="{{ route('parqbridge.dashboard') }}">Clear filters</a>@endif
</form>
<section class="list" aria-label="Export runs">
<div class="grid head" aria-hidden="true"><span>Table / Run ID</span><span>Status</span><span class="num">Rows</span><span class="num">Size</span><span>Updated</span></div>
@forelse($runs as $run)
@php($state=$run->state)
<details>
<summary class="grid">
<strong>{{ $run->source }}<small>{{ substr($run->id,0,8) }}</small></strong>
<span class="status {{ $run->status }}">{{ ucfirst($run->status) }}</span>
<span class="num rows">{{ number_format($run->rows) }}</span>
<span class="num">{{ number_format($run->bytes / 1024, 1).' KiB' }}</span>
<time datetime="{{ $run->updated_at->toIso8601String() }}">{{ $run->updated_at->format('d M Y') }}<small>{{ $run->updated_at->format('H:i:s T') }}</small></time>
</summary>
<dl class="info">
<dt>Run ID</dt><dd><code>{{ $run->id }}</code></dd>
<dt>Destination</dt><dd>{{ $state['options']['disk'] }} · {{ $state['options']['writer'] }} · {{ $state['options']['compression'] }}</dd>
<dt>Checkpoint</dt><dd>{{ $state['page'] }} batches · {{ count($state['parts']) }} files · {{ $run->attempts }} worker attempts</dd>
@if($run->status === 'completed')
<dt>Manifest</dt><dd><code>{{ $state['root'] }}/manifest.json</code></dd>
<dt>Verify</dt><dd><code>php artisan parqbridge:verify {{ $run->id }}</code></dd>
@elseif($run->status === 'failed')
<dt>Failed stage</dt><dd>{{ $run->stage }}</dd>
<dt>Resume</dt><dd><code>php artisan parqbridge:resume {{ $run->id }}</code></dd>
@endif
@if($run->batch)<dt>Batch ID</dt><dd><code>{{ $run->batch }}</code></dd>@endif
</dl>
</details>
@empty
<div class="empty"><strong>{{ $status || $source ? 'No matching runs' : 'No managed exports yet' }}</strong>
<p>{{ $status || $source ? 'Choose a different table or status.' : 'Use the --managed option to keep a record of your next export.' }}</p></div>
@endforelse
</section>
@if($runs->hasPages())
<nav aria-label="History pages">
@if($runs->previousPageUrl())<a href="{{ $runs->previousPageUrl() }}">Newer runs</a>@endif
<span>Page {{ $runs->currentPage() }}</span>
@if($runs->nextPageUrl())<a href="{{ $runs->nextPageUrl() }}">Older runs</a>@endif
</nav>
@endif
</main>
</body></html>
