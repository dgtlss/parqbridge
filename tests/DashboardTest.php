<?php

namespace ParqBridge\Tests;

use Illuminate\Foundation\Auth\User;
use Illuminate\Support\Facades\Gate;
use Illuminate\Support\Facades\Queue;
use ParqBridge\Exporter;

final class DashboardTest extends TestCase
{
    public function test_access_and_filtering(): void
    {
        $this->getJson('/parqbridge')->assertUnauthorized();
        $user = new User;
        $user->id = 3;
        $this->actingAs($user)->get('/parqbridge')->assertForbidden();
        Gate::define('viewParqBridge', fn (User $user) => $user->id === 3);
        $this->get('/parqbridge')->assertOk()->assertSee('No managed exports yet');
        $exporter = app(Exporter::class);
        $info = $exporter->export('sample', ['managed' => true, 'filters' => [['label', '!=', 'private-filter-value']]]);
        Queue::fake();
        $waiting = $exporter->export('sample', ['queue' => 'waiting']);
        $this->get('/parqbridge?status=pending')->assertOk()->assertSee($waiting['id'])->assertDontSee($info['id']);
        $this->get('/parqbridge?source=unrelated')->assertSee('No matching runs');
        $this->get('/parqbridge')->assertOk()->assertSee($info['id'])->assertSee('manifest.json')->assertDontSee('private-filter-value');
    }
}
