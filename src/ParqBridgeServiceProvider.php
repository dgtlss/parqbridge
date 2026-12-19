<?php

namespace ParqBridge;

use Illuminate\Console\Scheduling\Schedule;
use Illuminate\Support\Facades\Route;
use Illuminate\Support\ServiceProvider;
use ParqBridge\Console\Operations;

final class ParqBridgeServiceProvider extends ServiceProvider
{
    public function register(): void
    {
        $this->mergeConfigFrom(__DIR__.'/../config/parqbridge.php', 'parqbridge');
    }

    public function boot(): void
    {
        if (config('parqbridge.dashboard.enabled')) {
            $this->loadViewsFrom(__DIR__.'/../resources/views', 'parqbridge');
            if (! $this->app->routesAreCached()) {
                Route::get(config('parqbridge.dashboard.path', 'parqbridge'), Dashboard::class)
                    ->middleware(config('parqbridge.dashboard.middleware', ['web', 'auth', 'can:viewParqBridge']))
                    ->name('parqbridge.dashboard');
            }
        }
        if (! $this->app->runningInConsole()) {
            return;
        }
        $this->callAfterResolving(Schedule::class, function (Schedule $schedule) {
            foreach (config('parqbridge.profiles', []) as $name => $profile) {
                if (empty($profile['schedule'])) {
                    continue;
                }
                if (! preg_match('/^[a-zA-Z0-9][a-zA-Z0-9_-]*$/D', $name)) {
                    throw new \InvalidArgumentException('Invalid scheduled profile name.');
                }
                $schedule->command('parqbridge:run', [$name])->cron($profile['schedule'])->withoutOverlapping();
            }
        });
        $this->publishes([__DIR__.'/../config/parqbridge.php' => config_path('parqbridge.php')], 'parqbridge-config');
        $this->publishes([__DIR__.'/../database/migrations' => database_path('migrations')], 'parqbridge-migrations');
        $this->commands([
            Console\ListTablesCommand::class, Console\ExportTableCommand::class, Console\ExportAllTablesCommand::class, Console\SetupCommand::class,
            ...array_map(fn ($name) => new Operations($name), array_keys(Operations::COMMANDS)),
        ]);
    }
}
