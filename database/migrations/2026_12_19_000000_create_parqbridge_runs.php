<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create('parqbridge_runs', function (Blueprint $table) {
            $table->uuid('id')->primary();
            $table->string('source');
            $table->string('status', 24)->index();
            $table->string('series', 64)->index();
            $table->uuid('batch')->nullable()->index();
            $table->longText('state');
            $table->unsignedBigInteger('rows')->default(0);
            $table->unsignedBigInteger('bytes')->default(0);
            $table->unsignedInteger('attempts')->default(0);
            $table->string('stage', 32)->nullable();
            $table->uuid('lease')->nullable();
            $table->bigInteger('expires')->default(0);
            $table->timestamps();
        });
        Schema::create('parqbridge_datasets', function (Blueprint $table) {
            $table->string('series', 64)->primary();
            $table->uuid('active')->nullable();
            $table->text('watermark')->nullable();
            $table->string('fingerprint', 64)->nullable();
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('parqbridge_datasets');
        Schema::dropIfExists('parqbridge_runs');
    }
};
