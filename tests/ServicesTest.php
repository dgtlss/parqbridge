<?php

namespace ParqBridge\Tests;

use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Storage;
use ParqBridge\Exporter;
use ParqBridge\Options;
use ParqBridge\Schema\SchemaInferrer;
use ParqBridge\Writer;
use PHPUnit\Framework\Attributes\DataProvider;

final class ServicesTest extends TestCase
{
    public static function databases(): array
    {
        return [['mysql'], ['pgsql'], ['mariadb'], ['sqlsrv']];
    }

    #[DataProvider('databases')]
    public function test_database(string $driver): void
    {
        $port = getenv('PARQBRIDGE_'.strtoupper($driver).'_PORT');
        if (! $port) {
            $this->markTestSkipped("No $driver fixture.");
        }
        $user = match ($driver) {
            'pgsql' => 'postgres','sqlsrv' => 'sa',default => 'root'
        };
        config(['database.connections.fixture' => ['driver' => $driver, 'database' => $driver === 'sqlsrv' ? 'tempdb' : 'parq', 'host' => '127.0.0.1', 'port' => $port, 'username' => $user, 'password' => $driver === 'sqlsrv' ? 'Example_test-2026' : 'testing', 'trust_server_certificate' => true]]);
        $db = DB::connection('fixture');
        $name = 'fixture_'.bin2hex(random_bytes(5));
        $blob = match ($driver) {
            'pgsql' => 'BYTEA','sqlsrv' => 'VARBINARY(20)',default => 'BLOB'
        };
        $value = match ($driver) {
            'pgsql' => "decode('ff0041','hex')",'sqlsrv' => '0xff0041',default => "X'ff0041'"
        };
        $db->statement("CREATE TABLE $name(id INT PRIMARY KEY, amount DECIMAL(18,4), payload $blob, label VARCHAR(40))");
        try {
            $db->statement("INSERT INTO $name VALUES(1, 123456789012.3400, $value, 'TWFu')");
            $this->assertContains($name, SchemaInferrer::tables('fixture'));
            $result = app(Exporter::class)->export($name, ['connection' => 'fixture']);
            [$columns,$rows] = $this->read($result['path']);
            $this->assertSame('DECIMAL(18,4)', $columns[1][1]);
            $this->assertSame('BLOB', $columns[2][1]);
            $this->assertSame([[1, '123456789012.3400', "b'\\xff\\x00A'", 'TWFu']], $rows);
        } finally {
            $db->statement("DROP TABLE $name");
        }
    }

    public static function disks(): array
    {
        return [['s3'], ['ftp']];
    }

    #[DataProvider('disks')]
    public function test_remote(string $driver): void
    {
        $port = getenv('PARQBRIDGE_'.strtoupper($driver).'_PORT');
        if (! $port) {
            $this->markTestSkipped("No $driver fixture.");
        }
        config(['filesystems.disks.remote' => $driver === 'ftp' ? [
            'driver' => 'ftp', 'host' => '127.0.0.1', 'port' => $port, 'username' => 'test', 'password' => 'testing', 'passive' => 'true', 'ssl' => 'false',
        ] : [
            'driver' => 's3', 'key' => 'minioadmin', 'secret' => 'minioadmin', 'region' => 'us-east-1', 'bucket' => 'parqbridge', 'endpoint' => "http://127.0.0.1:$port", 'use_path_style_endpoint' => true,
        ]]);
        if ($driver === 's3') {
            $client = Storage::disk('remote')->getClient();
            if (! $client->doesBucketExistV2('parqbridge')) {
                $client->createBucket(['Bucket' => 'parqbridge']);
            }
        }
        $result = app(Exporter::class)->export('sample', ['disk' => 'remote']);
        try {
            $this->assertSame(5, (new Writer(Options::resolve(['disk' => 'remote'])))->verify($result['path'])['rows']);
        } finally {
            Storage::disk('remote')->delete($result['path']);
        }
    }
}
