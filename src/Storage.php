<?php

namespace ParqBridge;

use Illuminate\Support\Facades\Storage as Disks;
use RuntimeException;

final class Storage
{
    public static function disk(string $name): mixed
    {
        $key = "filesystems.disks.$name";
        $config = config($key);
        if (($config['driver'] ?? null) === 'ftp') {
            foreach (['port', 'timeout', 'transferMode'] as $k) {
                if (isset($config[$k])) {
                    $config[$k] = (int) $config[$k];
                }
            }
            foreach (['ssl', 'passive', 'utf8', 'ignorePassiveAddress', 'timestampsOnUnixListingsEnabled', 'reconnectAfterTimeout'] as $k) {
                if (isset($config[$k])) {
                    $config[$k] = filter_var($config[$k], FILTER_VALIDATE_BOOLEAN);
                }
            }
            config([$key => $config]);
        }

        return Disks::disk($name);
    }

    public static function copy($disk, string $path, string $file, int $max): void
    {
        $stream = $disk->readStream($path);
        if (! is_resource($stream)) {
            throw new RuntimeException('Cannot read stored file.');
        }
        try {
            $out = fopen($file, 'wb');
            if (! $out) {
                throw new RuntimeException('Cannot create local copy.');
            }
            try {
                $n = stream_copy_to_stream($stream, $out, $max + 1);
                if ($n === false || $n > $max || $n !== $disk->size($path)) {
                    throw new RuntimeException('Incomplete read or scratch limit exceeded.');
                }
            } finally {
                fclose($out);
            }
        } finally {
            fclose($stream);
        }
    }

    public static function put($disk, string $path, string $file, bool $verify): array
    {
        clearstatcache(true, $file);
        $size = filesize($file);
        $sha = hash_file('sha256', $file);
        $stream = fopen($file, 'rb');
        if (! $stream || ! $sha || ! $size) {
            throw new RuntimeException('Missing local parquet file.');
        }
        try {
            if (! $disk->writeStream($path, $stream)) {
                throw new RuntimeException('Storage rejected the upload.');
            }
        } finally {
            if (is_resource($stream)) {
                fclose($stream);
            }
        }
        $part = ['path' => $path, 'bytes' => $size, 'sha256' => $sha];
        self::check($disk, $part, $verify);

        return $part;
    }

    public static function check($disk, array $part, bool $verify): void
    {
        ['path' => $path,'bytes' => $size,'sha256' => $sha] = $part;
        if ($disk->size($path) !== $size) {
            throw new RuntimeException('Stored size mismatch.');
        }
        if ($verify) {
            $read = $disk->readStream($path);
            if (! is_resource($read)) {
                throw new RuntimeException('Cannot verify stored file.');
            }
            try {
                $ctx = hash_init('sha256');
                if (hash_update_stream($ctx, $read) !== $size || ! hash_equals($sha, hash_final($ctx))) {
                    throw new RuntimeException('Stored checksum mismatch.');
                }
            } finally {
                fclose($read);
            }
        }

    }
}
