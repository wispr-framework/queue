<?php

declare(strict_types=1);

/**
 * The queue on MySQL and PostgreSQL.
 *
 * The package's other suites run on SQLite. "MySQL 8+ and PostgreSQL 9.5+ use
 * FOR UPDATE SKIP LOCKED" is a claim, and a claim about a database is worth
 * nothing until a row has been written and read back on that database.
 *
 * A server whose DSN is unset is skipped, not failed, so CI without services
 * stays green.
 *
 * Run:
 *   WISPR_TEST_MYSQL_DSN='mysql:host=127.0.0.1;dbname=wispr_test;charset=utf8mb4' \
 *   WISPR_TEST_MYSQL_USER=wispr WISPR_TEST_MYSQL_PASSWORD=wispr \
 *   WISPR_TEST_PGSQL_DSN='pgsql:host=127.0.0.1;dbname=wispr_test' \
 *   WISPR_TEST_PGSQL_USER=wispr WISPR_TEST_PGSQL_PASSWORD=wispr \
 *   php packages/queue/tests/drivers.php
 */

require __DIR__ . '/bootstrap.php';

use Wispr\Queue\Storage\PdoStorage;
use Wispr\Queue\Worker;

$harness = new Harness();

/** @return array{0: \PDO, 1: string}|null */
$connect = static function (string $driver): ?array {
    $prefix = strtoupper($driver);
    $dsn = getenv("WISPR_TEST_{$prefix}_DSN");

    if (!is_string($dsn) || $dsn === '') {
        return null;
    }

    $pdo = new \PDO(
        $dsn,
        getenv("WISPR_TEST_{$prefix}_USER") ?: null,
        getenv("WISPR_TEST_{$prefix}_PASSWORD") ?: null,
        [\PDO::ATTR_ERRMODE => \PDO::ERRMODE_EXCEPTION, \PDO::ATTR_EMULATE_PREPARES => false],
    );

    return [$pdo, $pdo->getAttribute(\PDO::ATTR_DRIVER_NAME) === 'mysql' ? '`' : '"'];
};

foreach (['mysql', 'pgsql'] as $driver) {
    echo "\n== {$driver} ==\n";

    $connected = $connect($driver);

    if ($connected === null) {
        echo "  skipped: no DSN in the environment\n";

        continue;
    }

    [$pdo, $quote] = $connected;
    $table = 'queue_probe_' . substr(md5($driver . microtime(true)), 0, 6);
    $drop = 'DROP TABLE IF EXISTS ' . $quote . $table . $quote;

    $pdo->exec($drop);

    try {
        $storage = new PdoStorage($pdo, $table);
        $storage->migrate();

        $harness->ok('migrate() creates the table', $pdo->query('SELECT COUNT(*) FROM ' . $quote . $table . $quote) !== false);

        $storage->push('probe.job', ['n' => 1, 'text' => "quote ' and unicode 🎯"]);

        $harness->ok('a pushed job is counted', $storage->size() === 1);

        $job = $storage->reserve();

        $harness->ok('reserve() returns the job', $job !== null);
        $harness->ok('the payload round-trips', ($job?->payload()['text'] ?? null) === "quote ' and unicode 🎯");
        $harness->ok('a reserved job is not reservable again', $storage->size() === 0);
        $harness->ok('a second reserve finds nothing', $storage->reserve() === null);

        if ($job !== null) {
            $storage->ack($job);
        }

        $harness->ok('the table is empty after ack', $storage->size() === 0);

        $storage->push('probe.job', ['n' => 2], 0, 'default', 1);

        $worker = new Worker($storage, ['probe.job' => static function (): void {
            throw new \RuntimeException('the handler blew up');
        }]);

        $harness->ok('the worker runs the job', $worker->work() === 1);
        $harness->ok('a failed job is consumed, not stranded', $storage->size() === 0);
    } finally {
        $pdo->exec($drop);
    }
}

exit($harness->report());
