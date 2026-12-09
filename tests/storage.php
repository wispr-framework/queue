<?php

declare(strict_types=1);

/**
 * The storage contract, run against both implementations.
 *
 * A storage only has to do a handful of things, but it has to do them the same
 * way whether the jobs live in an array or in a table. The delay test sleeps
 * one second: time is the clock the package uses, so it is the clock the suite
 * has to respect.
 *
 * Run: php8.6 packages/queue/tests/storage.php
 */

use Wispr\Queue\Job;
use Wispr\Queue\QueueError;
use Wispr\Queue\Storage;
use Wispr\Queue\Storage\InMemoryStorage;
use Wispr\Queue\Storage\PdoStorage;

require __DIR__ . '/bootstrap.php';

$h = new Harness();

/** @var array<string, callable(): array{0: Storage, 1: ?PDO}> $factories */
$factories = [
    'memory' => static function (): array {
        return [new InMemoryStorage(), null];
    },
    'pdo' => static function (): array {
        $pdo = new PDO('sqlite::memory:');
        $pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
        $storage = new PdoStorage($pdo);
        $storage->migrate();

        return [$storage, $pdo];
    },
];

foreach ($factories as $label => $make) {
    echo "\n{$label}\n";

    [$storage, $pdo] = $make();

    $payload = [
        'to' => 'ada@example.com',
        'subject' => 'Résumé — 日本語 ☕',
        'nested' => ['ok' => true, 'count' => 2],
    ];

    $id = $storage->push('mail.welcome', $payload);

    $h->ok("{$label}: push returns a numeric id", $id !== '' && ctype_digit($id));
    $h->ok("{$label}: size counts the waiting job", $storage->size() === 1);

    $job = $storage->reserve();

    $h->ok("{$label}: reserve returns a Job", $job instanceof Job);
    $h->ok("{$label}: the job keeps its name", $job?->name() === 'mail.welcome');
    $h->ok("{$label}: the payload round-trips", $job?->payload() === $payload);
    $h->ok("{$label}: the job id matches push", (string) $job?->id() === $id);
    $h->ok("{$label}: the first attempt is attempt 1", $job?->attempts() === 1);
    $h->ok("{$label}: maxAttempts defaults to 3", $job?->maxAttempts() === 3);
    $h->ok("{$label}: a reserved job leaves the waiting count", $storage->size() === 0);
    $h->ok("{$label}: a reserved job is not reserved twice", $storage->reserve() === null);

    $storage->ack($job);
    $h->ok("{$label}: ack consumes the job", $storage->reserve() === null && $storage->size() === 0);

    echo "\ndelay\n";
    $storage->push('later', [], 1);
    $h->ok("{$label}: a delayed job is not available yet", $storage->reserve() === null);
    sleep(1);
    $later = $storage->reserve();
    $h->ok("{$label}: the delayed job becomes available", $later?->name() === 'later');
    $storage->ack($later);

    echo "\nqueues\n";
    $storage->push('in.mails', [], 0, 'mails');
    $h->ok("{$label}: size is per queue", $storage->size('mails') === 1 && $storage->size('default') === 0);
    $h->ok("{$label}: reserve is per queue", $storage->reserve() === null);
    $mail = $storage->reserve('mails');
    $h->ok("{$label}: the queue name reaches the job", $mail?->queue() === 'mails');
    $storage->ack($mail);

    echo "\nfailure\n";
    $storage->push('mail.bounce', ['to' => 'eve@example.com']);
    $broken = $storage->reserve();
    $storage->fail($broken, 'smtp said 550');

    $h->ok("{$label}: a failed job is not reserved again", $storage->reserve() === null);
    $h->ok("{$label}: a failed job leaves the waiting count", $storage->size() === 0);

    if ($pdo !== null) {
        $statement = $pdo->prepare('SELECT failed_at, last_error, attempts FROM jobs WHERE id = :id');
        $statement->execute(['id' => $broken?->id()]);
        $row = $statement->fetch(PDO::FETCH_ASSOC);

        $h->ok('pdo: fail stamps failed_at', is_array($row) && $row['failed_at'] !== null);
        $h->ok('pdo: fail keeps the reason', is_array($row) && $row['last_error'] === 'smtp said 550');
        $h->ok('pdo: the failed attempt was counted', is_array($row) && (int) $row['attempts'] === 1);
    } else {
        $h->ok("{$label}: the failed job is gone from the runnable queue", $storage->reserve() === null);
    }

    echo "\nrelease\n";
    $storage->push('slow', []);
    $slow = $storage->reserve();
    $storage->release($slow);
    $h->ok("{$label}: a released job is available again", $storage->size() === 1);
    $again = $storage->reserve();
    $h->ok("{$label}: a released job keeps its attempt count", $again?->attempts() === 2);
    $storage->ack($again);

    echo "\npurge\n";
    $storage->push('one', [], 0, 'bulk');
    $storage->push('two', [], 0, 'bulk');
    $storage->push('three', [], 0, 'other');
    $h->ok("{$label}: purge returns the rows it removed", $storage->purge('bulk') === 2);
    $h->ok("{$label}: purge empties only its queue", $storage->size('bulk') === 0 && $storage->size('other') === 1);
    $storage->purge('other');

    echo "\natomic reserve\n";
    $storage->push('first', []);
    $storage->push('second', []);
    $first = $storage->reserve();
    $second = $storage->reserve();
    $h->ok(
        "{$label}: two reserves do not return the same job",
        $first instanceof Job && $second instanceof Job && $first->id() !== $second->id(),
    );
    $storage->ack($first);
    $storage->ack($second);

    echo "\narguments\n";
    $h->throws(
        "{$label}: a hostile table name is refused",
        static fn (): PdoStorage => new PdoStorage(new PDO('sqlite::memory:'), 'jobs; DROP TABLE jobs'),
        QueueError::class,
    );
    $h->throws(
        "{$label}: maxAttempts below 1 is refused",
        static fn (): string => $storage->push('bad', [], 0, 'default', 0),
        QueueError::class,
    );
    $h->throws(
        "{$label}: an empty queue name is refused",
        static fn (): string => $storage->push('bad', [], 0, ''),
        QueueError::class,
    );
    $h->throws(
        "{$label}: a payload a JSON boundary cannot carry is refused",
        static fn (): string => $storage->push('bad', ['stream' => STDOUT]),
        QueueError::class,
    );
}

echo "\ntwo connections\n";
$file = tempnam(sys_get_temp_dir(), 'wispr-queue-');

if ($file === false) {
    $h->ok('a temporary database file could be created', false);
} else {
    $left = new PDO('sqlite:' . $file);
    $right = new PDO('sqlite:' . $file);
    $left->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
    $right->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);

    $a = new PdoStorage($left);
    $a->migrate();
    $b = new PdoStorage($right);

    $a->push('shared.one', []);
    $a->push('shared.two', []);

    $one = $a->reserve();
    $two = $b->reserve();

    $h->ok(
        'pdo: two connections do not claim the same row',
        $one instanceof Job && $two instanceof Job && $one->id() !== $two->id(),
    );
    $h->ok(
        'pdo: each connection claimed one of the two jobs',
        $one?->name() !== $two?->name(),
    );

    $a->ack($one);
    $b->ack($two);

    $left = null;
    $right = null;
    @unlink($file);
}

echo "\ntable name\n";
$pdo = new PDO('sqlite::memory:');
$pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
$named = new PdoStorage($pdo, 'app_jobs');
$named->migrate();
$named->push('custom.table', []);
$custom = $named->reserve();

$h->ok('pdo: a custom table name is used', $custom?->name() === 'custom.table');
$h->ok('pdo: the default jobs table is untouched', !$pdo->query(
    "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'jobs'",
)->fetchColumn());

$named->ack($custom);

exit($h->report());
