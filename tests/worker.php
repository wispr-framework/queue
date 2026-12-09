<?php

declare(strict_types=1);

/**
 * The worker contract, run against both storages.
 *
 * The interesting cases are the ones a demo hides: a handler that throws, a
 * handler that does not exist, and a job that has to stop being retried. In
 * each case the batch must keep going and the failure must be visible.
 *
 * Run: php8.6 packages/queue/tests/worker.php
 */

use Wispr\Queue\JobFailed;
use Wispr\Queue\QueueError;
use Wispr\Queue\Storage;
use Wispr\Queue\Storage\InMemoryStorage;
use Wispr\Queue\Storage\PdoStorage;
use Wispr\Queue\Worker;

require __DIR__ . '/bootstrap.php';

$h = new Harness();

/** @var array<string, callable(): Storage> $factories */
$factories = [
    'memory' => static fn (): Storage => new InMemoryStorage(),
    'pdo' => static function (): Storage {
        $pdo = new PDO('sqlite::memory:');
        $pdo->setAttribute(PDO::ATTR_ERRMODE, PDO::ERRMODE_EXCEPTION);
        $storage = new PdoStorage($pdo);
        $storage->migrate();

        return $storage;
    },
];

foreach ($factories as $label => $make) {
    echo "\n{$label}\n";

    echo "\na job runs\n";
    $storage = $make();
    $seen = [];

    $worker = new Worker($storage, [
        'ping' => static function (array $payload) use (&$seen): void {
            $seen[] = $payload['n'] ?? null;
        },
    ]);

    $storage->push('ping', ['n' => 1]);

    $h->ok("{$label}: work returns the number of jobs pulled", $worker->work() === 1);
    $h->ok("{$label}: the handler received the payload", $seen === [1]);
    $h->ok("{$label}: an acked job is gone", $storage->size() === 0 && $worker->work() === 0);

    echo "\na failure does not stop the batch\n";
    $storage = $make();
    $ran = false;
    $failures = [];

    $worker = new Worker(
        $storage,
        [
            'boom' => static function (array $payload): void {
                throw new RuntimeException('smtp is down');
            },
            'ping' => static function (array $payload) use (&$ran): void {
                $ran = true;
            },
        ],
        static function (JobFailed $failed) use (&$failures): void {
            $failures[] = $failed;
        },
    );

    $storage->push('boom', [], 0, 'default', 1);
    $storage->push('ping', ['n' => 2]);

    $h->ok("{$label}: work(2) pulls both jobs", $worker->work(2) === 2);
    $h->ok("{$label}: the next job still ran", $ran === true);
    $h->ok("{$label}: the failure is reported once", count($failures) === 1);
    $h->ok(
        "{$label}: the failure carries the handler message",
        $failures[0]->reason === 'smtp is down',
    );
    $h->ok(
        "{$label}: the failure carries the job",
        $failures[0]->job->name() === 'boom' && $failures[0]->job->attempts() === 1,
    );
    $h->ok("{$label}: the failed job is out of the queue", $storage->size() === 0);

    echo "\nattempts stop at maxAttempts\n";
    $storage = $make();
    $failures = [];

    $worker = new Worker(
        $storage,
        [
            'boom' => static function (array $payload): void {
                throw new RuntimeException('still down');
            },
        ],
        static function (JobFailed $failed) use (&$failures): void {
            $failures[] = $failed;
        },
    );

    $storage->push('boom', [], 0, 'default', 3);

    $h->ok("{$label}: work(10) runs all three attempts", $worker->work(10) === 3);
    $h->ok("{$label}: the job is reported failed once", count($failures) === 1);
    $h->ok(
        "{$label}: the last failure reports attempt 3 of 3",
        $failures[0]->job->attempts() === 3 && $failures[0]->job->maxAttempts() === 3,
    );
    $h->ok("{$label}: the exhausted job is gone", $storage->size() === 0 && $worker->work() === 0);

    echo "\na retry stays in the queue\n";
    $storage = $make();
    $failures = [];

    $worker = new Worker(
        $storage,
        [
            'boom' => static function (array $payload): void {
                throw new RuntimeException('not yet');
            },
        ],
        static function (JobFailed $failed) use (&$failures): void {
            $failures[] = $failed;
        },
    );

    $storage->push('boom', [], 0, 'default', 3);

    $h->ok("{$label}: the first failed attempt is retried, not failed", $worker->work(1) === 1);
    $h->ok("{$label}: one attempt was made", $storage->size() === 1 && $failures === []);
    $h->ok("{$label}: the remaining two attempts run later", $worker->work(10) === 2 && count($failures) === 1);

    echo "\nunknown handler\n";
    $storage = $make();
    $ran = false;
    $failures = [];

    $worker = new Worker(
        $storage,
        [
            'ping' => static function (array $payload) use (&$ran): void {
                $ran = true;
            },
        ],
        static function (JobFailed $failed) use (&$failures): void {
            $failures[] = $failed;
        },
    );

    $storage->push('ghost', ['n' => 0], 0, 'default', 3);
    $storage->push('ping', ['n' => 3]);

    $h->ok("{$label}: an unknown name does not stop the next job", $worker->work(2) === 2 && $ran === true);
    $h->ok("{$label}: the unknown name is failed once", count($failures) === 1);
    $h->ok(
        "{$label}: the reason names the missing handler",
        str_contains($failures[0]->reason, 'No handler is registered for job "ghost"'),
    );
    $h->ok("{$label}: an unknown name is not retried", $failures[0]->job->attempts() === 1 && $storage->size() === 0);

    echo "\nqueues are independent\n";
    $storage = $make();
    $handled = [];

    $worker = new Worker($storage, [
        'mail' => static function (array $payload) use (&$handled): void {
            $handled[] = 'mail';
        },
        'other' => static function (array $payload) use (&$handled): void {
            $handled[] = 'other';
        },
    ]);

    $storage->push('mail', [], 0, 'mails');
    $storage->push('other', [], 0, 'default');

    $h->ok("{$label}: work() drains the default queue only", $worker->work(10) === 1 && $handled === ['other']);
    $h->ok("{$label}: work('mails') drains the other queue", $worker->work(10, 'mails') === 1 && $handled === ['other', 'mail']);

    echo "\nhandler map\n";
    $h->throws(
        "{$label}: a non-callable handler is refused",
        static fn (): Worker => new Worker($storage, ['bad' => 'not a function']),
        QueueError::class,
    );
}

exit($h->report());
