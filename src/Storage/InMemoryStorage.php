<?php

declare(strict_types=1);

namespace Wispr\Queue\Storage;

use Wispr\Queue\Job;
use Wispr\Queue\QueueError;
use Wispr\Queue\Storage;

/**
 * A queue in a PHP array: the same contract as the PDO storage, no database.
 *
 * It exists for two reasons. A test can exercise a handler and a worker without
 * a schema, and a script that runs inside one request can queue work and drain
 * it before the response without opening a connection. It does not survive the
 * process: that is the PDO storage's job.
 */
final class InMemoryStorage implements Storage
{
    private int $nextId = 0;

    /**
     * @var array<int, array{
     *     id: int,
     *     name: string,
     *     payload: array<string, mixed>,
     *     queue: string,
     *     attempts: int,
     *     maxAttempts: int,
     *     availableAt: int,
     *     reservedAt: int|null,
     *     failedAt: int|null,
     *     lastError: string|null
     * }>
     */
    private array $jobs = [];

    public function push(
        string $name,
        array $payload,
        int $delaySeconds = 0,
        string $queue = 'default',
        int $maxAttempts = 3,
    ): string {
        self::assertName($name);
        self::assertQueue($queue);
        self::assertDelay($delaySeconds);
        self::assertMaxAttempts($maxAttempts);

        // The PDO storage crosses a JSON boundary; this one crosses the same
        // boundary in memory so a handler sees the same array a database would
        // have handed it, not the object graph the caller pushed.
        $payload = self::decode(self::encode($payload));

        $id = ++$this->nextId;

        $this->jobs[$id] = [
            'id' => $id,
            'name' => $name,
            'payload' => $payload,
            'queue' => $queue,
            'attempts' => 0,
            'maxAttempts' => $maxAttempts,
            'availableAt' => time() + $delaySeconds,
            'reservedAt' => null,
            'failedAt' => null,
            'lastError' => null,
        ];

        return (string) $id;
    }

    public function reserve(string $queue = 'default'): ?Job
    {
        self::assertQueue($queue);
        $now = time();

        foreach ($this->jobs as $id => $job) {
            if ($job['queue'] !== $queue || $job['reservedAt'] !== null || $job['failedAt'] !== null) {
                continue;
            }

            if ($job['availableAt'] > $now) {
                continue;
            }

            $this->jobs[$id] = [
                'id' => $job['id'],
                'name' => $job['name'],
                'payload' => $job['payload'],
                'queue' => $job['queue'],
                'attempts' => $job['attempts'] + 1,
                'maxAttempts' => $job['maxAttempts'],
                'availableAt' => $job['availableAt'],
                'reservedAt' => $now,
                'failedAt' => $job['failedAt'],
                'lastError' => $job['lastError'],
            ];

            return $this->hydrate($this->jobs[$id]);
        }

        return null;
    }

    public function ack(Job $job): void
    {
        unset($this->jobs[self::storedId($job)]);
    }

    public function fail(Job $job, string $reason): void
    {
        $id = self::storedId($job);
        $stored = $this->jobs[$id];

        $this->jobs[$id] = [
            'id' => $stored['id'],
            'name' => $stored['name'],
            'payload' => $stored['payload'],
            'queue' => $stored['queue'],
            'attempts' => $stored['attempts'],
            'maxAttempts' => $stored['maxAttempts'],
            'availableAt' => $stored['availableAt'],
            'reservedAt' => null,
            'failedAt' => time(),
            'lastError' => $reason,
        ];
    }

    public function release(Job $job, int $delaySeconds = 0): void
    {
        self::assertDelay($delaySeconds);
        $id = self::storedId($job);
        $stored = $this->jobs[$id];

        $this->jobs[$id] = [
            'id' => $stored['id'],
            'name' => $stored['name'],
            'payload' => $stored['payload'],
            'queue' => $stored['queue'],
            'attempts' => $stored['attempts'],
            'maxAttempts' => $stored['maxAttempts'],
            'availableAt' => time() + $delaySeconds,
            'reservedAt' => null,
            'failedAt' => $stored['failedAt'],
            'lastError' => $stored['lastError'],
        ];
    }

    public function size(string $queue = 'default'): int
    {
        self::assertQueue($queue);
        $now = time();
        $count = 0;

        foreach ($this->jobs as $job) {
            if ($job['queue'] !== $queue || $job['reservedAt'] !== null || $job['failedAt'] !== null) {
                continue;
            }

            if ($job['availableAt'] <= $now) {
                $count++;
            }
        }

        return $count;
    }

    public function purge(string $queue = 'default'): int
    {
        self::assertQueue($queue);
        $removed = 0;

        foreach ($this->jobs as $id => $job) {
            if ($job['queue'] !== $queue) {
                continue;
            }

            unset($this->jobs[$id]);
            $removed++;
        }

        return $removed;
    }

    /**
     * @param array{
     *     id: int,
     *     name: string,
     *     payload: array<string, mixed>,
     *     queue: string,
     *     attempts: int,
     *     maxAttempts: int,
     *     availableAt: int,
     *     reservedAt: int|null,
     *     failedAt: int|null,
     *     lastError: string|null
     * } $row
     */
    private function hydrate(array $row): Job
    {
        return new Job(
            id: $row['id'],
            name: $row['name'],
            payload: $row['payload'],
            attempts: $row['attempts'],
            maxAttempts: $row['maxAttempts'],
            queue: $row['queue'],
        );
    }

    /**
     * @param array<string, mixed> $payload
     */
    private static function encode(array $payload): string
    {
        try {
            return json_encode($payload, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES);
        } catch (\JsonException $e) {
            throw QueueError::payload($e->getMessage(), $e);
        }
    }

    /**
     * @return array<string, mixed>
     */
    private static function decode(string $json): array
    {
        try {
            $decoded = json_decode($json, true, 512, JSON_THROW_ON_ERROR);
        } catch (\JsonException $e) {
            throw QueueError::payload($e->getMessage(), $e);
        }

        if (!is_array($decoded)) {
            throw QueueError::payload('the stored payload is not a JSON object or array');
        }

        /** @var array<string, mixed> $decoded */
        return $decoded;
    }

    private static function storedId(Job $job): int
    {
        $id = $job->id();

        if ($id === null) {
            throw QueueError::argument('job id', 'null', 'the job must come from push() and reserve()');
        }

        return $id;
    }

    private static function assertName(string $name): void
    {
        if ($name === '' || strlen($name) > 190) {
            throw QueueError::argument('job name', $name, 'it must be 1 to 190 characters');
        }
    }

    private static function assertQueue(string $queue): void
    {
        if (preg_match('/^[A-Za-z0-9_.-]{1,64}$/', $queue) !== 1) {
            throw QueueError::argument('queue name', $queue, 'use 1 to 64 letters, digits, dots, dashes or underscores');
        }
    }

    private static function assertDelay(int $delaySeconds): void
    {
        if ($delaySeconds < 0) {
            throw QueueError::argument('delay', (string) $delaySeconds, 'it cannot be negative');
        }
    }

    private static function assertMaxAttempts(int $maxAttempts): void
    {
        if ($maxAttempts < 1) {
            throw QueueError::argument('maxAttempts', (string) $maxAttempts, 'it must be at least 1');
        }
    }
}
