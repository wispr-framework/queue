<?php

declare(strict_types=1);

namespace Wispr\Queue;

/**
 * One stored job, as a storage handed it back.
 *
 * `id()` is null until the job has been pushed: a handler only ever receives a
 * job that came out of a storage, so it can rely on the id. `attempts()` counts
 * the attempt currently running, not the ones before it: a job reserved for the
 * first time reports 1.
 */
final readonly class Job
{
    /**
     * @param array<string, mixed> $payload
     */
    public function __construct(
        private ?int $id,
        private string $name,
        private array $payload,
        private int $attempts,
        private int $maxAttempts,
        private string $queue = 'default',
    ) {
    }

    public function id(): ?int
    {
        return $this->id;
    }

    public function name(): string
    {
        return $this->name;
    }

    /** @return array<string, mixed> */
    public function payload(): array
    {
        return $this->payload;
    }

    public function attempts(): int
    {
        return $this->attempts;
    }

    public function maxAttempts(): int
    {
        return $this->maxAttempts;
    }

    public function queue(): string
    {
        return $this->queue;
    }
}
