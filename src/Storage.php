<?php

declare(strict_types=1);

namespace Wispr\Queue;

/**
 * Where jobs live between a request that pushes one and a worker that runs it.
 *
 * The interface is deliberately narrow: a storage can store, hand out, finish,
 * fail, release and count. It has no notion of a handler, a schedule or a
 * dashboard — that is the worker's and the application's business.
 */
interface Storage
{
    /**
     * Stores a job and returns its id, as a string because MySQL and
     * PostgreSQL both hand big integers back as strings.
     *
     * @param array<string, mixed> $payload
     * @param int                  $delaySeconds 0 means available now
     * @param string               $queue        an application-chosen lane, 'default' by default
     * @param int                  $maxAttempts  how many times the worker may run it, at least 1
     */
    public function push(
        string $name,
        array $payload,
        int $delaySeconds = 0,
        string $queue = 'default',
        int $maxAttempts = 3,
    ): string;

    /**
     * Claims the oldest available job in the queue, or null when there is none.
     *
     * Claiming increments attempts and marks the row reserved. The guarantee a
     * storage makes here is the one thing a queue cannot fake: two workers
     * asking at the same time must not receive the same row.
     */
    public function reserve(string $queue = 'default'): ?Job;

    /** Removes a finished job. */
    public function ack(Job $job): void;

    /** Marks a job as permanently failed with the reason the handler gave. */
    public function fail(Job $job, string $reason): void;

    /**
     * Puts a reserved job back in the queue without counting it as finished.
     *
     * The worker uses it for an attempt that failed below maxAttempts. The job
     * becomes available again after the delay (zero by default: the same
     * work() call may pick it up again).
     */
    public function release(Job $job, int $delaySeconds = 0): void;

    /**
     * The number of jobs a worker could reserve right now: not reserved, not
     * failed, and past their delay.
     */
    public function size(string $queue = 'default'): int;

    /** Deletes every job in the queue, failed ones included, and returns the count. */
    public function purge(string $queue = 'default'): int;
}
