<?php

declare(strict_types=1);

namespace Wispr\Queue;

/**
 * Pulls jobs from a storage and hands each payload to its handler.
 *
 * The worker has no clock, no daemon and no state of its own: `work()` runs a
 * bounded batch and returns. A console command calls it once per run, a cron
 * entry calls the command, and the process exits between batches. Nothing here
 * can leak memory into a second batch that a fresh process would not have.
 */
final class Worker
{
    /** @var array<string, \Closure> */
    private readonly array $handlers;

    private readonly ?\Closure $onFailure;

    /**
     * @param array<string, callable(array<string, mixed>): void> $handlers  job name => handler
     * @param (callable(JobFailed): void)|null                    $onFailure called once per job that exhausts its attempts
     */
    public function __construct(
        private readonly Storage $storage,
        array $handlers,
        ?callable $onFailure = null,
    ) {
        $checked = [];

        foreach ($handlers as $name => $handler) {
            if ($name === '') {
                throw QueueError::argument('handler', $name, 'a handler needs a non-empty job name');
            }

            try {
                $checked[$name] = \Closure::fromCallable($handler);
            } catch (\TypeError) {
                throw QueueError::argument(
                    'handler',
                    $name,
                    'handlers map a job name to a callable(array $payload): void',
                );
            }
        }

        $this->handlers = $checked;
        $this->onFailure = $onFailure === null ? null : \Closure::fromCallable($onFailure);
    }

    /**
     * Reserves and runs up to $maxJobs jobs, oldest first.
     *
     * The count is jobs pulled from the queue, retries included: a job that
     * fails below its maxAttempts is released and may be reserved again in the
     * same call. A handler that throws never stops the loop; the job is either
     * released for another attempt or failed, and the next row is tried.
     */
    public function work(int $maxJobs = 1, string $queue = 'default'): int
    {
        $ran = 0;

        for ($i = 0; $i < $maxJobs; $i++) {
            $job = $this->storage->reserve($queue);

            if ($job === null) {
                break;
            }

            $ran++;
            $this->run($job);
        }

        return $ran;
    }

    private function run(Job $job): void
    {
        $handler = $this->handlers[$job->name()] ?? null;

        if ($handler === null) {
            // A handler cannot appear while this process is running, so
            // retrying an unknown name would only burn the attempt budget.
            $this->giveUp($job, sprintf('No handler is registered for job "%s".', $job->name()));

            return;
        }

        try {
            $handler($job->payload());
        } catch (\Throwable $e) {
            $reason = $e->getMessage() === '' ? $e::class : $e->getMessage();

            if ($job->attempts() < $job->maxAttempts()) {
                $this->storage->release($job);

                return;
            }

            $this->giveUp($job, $reason);

            return;
        }

        // A storage failure while acknowledging is not a handler failure: let
        // it reach the caller, which can stop the worker and alert, instead of
        // silently retrying a job whose side effect already happened.
        $this->storage->ack($job);
    }

    private function giveUp(Job $job, string $reason): void
    {
        $this->storage->fail($job, $reason);

        if ($this->onFailure !== null) {
            ($this->onFailure)(new JobFailed($job, $reason));
        }
    }
}
