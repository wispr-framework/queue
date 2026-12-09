<?php

declare(strict_types=1);

namespace Wispr\Queue;

/**
 * A job that reached its last attempt and will not run again.
 *
 * The worker does not throw this at the caller: one broken job must not stop a
 * batch. It hands it to the optional `onFailure` callback, where an application
 * can log the job, page someone, or write a row of its own.
 */
final class JobFailed extends \RuntimeException
{
    public function __construct(
        public readonly Job $job,
        public readonly string $reason,
    ) {
        parent::__construct(sprintf('Job "%s" failed: %s', $job->name(), $reason));
    }
}
