<?php

declare(strict_types=1);

namespace Wispr\Queue;

/**
 * A queue failure the application can act on.
 *
 * Same rule as the kernel and the database package: a stable code and a
 * sentence that says what to do. A PDOException says what the driver disliked;
 * it does not tell the developer which of their own values was refused.
 */
final class QueueError extends \RuntimeException
{
    /** The table name is not a plain SQL identifier. */
    public const TABLE = 'E_QUEUE_TABLE';

    /** The payload cannot be represented as JSON. */
    public const PAYLOAD = 'E_QUEUE_PAYLOAD';

    /** The PDO handle is not sqlite, mysql or pgsql. */
    public const DRIVER = 'E_QUEUE_DRIVER';

    /** A name, queue, delay or attempt count is outside its rule. */
    public const ARGUMENT = 'E_QUEUE_ARGUMENT';

    /** A row disappeared between the claim and the read. */
    public const ROW = 'E_QUEUE_ROW';

    public function __construct(
        public readonly string $errorCode,
        string $message,
        public readonly string $fix,
        ?\Throwable $previous = null,
    ) {
        parent::__construct($message, 0, $previous);
    }

    public static function table(string $table): self
    {
        return new self(
            self::TABLE,
            sprintf('"%s" is not a usable queue table name.', $table),
            'Use ASCII letters, digits and underscores only, starting with a letter or an underscore. '
            . 'The storage quotes the name itself; never pass a quoted or qualified name.',
        );
    }

    public static function driver(string $driver): self
    {
        return new self(
            self::DRIVER,
            sprintf('The "%s" database driver is not supported by the queue.', $driver),
            'Use sqlite, mysql or pgsql. The driver is read from the PDO handle, never from a caller string.',
        );
    }

    public static function payload(string $reason, ?\Throwable $previous = null): self
    {
        return new self(
            self::PAYLOAD,
            sprintf('The job payload is not valid JSON: %s.', $reason),
            'Push scalars and arrays only: strings, numbers, booleans, null, and arrays of those. '
            . 'A resource cannot be encoded at all. An object is reduced to its public properties, '
            . 'so pass a plain array when the payload has to arrive unchanged.',
            $previous,
        );
    }

    public static function argument(string $field, string $value, string $rule): self
    {
        return new self(
            self::ARGUMENT,
            sprintf('The %s "%s" is not valid: %s.', $field, $value, $rule),
            'Fix the value at the call site. The queue refuses it before it reaches SQL, '
            . 'so a bad name never becomes a runtime surprise for a worker.',
        );
    }

    public static function row(int $id): self
    {
        return new self(
            self::ROW,
            sprintf('Job %d disappeared while it was being reserved.', $id),
            'Another process purged the queue at the same moment. Reserve again; the job is gone.',
        );
    }
}
