<?php

declare(strict_types=1);

namespace Wispr\Queue\Storage;

use Wispr\Queue\Job;
use Wispr\Queue\QueueError;
use Wispr\Queue\Storage;

/**
 * A queue in a SQL table, through PDO only.
 *
 * This package talks to PDO, not to `wispr/database`. A worker must be able to
 * run on a machine that installed the queue and nothing else, so the storage
 * does its own driver dispatch, its own quoting and its own DDL. The dependency
 * graph stays a tree.
 *
 * Concurrency, per driver:
 * - sqlite: `BEGIN IMMEDIATE` takes the database write lock before the claim,
 *   so two workers serialize at the file and never see the same row.
 * - mysql, pgsql: a transaction runs `SELECT ... FOR UPDATE SKIP LOCKED` and
 *   then a conditional `UPDATE`. A worker skips rows another worker has
 *   locked instead of waiting for them.
 *
 * The reserve guarantee covers two live workers. It does not restore a row
 * whose worker died after reserving it: that row stays reserved until someone
 * releases it. At-most-once delivery after a crash, never double delivery.
 */
final class PdoStorage implements Storage
{
    private const IDENTIFIER_PATTERN = '/^[A-Za-z_][A-Za-z0-9_]*$/';

    private const QUEUE_PATTERN = '/^[A-Za-z0-9_.-]{1,64}$/';

    private readonly string $driver;

    public function __construct(
        private readonly \PDO $pdo,
        private readonly string $table = 'jobs',
    ) {
        $driver = strtolower((string) $pdo->getAttribute(\PDO::ATTR_DRIVER_NAME));

        if (!in_array($driver, ['sqlite', 'mysql', 'pgsql'], true)) {
            throw QueueError::driver($driver === '' ? 'unknown' : $driver);
        }

        if (preg_match(self::IDENTIFIER_PATTERN, $table) !== 1) {
            throw QueueError::table($table);
        }

        // The storage cannot keep its promise on a handle that swallows errors:
        // a failed UPDATE would look like a row another worker took.
        $pdo->setAttribute(\PDO::ATTR_ERRMODE, \PDO::ERRMODE_EXCEPTION);

        $this->driver = $driver;
    }

    /**
     * Creates the table and its index when they are missing. Safe to call on
     * every boot; DDL is constant per driver, never built from a caller value.
     */
    public function migrate(): void
    {
        $table = $this->quote($this->table);
        $index = $this->quote($this->indexName());

        if ($this->driver === 'sqlite') {
            $this->pdo->exec(
                'CREATE TABLE IF NOT EXISTS ' . $table . ' ('
                . '"id" INTEGER PRIMARY KEY AUTOINCREMENT, '
                . '"name" TEXT NOT NULL, '
                . '"payload" TEXT NOT NULL, '
                . '"queue" TEXT NOT NULL DEFAULT \'default\', '
                . '"attempts" INTEGER NOT NULL DEFAULT 0, '
                . '"max_attempts" INTEGER NOT NULL DEFAULT 3, '
                . '"available_at" INTEGER NOT NULL, '
                . '"reserved_at" INTEGER NULL, '
                . '"failed_at" INTEGER NULL, '
                . '"last_error" TEXT NULL'
                . ')',
            );
            $this->pdo->exec(
                'CREATE INDEX IF NOT EXISTS ' . $index . ' ON ' . $table
                . ' ("queue", "failed_at", "reserved_at", "available_at")',
            );

            return;
        }

        if ($this->driver === 'mysql') {
            $this->pdo->exec(
                'CREATE TABLE IF NOT EXISTS ' . $table . ' ('
                . '`id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT, '
                . '`name` VARCHAR(190) NOT NULL, '
                . '`payload` LONGTEXT NOT NULL, '
                . '`queue` VARCHAR(64) NOT NULL DEFAULT \'default\', '
                . '`attempts` INT NOT NULL DEFAULT 0, '
                . '`max_attempts` INT NOT NULL DEFAULT 3, '
                . '`available_at` BIGINT NOT NULL, '
                . '`reserved_at` BIGINT NULL, '
                . '`failed_at` BIGINT NULL, '
                . '`last_error` TEXT NULL, '
                . 'PRIMARY KEY (`id`), '
                . 'KEY ' . $index . ' (`queue`, `failed_at`, `reserved_at`, `available_at`)'
                . ') ENGINE=InnoDB DEFAULT CHARSET=utf8mb4',
            );

            return;
        }

        $this->pdo->exec(
            'CREATE TABLE IF NOT EXISTS ' . $table . ' ('
            . '"id" BIGSERIAL PRIMARY KEY, '
            . '"name" VARCHAR(190) NOT NULL, '
            . '"payload" TEXT NOT NULL, '
            . '"queue" VARCHAR(64) NOT NULL DEFAULT \'default\', '
            . '"attempts" INTEGER NOT NULL DEFAULT 0, '
            . '"max_attempts" INTEGER NOT NULL DEFAULT 3, '
            . '"available_at" BIGINT NOT NULL, '
            . '"reserved_at" BIGINT NULL, '
            . '"failed_at" BIGINT NULL, '
            . '"last_error" TEXT NULL'
            . ')',
        );
        $this->pdo->exec(
            'CREATE INDEX IF NOT EXISTS ' . $index . ' ON ' . $table
            . ' ("queue", "failed_at", "reserved_at", "available_at")',
        );
    }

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

        $json = self::encode($payload);

        $statement = $this->pdo->prepare(
            'INSERT INTO ' . $this->quote($this->table)
            . ' (name, payload, queue, attempts, max_attempts, available_at, reserved_at, failed_at, last_error)'
            . ' VALUES (:name, :payload, :queue, 0, :max_attempts, :available_at, NULL, NULL, NULL)'
            . ($this->driver === 'pgsql' ? ' RETURNING id' : ''),
        );
        $statement->execute([
            'name' => $name,
            'payload' => $json,
            'queue' => $queue,
            'max_attempts' => $maxAttempts,
            'available_at' => time() + $delaySeconds,
        ]);

        // PostgreSQL's lastInsertId() is sequence-based; RETURNING is exact.
        $id = $this->driver === 'pgsql' ? $statement->fetchColumn() : $this->pdo->lastInsertId();
        $statement->closeCursor();

        return (string) $id;
    }

    public function reserve(string $queue = 'default'): ?Job
    {
        self::assertQueue($queue);
        $now = time();

        if ($this->driver === 'sqlite') {
            // A deferred transaction upgrades to a write lock only at the
            // UPDATE, where a second worker can already be holding it. Asking
            // for the write lock up front makes the claim one serialized step.
            $this->pdo->exec('BEGIN IMMEDIATE');

            try {
                $job = $this->claim($queue, $now);
                $this->pdo->exec('COMMIT');

                return $job;
            } catch (\Throwable $e) {
                try {
                    $this->pdo->exec('ROLLBACK');
                } catch (\Throwable) {
                    // The database may already have closed the transaction;
                    // keep the original failure, which says why.
                }

                throw $e;
            }
        }

        $this->pdo->beginTransaction();

        try {
            $job = $this->claim($queue, $now);
            $this->pdo->commit();

            return $job;
        } catch (\Throwable $e) {
            if ($this->pdo->inTransaction()) {
                $this->pdo->rollBack();
            }

            throw $e;
        }
    }

    public function ack(Job $job): void
    {
        $statement = $this->pdo->prepare(
            'DELETE FROM ' . $this->quote($this->table) . ' WHERE id = :id',
        );
        $statement->execute(['id' => self::storedId($job)]);
    }

    public function fail(Job $job, string $reason): void
    {
        $statement = $this->pdo->prepare(
            'UPDATE ' . $this->quote($this->table)
            . ' SET failed_at = :failed_at, last_error = :reason, reserved_at = NULL WHERE id = :id',
        );
        $statement->execute([
            'failed_at' => time(),
            'reason' => $reason,
            'id' => self::storedId($job),
        ]);
    }

    public function release(Job $job, int $delaySeconds = 0): void
    {
        self::assertDelay($delaySeconds);

        $statement = $this->pdo->prepare(
            'UPDATE ' . $this->quote($this->table)
            . ' SET reserved_at = NULL, available_at = :available_at WHERE id = :id AND failed_at IS NULL',
        );
        $statement->execute([
            'available_at' => time() + $delaySeconds,
            'id' => self::storedId($job),
        ]);
    }

    public function size(string $queue = 'default'): int
    {
        self::assertQueue($queue);

        $statement = $this->pdo->prepare(
            'SELECT COUNT(*) FROM ' . $this->quote($this->table)
            . ' WHERE queue = :queue AND failed_at IS NULL AND reserved_at IS NULL AND available_at <= :now',
        );
        $statement->execute(['queue' => $queue, 'now' => time()]);

        return (int) $statement->fetchColumn();
    }

    public function purge(string $queue = 'default'): int
    {
        self::assertQueue($queue);

        $statement = $this->pdo->prepare(
            'DELETE FROM ' . $this->quote($this->table) . ' WHERE queue = :queue',
        );
        $statement->execute(['queue' => $queue]);

        return $statement->rowCount();
    }

    /**
     * One claim inside an open transaction: select one candidate, take it with
     * a conditional UPDATE, read it back. The row is read after the update so
     * the Job carries the attempt count that includes this reservation.
     */
    private function claim(string $queue, int $now): ?Job
    {
        $table = $this->quote($this->table);

        // Another worker holding the row is not an error: skip it and take the
        // next one. On SQLite BEGIN IMMEDIATE already serializes the writers.
        $lock = $this->driver === 'sqlite' ? '' : ' FOR UPDATE SKIP LOCKED';

        for ($attempt = 0; $attempt < 3; $attempt++) {
            $select = $this->pdo->prepare(
                'SELECT id FROM ' . $table
                . ' WHERE queue = :queue AND failed_at IS NULL AND reserved_at IS NULL AND available_at <= :now'
                . ' ORDER BY id LIMIT 1' . $lock,
            );
            $select->execute(['queue' => $queue, 'now' => $now]);
            $id = $select->fetchColumn();
            $select->closeCursor();

            if ($id === false) {
                return null;
            }

            $id = (int) $id;

            $update = $this->pdo->prepare(
                'UPDATE ' . $table
                . ' SET reserved_at = :now, attempts = attempts + 1'
                . ' WHERE id = :id AND reserved_at IS NULL AND failed_at IS NULL',
            );
            $update->execute(['now' => $now, 'id' => $id]);

            if ($update->rowCount() !== 1) {
                // The conditional UPDATE is the real claim. Losing it means a
                // worker without a lock took the row first; try the next one.
                continue;
            }

            $row = $this->pdo->prepare(
                'SELECT * FROM ' . $table . ' WHERE id = :id',
            );
            $row->execute(['id' => $id]);
            $fetched = $row->fetch(\PDO::FETCH_ASSOC);
            $row->closeCursor();

            if (!is_array($fetched)) {
                throw QueueError::row($id);
            }

            return $this->hydrate($fetched);
        }

        return null;
    }

    /**
     * @param array<string, mixed> $row
     */
    private function hydrate(array $row): Job
    {
        $decoded = json_decode((string) $row['payload'], true, 512, JSON_THROW_ON_ERROR);

        if (!is_array($decoded)) {
            throw QueueError::payload('the stored payload is not a JSON object or array');
        }

        /** @var array<string, mixed> $payload */
        $payload = $decoded;

        return new Job(
            id: (int) $row['id'],
            name: (string) $row['name'],
            payload: $payload,
            attempts: (int) $row['attempts'],
            maxAttempts: (int) $row['max_attempts'],
            queue: (string) $row['queue'],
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

    private function quote(string $identifier): string
    {
        return $this->driver === 'mysql' ? '`' . $identifier . '`' : '"' . $identifier . '"';
    }

    /**
     * PostgreSQL keeps index names in the schema, so two queue tables must not
     * derive the same name. A hash of the table name stays under every
     * driver's 64-character identifier limit.
     */
    private function indexName(): string
    {
        return substr($this->table, 0, 32) . '_' . substr(hash('sha256', $this->table), 0, 16) . '_idx';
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
        if (preg_match(self::QUEUE_PATTERN, $queue) !== 1) {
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
