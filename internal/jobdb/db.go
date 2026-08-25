// Package jobdb holds the Postgres schema shared by every arm: it is the
// ground truth for planted jobs, claims, and completions regardless of
// whether the actual queue transport is Postgres, RabbitMQ, or BullMQ/Redis.
package jobdb

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

const Schema = `
CREATE TABLE IF NOT EXISTS planted (
	job_id BIGINT PRIMARY KEY,
	enqueued_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- skip-locked's own queue table: also doubles as ground truth for that arm.
CREATE TABLE IF NOT EXISTS jobs (
	job_id BIGINT PRIMARY KEY,
	payload TEXT NOT NULL,
	status TEXT NOT NULL DEFAULT 'pending',
	enqueued_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS jobs_status_idx ON jobs (status, job_id);
CREATE TABLE IF NOT EXISTS claims (
	id BIGSERIAL PRIMARY KEY,
	job_id BIGINT NOT NULL,
	worker_id TEXT NOT NULL,
	claimed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS claims_job_idx ON claims (job_id);
CREATE TABLE IF NOT EXISTS completions (
	id BIGSERIAL PRIMARY KEY,
	job_id BIGINT NOT NULL,
	worker_id TEXT NOT NULL,
	completed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS completions_job_idx ON completions (job_id);
`

func Open(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		return nil, fmt.Errorf("ping: %w", err)
	}
	return pool, nil
}

func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, Schema)
	return err
}

// Reset wipes all rows for a fresh cell/rep, keeping the schema.
func Reset(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `TRUNCATE planted, jobs, claims, completions`)
	return err
}
