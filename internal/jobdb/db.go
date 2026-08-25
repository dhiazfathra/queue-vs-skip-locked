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
	enqueued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	-- when the CURRENT claim was taken. Stale-claim recovery must compare
	-- against this, never enqueued_at: under saturation a job's enqueued_at is
	-- already older than stale-after by the time anyone claims it, so
	-- comparing enqueued_at made every in-flight job instantly "stale" and
	-- reclaimable by a sibling worker -- mass spurious duplicate processing.
	claimed_at TIMESTAMPTZ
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

// Open connects with pgxpool's default pool size.
func Open(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	return OpenN(ctx, dsn, 0)
}

// OpenN connects with an explicit MaxConns. pgxpool defaults to max(4, NumCPU)
// -- about 10 here -- which silently caps how many statements can be in flight
// at once. The open-loop producer allows 256 concurrent enqueues, so against a
// default pool it queued 256 arrivals behind ~10 connections, filled its
// in-flight cap, and DROPPED 12% of the offered load (2,318 of 20,000) the
// moment Postgres got busy. A load generator that throttles itself when the
// backend slows is the closed-loop bug all over again, one layer down.
func OpenN(ctx context.Context, dsn string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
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
