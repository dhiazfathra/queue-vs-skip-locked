// worker-skiplocked implements the Postgres-as-queue arm: N goroutines each
// loop a SELECT ... FOR UPDATE SKIP LOCKED claim, simulate handler work, then
// mark done. A claims row is inserted on every claim (including redeliveries
// of jobs whose previous worker crashed before marking done), and a
// completions row on every finish, giving reconcile the same ground-truth
// shape as the other arms.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"queue-vs-skip-locked/internal/jobdb"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("POSTGRES_DSN"), "postgres dsn")
	concurrency := flag.Int("concurrency", 4, "worker goroutines")
	workID := flag.String("id", "w0", "worker id, distinguishes crash-test instances")
	workMs := flag.Int("work-ms", 5, "simulated handler work, ms")
	claimStaleAfter := flag.Duration("stale-after", 3*time.Second, "reclaim jobs stuck 'claimed' longer than this (crash recovery)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The pool deliberately does NOT take the signal context: cancelling it
	// means "stop accepting new work", not "tear down the database handle
	// under a job that is already in flight".
	pool, err := jobdb.OpenN(context.Background(), *dsn, int32(*concurrency)+4)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	var wg sync.WaitGroup
	for i := 0; i < *concurrency; i++ {
		wg.Add(1)
		wid := fmt.Sprintf("%s-%d", *workID, i)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				// context.WithoutCancel: once a claim transaction starts it
				// must run to completion. A Commit issued on an
				// already-cancelled context is AMBIGUOUS -- pgx can return
				// context.Canceled after Postgres has already applied the
				// COMMIT -- so a worker shutting down would leave the claim
				// durable in the database while silently abandoning the job,
				// with no log line and no error. That produced exactly one
				// claimed-but-never-completed row per orderly SIGTERM, which
				// reconcile then scored as real at-least-once data loss in a
				// cell where nothing had crashed. The loop-top ctx check
				// above is the stop signal; a job in progress always drains.
				got, err := claimAndProcess(context.WithoutCancel(ctx), pool, wid, *workMs, *claimStaleAfter)
				if err != nil {
					if errors.Is(err, context.Canceled) {
						return
					}
					log.Printf("worker %s: %v", wid, err)
					time.Sleep(50 * time.Millisecond)
					continue
				}
				if !got {
					time.Sleep(10 * time.Millisecond) // no work available
				}
			}
		}()
	}
	wg.Wait()
}

// claimAndProcess claims one job (a fresh 'pending' one, or a 'claimed' one
// stale past staleAfter, standing in for redelivery after a crash), does the
// work, marks it done. Returns got=false if nothing was claimable.
func claimAndProcess(ctx context.Context, pool *pgxpool.Pool, workerID string, workMs int, staleAfter time.Duration) (bool, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	// TWO targeted queries, never one OR. Combining them as
	//   WHERE status='pending' OR (status='claimed' AND claimed_at < ...)
	// makes the predicate non-sargable: the planner falls back to walking
	// jobs_pkey in job_id order and filtering, so every claim re-scans the
	// whole prefix of already-completed rows. Measured with 19k completed
	// rows ahead of the queue, ONE claim cost 38,210 shared buffer hits and
	// 8.4ms ("Rows Removed by Filter: 19000") against 5 buffers and 0.19ms
	// for the split version -- a 7,600x difference that grows with every job
	// finished. That is a defect in this claim loop, not a property of
	// Postgres, and left in place it would have reported skip-locked as
	// several times slower per worker than the brokers.
	var jobID int64
	err = tx.QueryRow(ctx, `
		SELECT job_id FROM jobs
		WHERE status = 'pending'
		ORDER BY job_id
		FOR UPDATE SKIP LOCKED
		LIMIT 1`).Scan(&jobID)
	if errors.Is(err, pgx.ErrNoRows) {
		// No fresh work: fall back to reclaiming a job whose worker claimed
		// it and then died without finishing (crash recovery).
		err = tx.QueryRow(ctx, `
			SELECT job_id FROM jobs
			WHERE status = 'claimed' AND claimed_at < now() - $1::interval
			ORDER BY job_id
			FOR UPDATE SKIP LOCKED
			LIMIT 1`, staleAfter.String()).Scan(&jobID)
	}
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE jobs SET status='claimed', claimed_at=now() WHERE job_id=$1`, jobID); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO claims (job_id, worker_id) VALUES ($1,$2)`, jobID, workerID); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}

	// Simulated handler work happens OUTSIDE the claiming transaction so a
	// crash here leaves the job 'claimed' but unfinished, exactly like a
	// crashed consumer holding an unacked broker message.
	time.Sleep(time.Duration(workMs) * time.Millisecond)
	if envCrashJobID(jobID) {
		os.Exit(137) // simulate SIGKILL-equivalent mid-job death for this job id
	}

	tx2, err := pool.Begin(ctx)
	if err != nil {
		return true, err
	}
	defer tx2.Rollback(ctx) //nolint:errcheck
	if _, err := tx2.Exec(ctx, `UPDATE jobs SET status='done' WHERE job_id=$1`, jobID); err != nil {
		return true, err
	}
	if _, err := tx2.Exec(ctx, `INSERT INTO completions (job_id, worker_id) VALUES ($1,$2)`, jobID, workerID); err != nil {
		return true, err
	}
	return true, tx2.Commit(ctx)
}

// envCrashJobID lets the crash-injection harness ask one specific worker
// process to die on one specific job id, deterministically, instead of
// racing an external `kill` against an unknown in-flight job.
func envCrashJobID(jobID int64) bool {
	v := os.Getenv("CRASH_ON_JOB_ID")
	if v == "" {
		return false
	}
	target, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return false
	}
	return jobID == target
}
