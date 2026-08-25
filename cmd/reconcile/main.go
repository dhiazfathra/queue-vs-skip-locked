// reconcile computes exact set arithmetic against Postgres ground truth
// (the `planted` table) and writes one JSON result per cell/rep.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"time"

	"queue-vs-skip-locked/internal/jobdb"
)

type Result struct {
	Arm               string  `json:"arm"`
	Concurrency       int     `json:"concurrency"`
	Rep               int     `json:"rep"`
	Crash             bool    `json:"crash"`
	Planted           int     `json:"planted"`
	Completed         int     `json:"completed_distinct"`
	Lost              int     `json:"lost"`
	Backlog           int     `json:"backlog"`
	Duplicated        int     `json:"duplicated"`
	DuplicateCount    int     `json:"duplicate_completion_rows"`
	Redelivered       int     `json:"redelivered"`
	ThroughputJPS     float64 `json:"throughput_jobs_per_sec"`
	ClaimP50Ms        float64 `json:"claim_latency_p50_ms"`
	ClaimP99Ms        float64 `json:"claim_latency_p99_ms"`
	E2EP50Ms          float64 `json:"e2e_latency_p50_ms"`
	E2EP99Ms          float64 `json:"e2e_latency_p99_ms"`
	RedeliveryP50Ms   float64 `json:"redelivery_delay_p50_ms"`
	RedeliveryP99Ms   float64 `json:"redelivery_delay_p99_ms"`
	SampleCount       int     `json:"e2e_sample_count"`
	WallSeconds       float64 `json:"wall_seconds"`
	CompletedInWindow int     `json:"completed_within_load_window"`
	SustainedJPS      float64 `json:"sustained_throughput_jobs_per_sec"`
}

func pct(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	sort.Float64s(xs)
	idx := int(p * float64(len(xs)-1))
	return xs[idx]
}

func main() {
	dsn := flag.String("dsn", os.Getenv("POSTGRES_DSN"), "postgres dsn")
	arm := flag.String("arm", "", "arm name")
	concurrency := flag.Int("concurrency", 0, "worker concurrency for this cell")
	rep := flag.Int("rep", 0, "rep number")
	crash := flag.Bool("crash", false, "this rep included crash injection")
	wall := flag.Float64("wall", 0, "measurement wall time in seconds (producer duration)")
	out := flag.String("out", "results/raw", "output dir")
	flag.Parse()

	ctx := context.Background()
	pool, err := jobdb.Open(ctx, *dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	var planted int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM planted`).Scan(&planted); err != nil {
		log.Fatal(err)
	}

	rows, err := pool.Query(ctx, `
		SELECT p.job_id,
		       (SELECT min(claimed_at) FROM claims c WHERE c.job_id = p.job_id) AS first_claim,
		       (SELECT count(*) FROM claims c WHERE c.job_id = p.job_id) AS n_claims,
		       (SELECT max(claimed_at) FROM claims c WHERE c.job_id = p.job_id) AS last_claim,
		       (SELECT min(completed_at) FROM completions cp WHERE cp.job_id = p.job_id) AS first_done,
		       (SELECT count(*) FROM completions cp WHERE cp.job_id = p.job_id) AS n_done,
		       p.enqueued_at
		FROM planted p
		ORDER BY p.job_id`)
	// job ids are monotonic, so the first row is the first enqueue. Without
	// ORDER BY, the load-window end was derived from whatever row Postgres
	// happened to return first, making sustained throughput depend on
	// physical row order.
	if err != nil {
		log.Fatal(err)
	}
	defer rows.Close()

	lost, backlog, dup, dupRows, redelivered := 0, 0, 0, 0, 0
	var claimLat, e2eLat, redeliveryDelay []float64
	completedDistinct := 0
	completedInWindow := 0
	var windowEnd time.Time
	haveWindow := false
	for rows.Next() {
		var jobID int64
		var firstClaim, lastClaim, firstDone *time.Time
		var nClaims, nDone int
		var enqueuedAt time.Time
		if err := rows.Scan(&jobID, &firstClaim, &nClaims, &lastClaim, &firstDone, &nDone, &enqueuedAt); err != nil {
			log.Fatal(err)
		}
		if !haveWindow && *wall > 0 {
			windowEnd = enqueuedAt.Add(time.Duration(*wall * float64(time.Second)))
			haveWindow = true
		}
		if nDone == 0 {
			// A job that was never claimed is BACKLOG, not loss: the producer
			// is open-loop and deliberately offers more than a slow arm can
			// consume, so unconsumed jobs are the expected saturation signal.
			// Only a job that a worker actually claimed and then never
			// completed is an at-least-once violation, and that is the number
			// that disqualifies an arm. Counting backlog as loss reported
			// "5984 lost" for a healthy skip-locked cell at concurrency 1.
			if nClaims == 0 {
				backlog++
			} else {
				lost++
			}
			continue
		}
		completedDistinct++
		// "sustained" throughput only counts jobs that finished inside the
		// load window (enqueue-of-first-job + wall duration): a job that
		// finally drains from backlog long after producing stopped did NOT
		// keep up with the offered rate, even though it eventually completes.
		if firstDone != nil && haveWindow && !firstDone.After(windowEnd) {
			completedInWindow++
		}
		if nDone > 1 {
			dup++
			dupRows += nDone - 1
		}
		if nClaims > 1 {
			redelivered++
			if firstClaim != nil && lastClaim != nil {
				redeliveryDelay = append(redeliveryDelay, lastClaim.Sub(*firstClaim).Seconds()*1000)
			}
		}
		if firstClaim != nil {
			claimLat = append(claimLat, firstClaim.Sub(enqueuedAt).Seconds()*1000)
		}
		if firstDone != nil {
			e2eLat = append(e2eLat, firstDone.Sub(enqueuedAt).Seconds()*1000)
		}
	}

	res := Result{
		Arm: *arm, Concurrency: *concurrency, Rep: *rep, Crash: *crash,
		Planted: planted, Completed: completedDistinct, Lost: lost, Backlog: backlog,
		Duplicated: dup, DuplicateCount: dupRows, Redelivered: redelivered,
		ClaimP50Ms: pct(claimLat, 0.50), ClaimP99Ms: pct(claimLat, 0.99),
		E2EP50Ms: pct(e2eLat, 0.50), E2EP99Ms: pct(e2eLat, 0.99),
		RedeliveryP50Ms: pct(redeliveryDelay, 0.50), RedeliveryP99Ms: pct(redeliveryDelay, 0.99),
		SampleCount: len(e2eLat), WallSeconds: *wall,
		CompletedInWindow: completedInWindow,
	}
	if *wall > 0 {
		res.ThroughputJPS = float64(completedDistinct) / *wall
		res.SustainedJPS = float64(completedInWindow) / *wall
	}

	if err := os.MkdirAll(*out, 0o755); err != nil {
		log.Fatal(err)
	}
	tag := fmt.Sprintf("%s-c%d-rep%d", *arm, *concurrency, *rep)
	if *crash {
		tag += "-crash"
	}
	b, _ := json.MarshalIndent(res, "", "  ")
	if err := os.WriteFile(filepath.Join(*out, tag+".json"), b, 0o644); err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(b))
}
