// producer enqueues jobs open-loop: a fixed-rate ticker fires enqueues on
// their own schedule regardless of consumer speed, so a slow consumer shows
// up as growing backlog/latency, never as a throttled producer.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"queue-vs-skip-locked/internal/jobdb"
)

// maxInFlight caps concurrent enqueues; arrivals beyond it are dropped and
// reported rather than delaying the arrival schedule. It is deliberately much
// larger than maxPoolConns: an arrival that waits for a connection is still an
// arrival that happened on schedule, whereas a DROPPED arrival is offered load
// that silently never existed. 256 was too tight -- a brief Postgres stall
// while the worker committed was enough to drop 0.5% of the offered rate.
const maxInFlight = 1024

// maxPoolConns bounds real Postgres connections (max_connections=300, shared
// with the workers).
const maxPoolConns = 96

func main() {
	arm := flag.String("arm", "skiplocked", "skiplocked|rabbitmq")
	dsn := flag.String("dsn", os.Getenv("POSTGRES_DSN"), "postgres dsn")
	amqpURL := flag.String("amqp", os.Getenv("AMQP_URL"), "amqp url")
	rate := flag.Float64("rate", 100, "jobs/sec, open-loop")
	dur := flag.Duration("dur", 10*time.Second, "producing duration")
	startID := flag.Int64("start-id", 1, "first job id (deterministic ids, monotonic per rep)")
	flag.Parse()

	ctx := context.Background()
	// One connection per in-flight enqueue slot, so the ground-truth insert
	// never becomes the thing that limits the offered rate.
	pool, err := jobdb.OpenN(ctx, *dsn, maxPoolConns)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	var ch *amqp.Channel
	var conn *amqp.Connection
	if *arm == "rabbitmq" {
		conn, err = amqp.Dial(*amqpURL)
		if err != nil {
			log.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		ch, err = conn.Channel()
		if err != nil {
			log.Fatal(err)
		}
		defer func() { _ = ch.Close() }()
		if err := ch.Confirm(false); err != nil {
			log.Fatal(err)
		}
		if _, err := ch.QueueDeclare("jobs", true, false, false, false, nil); err != nil {
			log.Fatal(err)
		}
	}

	id := *startID
	var n int

	// OPEN LOOP. The arrival schedule is absolute -- tick i fires at
	// start+i*interval regardless of how long an enqueue takes -- and each
	// enqueue runs concurrently up to maxInFlight. Sleeping for `interval`
	// AFTER each enqueue instead would make the real period
	// interval+enqueue_latency, so the offered rate would collapse exactly
	// when the backend slowed down: a closed loop that hides the saturation
	// this benchmark exists to measure. At 500/s that bug produced 103/s.
	interval := time.Duration(float64(time.Second) / *rate)
	total := int(float64(*rate) * dur.Seconds())
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var sent, dropped, late int

	start := time.Now()
	for i := 0; i < total; i++ {
		due := start.Add(time.Duration(i) * interval)
		if d := time.Until(due); d > 0 {
			time.Sleep(d)
		} else if -d > interval {
			// Behind schedule by more than one interval: the load generator
			// itself could not keep up. Record it rather than let it silently
			// bias the arrival rate.
			mu.Lock()
			late++
			mu.Unlock()
		}

		select {
		case sem <- struct{}{}:
		default:
			// All in-flight slots busy: this arrival is dropped, exactly as
			// k6 reports dropped_iterations, instead of delaying the schedule.
			mu.Lock()
			dropped++
			mu.Unlock()
			continue
		}

		jobID := id
		id++
		wg.Add(1)
		go func(jobID int64) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := enqueue(ctx, pool, ch, *arm, jobID); err != nil {
				log.Fatalf("enqueue %d: %v", jobID, err)
			}
			mu.Lock()
			sent++
			mu.Unlock()
		}(jobID)
	}
	// The ARRIVAL SCHEDULE ends when the last tick fires. Measuring achieved
	// rate over time-after-wg.Wait() folded the tail flush of still-in-flight
	// enqueues into the denominator, understating the offered rate (423/s of
	// an offered 500/s on a run that had actually dropped nothing) and firing
	// the saturation warning on a healthy producer.
	schedElapsed := time.Since(start)
	wg.Wait()
	flush := time.Since(start) - schedElapsed
	elapsed := schedElapsed
	n = sent
	fmt.Printf("offered %d, sent %d, dropped %d, late %d, achieved %.1f/s over %.1fs (tail flush %.1fs)\n",
		total, sent, dropped, late, float64(sent)/elapsed.Seconds(), elapsed.Seconds(), flush.Seconds())
	// The gate is the ACHIEVED rate, not the raw late count. At 500/s the
	// interval is 2ms, so ~2-3% of ticks slip past one interval purely on OS
	// sleep granularity while the producer still delivers 99.5% of the
	// offered rate. Warning on `late` alone fired on every healthy run and
	// trained the reader to ignore the one signal that matters.
	achieved := float64(sent) / elapsed.Seconds()
	if dropped > 0 || achieved < 0.99**rate {
		fmt.Printf("WARNING: load generator could not hold the offered rate (dropped=%d late=%d achieved=%.1f/s of %.1f/s)\n",
			dropped, late, achieved, *rate)
	}
	fmt.Printf("produced %d jobs, last_id=%d\n", n, id-1)
}

// enqueue plants the ground-truth row and publishes the job for one arm.
func enqueue(ctx context.Context, pool *pgxpool.Pool, ch *amqp.Channel, arm string, id int64) error {
	payload := fmt.Sprintf(`{"id":%d}`, id)
	switch arm {
	case "skiplocked":
		// Ground truth and the enqueue land in ONE statement, so one commit.
		// Two separate Execs meant two fsync'd commits per job: at 500/s that
		// is 1,000 commits/s on top of the worker's own, and the producer
		// dropped ~5% of arrivals waiting on them -- the load generator
		// throttling itself under backend pressure, which is the exact bias
		// this benchmark must not have. It is also more correct: a crash
		// between the two Execs used to plant a job that was never enqueued,
		// which reconcile would count as permanent backlog.
		if _, err := pool.Exec(ctx, `
			WITH p AS (INSERT INTO planted (job_id) VALUES ($1))
			INSERT INTO jobs (job_id, payload) VALUES ($1,$2)`, id, payload); err != nil {
			return fmt.Errorf("plant+enqueue: %w", err)
		}
		return nil
	case "rabbitmq":
		// The broker arms cannot share a commit with the publish, so the
		// plant is its own (single) commit, then the publish is confirmed.
		if _, err := pool.Exec(ctx, `INSERT INTO planted (job_id) VALUES ($1)`, id); err != nil {
			return fmt.Errorf("plant: %w", err)
		}
		confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", "jobs", false, false, amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			MessageId:    fmt.Sprintf("%d", id),
			Body:         []byte(payload),
		})
		if err != nil {
			return fmt.Errorf("publish: %w", err)
		}
		if ok, err := confirm.WaitContext(ctx); err != nil || !ok {
			return fmt.Errorf("publisher confirm failed: ok=%v err=%w", ok, err)
		}
	default:
		return fmt.Errorf("unknown arm %s", arm)
	}
	return nil
}
