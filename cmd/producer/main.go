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

func main() {
	arm := flag.String("arm", "skiplocked", "skiplocked|rabbitmq")
	dsn := flag.String("dsn", os.Getenv("POSTGRES_DSN"), "postgres dsn")
	amqpURL := flag.String("amqp", os.Getenv("AMQP_URL"), "amqp url")
	rate := flag.Float64("rate", 100, "jobs/sec, open-loop")
	dur := flag.Duration("dur", 10*time.Second, "producing duration")
	startID := flag.Int64("start-id", 1, "first job id (deterministic ids, monotonic per rep)")
	flag.Parse()

	ctx := context.Background()
	pool, err := jobdb.Open(ctx, *dsn)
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
	const maxInFlight = 256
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
	wg.Wait()
	elapsed := time.Since(start)
	n = sent
	fmt.Printf("offered %d, sent %d, dropped %d, late %d, achieved %.1f/s over %.1fs\n",
		total, sent, dropped, late, float64(sent)/elapsed.Seconds(), elapsed.Seconds())
	// A handful of late ticks is OS sleep granularity, not saturation; warn
	// only when arrivals were actually dropped or lateness exceeds 1%.
	if dropped > 0 || float64(late) > 0.01*float64(total) {
		fmt.Printf("WARNING: load generator could not hold the offered rate (dropped=%d late=%d)\n", dropped, late)
	}
	fmt.Printf("produced %d jobs, last_id=%d\n", n, id-1)
}

// enqueue plants the ground-truth row and publishes the job for one arm.
func enqueue(ctx context.Context, pool *pgxpool.Pool, ch *amqp.Channel, arm string, id int64) error {
	payload := fmt.Sprintf(`{"id":%d}`, id)
	if _, err := pool.Exec(ctx, `INSERT INTO planted (job_id) VALUES ($1)`, id); err != nil {
		return fmt.Errorf("plant: %w", err)
	}
	switch arm {
	case "skiplocked":
		if _, err := pool.Exec(ctx, `INSERT INTO jobs (job_id, payload) VALUES ($1,$2)`, id, payload); err != nil {
			return fmt.Errorf("enqueue: %w", err)
		}
	case "rabbitmq":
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
