// worker-rabbitmq implements the RabbitMQ arm: durable queue, manual ack,
// prefetch = concurrency, N goroutine consumers sharing one connection's
// per-goroutine channel. A claims row is written on delivery (covers
// redeliveries after a crash: RabbitMQ redelivers on requeue/reconnect), a
// completions row on ack.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"queue-vs-skip-locked/internal/jobdb"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("POSTGRES_DSN"), "postgres dsn")
	amqpURL := flag.String("amqp", os.Getenv("AMQP_URL"), "amqp url")
	concurrency := flag.Int("concurrency", 4, "consumer goroutines (= prefetch)")
	workID := flag.String("id", "w0", "worker id")
	workMsFlag := flag.Int("work-ms", 5, "simulated handler work, ms")
	flag.Parse()
	workDur := time.Duration(*workMsFlag) * time.Millisecond

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Not the signal context: see worker-skiplocked. Cancelling the stop
	// signal must not tear the DB handle out from under an in-flight job.
	pool, err := jobdb.OpenN(context.Background(), *dsn, int32(*concurrency)+4)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	conn, err := amqp.Dial(*amqpURL)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	var wg sync.WaitGroup
	for i := 0; i < *concurrency; i++ {
		ch, err := conn.Channel()
		if err != nil {
			log.Fatal(err)
		}
		if _, err := ch.QueueDeclare("jobs", true, false, false, false, nil); err != nil {
			log.Fatal(err)
		}
		if err := ch.Qos(1, 0, false); err != nil {
			log.Fatal(err)
		}
		wid := fmt.Sprintf("%s-%d", *workID, i)
		deliveries, err := ch.Consume("jobs", wid, false, false, false, false, nil)
		if err != nil {
			log.Fatal(err)
		}
		wg.Add(1)
		go func(ch *amqp.Channel, deliveries <-chan amqp.Delivery, wid string) {
			defer wg.Done()
			defer func() { _ = ch.Close() }()
			for {
				select {
				case <-ctx.Done():
					return
				case d, ok := <-deliveries:
					if !ok {
						return
					}
					// Everything from here to the ack is uncancellable: a
					// pool.Exec on an already-cancelled context can commit
					// in Postgres and STILL return context.Canceled, leaving
					// a durable claim row for a job this worker then drops.
					// That is indistinguishable from real data loss in the
					// reconciliation, in a cell where nothing crashed.
					fin := context.WithoutCancel(ctx)
					jobID, err := parseJobID(d)
					if err != nil {
						log.Printf("bad delivery: %v", err)
						_ = d.Nack(false, false)
						continue
					}
					if _, err := pool.Exec(fin, `INSERT INTO claims (job_id, worker_id) VALUES ($1,$2)`, jobID, wid); err != nil {
						log.Printf("claim record: %v", err)
					}
					time.Sleep(workDur)
					if envCrashJobID(jobID) {
						os.Exit(137) // die before ack: message stays unacked, RabbitMQ redelivers
					}
					if _, err := pool.Exec(fin, `INSERT INTO completions (job_id, worker_id) VALUES ($1,$2)`, jobID, wid); err != nil {
						log.Printf("completion record: %v", err)
						_ = d.Nack(false, true)
						continue
					}
					if err := d.Ack(false); err != nil {
						log.Printf("ack: %v", err)
					}
				}
			}
		}(ch, deliveries, wid)
	}
	wg.Wait()
}

func parseJobID(d amqp.Delivery) (int64, error) {
	if d.MessageId != "" {
		return strconv.ParseInt(d.MessageId, 10, 64)
	}
	// fallback: parse {"id":N} body
	s := string(d.Body)
	i := strings.Index(s, ":")
	j := strings.Index(s, "}")
	if i < 0 || j < 0 {
		return 0, fmt.Errorf("cannot parse body %q", s)
	}
	return strconv.ParseInt(strings.TrimSpace(s[i+1:j]), 10, 64)
}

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
