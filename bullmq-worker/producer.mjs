// Open-loop BullMQ producer: plants ground truth in Postgres and adds jobs to
// the queue on an ABSOLUTE arrival schedule, mirroring cmd/producer for the
// other arms.
//
// Tick i fires at start + i*interval regardless of how long an enqueue takes,
// and enqueues run concurrently up to MAX_IN_FLIGHT. Awaiting the enqueue and
// THEN sleeping for `interval` would make the real period
// interval+enqueue_latency, so the offered rate would collapse exactly when the
// backend slowed down: a closed loop that hides the saturation this benchmark
// exists to measure. That bug delivered 103/s against an offered 500/s in the
// Go producer before it was fixed here too.
import { Queue } from "bullmq";
import pg from "pg";

const rate = parseFloat(process.env.RATE || "100");
const durMs = parseFloat(process.env.DUR_MS || "10000");
const startId = parseInt(process.env.START_ID || "1", 10);
const MAX_IN_FLIGHT = 256;

const queue = new Queue("jobs", {
  connection: {
    host: "localhost",
    port: parseInt(process.env.REDIS_PORT || "6379", 10),
  },
});
// A single pg.Client serialises every query on one socket. With 256 enqueues
// in flight at 500/s that made the Node load generator itself the bottleneck,
// while the Go arms used a real pgxpool -- an unfair comparison caused by the
// harness, not by BullMQ. Use a pool sized like the in-flight cap.
const client = new pg.Pool({
  connectionString: process.env.POSTGRES_DSN,
  max: 32,
});

const intervalMs = 1000 / rate;
const total = Math.round((rate * durMs) / 1000);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let id = startId;
let sent = 0;
let dropped = 0;
let late = 0;
let inFlight = 0;
const pending = new Set();

const start = Date.now();
for (let i = 0; i < total; i++) {
  const due = start + i * intervalMs;
  const delay = due - Date.now();
  if (delay > 0) {
    await sleep(delay);
  } else if (-delay > intervalMs) {
    // Behind schedule by more than one interval: the load generator itself
    // could not keep up. Recorded rather than allowed to bias the rate.
    late++;
  }

  if (inFlight >= MAX_IN_FLIGHT) {
    // All in-flight slots busy: drop this arrival instead of delaying the
    // schedule, the same way k6 reports dropped_iterations.
    dropped++;
    continue;
  }

  const jobId = id++;
  inFlight++;
  const p = (async () => {
    await client.query("INSERT INTO planted (job_id) VALUES ($1)", [jobId]);
    await queue.add(
      "job",
      { id: jobId },
      {
        jobId: `job-${jobId}`,
        removeOnComplete: true,
        removeOnFail: true,
        attempts: 5,
        backoff: { type: "fixed", delay: 200 },
      },
    );
    sent++;
  })()
    .catch((err) => {
      console.error(`enqueue ${jobId} failed: ${err.message}`);
      process.exitCode = 1;
    })
    .finally(() => {
      inFlight--;
      pending.delete(p);
    });
  pending.add(p);
}
// The arrival schedule ends with the last tick; the tail flush of in-flight
// enqueues is reported separately rather than folded into the achieved rate.
const schedElapsed = (Date.now() - start) / 1000;
await Promise.all([...pending]);
const flush = (Date.now() - start) / 1000 - schedElapsed;

const elapsed = schedElapsed;
console.log(
  `offered ${total}, sent ${sent}, dropped ${dropped}, late ${late}, ` +
    `achieved ${(sent / elapsed).toFixed(1)}/s over ${elapsed.toFixed(1)}s ` +
    `(tail flush ${flush.toFixed(1)}s)`,
);
// The gate is the ACHIEVED rate, not the raw late count: at 500/s the interval
// is 2ms and ~2% of ticks slip a whole interval on timer granularity alone
// while the producer still delivers 99.5% of the offered rate.
const achieved = sent / elapsed;
if (dropped > 0 || achieved < 0.99 * rate) {
  console.log(
    `WARNING: load generator could not hold the offered rate ` +
      `(dropped=${dropped} late=${late} achieved=${achieved.toFixed(1)}/s of ${rate}/s)`,
  );
}
console.log(`produced ${sent} jobs, last_id=${id - 1}`);
await queue.close();
await client.end();
