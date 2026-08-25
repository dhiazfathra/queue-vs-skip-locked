// BullMQ worker arm: concurrency = process.env.CONCURRENCY, durable Redis
// stream-backed queue, at-least-once via BullMQ's lock/stall mechanism.
// claims/completions rows go to Postgres so reconcile can treat every arm
// identically.
import { Worker } from "bullmq";
import pg from "pg";

const concurrency = parseInt(process.env.CONCURRENCY || "4", 10);
const workId = process.env.WORKER_ID || "w0";
const workMs = parseInt(process.env.WORK_MS || "5", 10);
const crashOnJobId = process.env.CRASH_ON_JOB_ID
  ? parseInt(process.env.CRASH_ON_JOB_ID, 10)
  : null;

// pg.Pool, not pg.Client: a Client serialises all queries on one connection,
// which would cap this arm's concurrency at 1 DB operation at a time and make
// BullMQ look slow for a reason that has nothing to do with BullMQ. The Go
// arms use pgxpool; this matches them.
const client = new pg.Pool({
  connectionString: process.env.POSTGRES_DSN,
  max: Math.max(8, concurrency),
});

const worker = new Worker(
  "jobs",
  async (job) => {
    await client.query(
      "INSERT INTO claims (job_id, worker_id) VALUES ($1,$2)",
      [job.data.id, workId],
    );
    await new Promise((r) => setTimeout(r, workMs));
    if (crashOnJobId !== null && job.data.id === crashOnJobId) {
      process.exit(137); // simulate crash: no ack, BullMQ's stalled-job recovery redelivers
    }
    await client.query(
      "INSERT INTO completions (job_id, worker_id) VALUES ($1,$2)",
      [job.data.id, workId],
    );
  },
  {
    connection: {
      host: "localhost",
      port: parseInt(process.env.REDIS_PORT || "6379", 10),
    },
    concurrency,
    // A crashed worker's job cannot be reclaimed until its LOCK expires, and
    // stalledInterval is only how often BullMQ looks. lockDuration defaults to
    // 30s, so with stalledInterval alone this arm had a 30s reclaim timeout
    // while skiplocked ran with -stale-after 2s — a 15x difference in the one
    // quantity the crash cells measure. That is not a durability finding, it is
    // an unmatched variable, and it read as "bullmq lost 40 jobs" because the
    // 40s window ended before the lock expired. Matched to 2s here so all three
    // arms are compared at the same reclaim timeout.
    lockDuration: 2000,
    stalledInterval: 2000, // how often stalled jobs are looked for
    maxStalledCount: 3,
  },
);

worker.on("error", (e) => console.error("worker error", e));
process.on("SIGTERM", async () => {
  await worker.close();
  await client.end();
  process.exit(0);
});
