// BullMQ worker arm: concurrency = process.env.CONCURRENCY, durable Redis
// stream-backed queue, at-least-once via BullMQ's lock/stall mechanism.
// claims/completions rows go to Postgres so reconcile can treat every arm
// identically.
import { Worker } from 'bullmq';
import pg from 'pg';

const concurrency = parseInt(process.env.CONCURRENCY || '4', 10);
const workId = process.env.WORKER_ID || 'w0';
const workMs = parseInt(process.env.WORK_MS || '5', 10);
const crashOnJobId = process.env.CRASH_ON_JOB_ID ? parseInt(process.env.CRASH_ON_JOB_ID, 10) : null;

const client = new pg.Client({ connectionString: process.env.POSTGRES_DSN });
await client.connect();

const worker = new Worker('jobs', async (job) => {
  await client.query('INSERT INTO claims (job_id, worker_id) VALUES ($1,$2)', [job.data.id, workId]);
  await new Promise(r => setTimeout(r, workMs));
  if (crashOnJobId !== null && job.data.id === crashOnJobId) {
    process.exit(137); // simulate crash: no ack, BullMQ's stalled-job recovery redelivers
  }
  await client.query('INSERT INTO completions (job_id, worker_id) VALUES ($1,$2)', [job.data.id, workId]);
}, {
  connection: { host: 'localhost', port: parseInt(process.env.REDIS_PORT || '6379', 10) },
  concurrency,
  stalledInterval: 2000, // detect a crashed worker's job as stalled quickly for redelivery
  maxStalledCount: 3,
});

worker.on('error', (e) => console.error('worker error', e));
process.on('SIGTERM', async () => { await worker.close(); await client.end(); process.exit(0); });
