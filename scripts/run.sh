#!/usr/bin/env bash
# Full sweep: 3 arms x concurrency {1,4,16,64}, REPS reps (rep 1 discarded as
# warm-up), open-loop producer at a fixed rate, then crash injection per arm.
# Skip-if-exists: delete a cell's result file to force a re-measure.
set -euo pipefail
cd "$(dirname "$0")/.."

# Progress is machine-checkable, not inferred from a log tail or from process
# liveness: this repo is the one whose reset_state() wedged for 88 minutes,
# and a wedged run looked exactly like a working one. Report state from
# `scripts/heartbeat.sh status results` and its exit code (0 live / 2 stalled
# / 3 no run), never from `pgrep`.
# shellcheck source=scripts/heartbeat.sh
. "$(dirname "$0")/heartbeat.sh"

REPS=${REPS:-4}
ARMS=${ARMS:-"skiplocked rabbitmq bullmq"}
CONCS=${CONCS:-"1 4 16 64"}
RATE=${RATE:-500} # jobs/sec, open-loop, fixed across cells (see README rationale)
DUR=${DUR:-40}    # seconds of producing; 500/s * 40s = 20000 samples, so ~200
# samples sit above the p99 threshold even in the fastest
# arm. 15s gave only ~75 and made p99 a 75-sample estimate.
DRAIN=${DRAIN:-10} # extra seconds after producing stops, to observe backlog drain
WORK_MS=${WORK_MS:-5}
CRASH_CONC=${CRASH_CONC:-64}       # must keep up with RATE at WORK_MS_CRASH: 64/0.08s = 800/s > 500/s
WORK_MS_CRASH=${WORK_MS_CRASH:-80} # wider handler window during crash cells to reliably catch an in-flight job
PG_DSN="postgres://bench:bench@localhost:15432/bench?sslmode=disable"
WORKER_LOG=${WORKER_LOG:-/tmp/qvsl-workers.log}
AMQP_URL="amqp://bench:bench@localhost:5673/"
REDIS_PORT=16379
LOCK=${LOCK:-/tmp/expbrief/benchlock.sh}
ME=queue-vs-skip-locked
RESTART_PID_FILE=/tmp/qvsl-restart-pid
mkdir -p results/raw

export POSTGRES_DSN="$PG_DSN"

wait_pg() {
	for _ in $(seq 60); do
		# with_timeout, not a bare exec: `seq 60` bounds the number of
		# attempts, but one unbounded `docker compose exec` against a wedged
		# daemon blocks forever and the loop never gets its second iteration.
		with_timeout 10 docker compose exec -T postgres pg_isready -U bench -d bench >/dev/null 2>&1 && return 0
		hb_tick
		sleep 1
	done
	echo "postgres never became healthy" >&2
	return 1
}

migrate() {
	# Bounded like every other container exec in this script.
	with_timeout 60 docker compose exec -T postgres psql -U bench -d bench -v ON_ERROR_STOP=1 <<'SQL' >/dev/null
CREATE TABLE IF NOT EXISTS planted (job_id BIGINT PRIMARY KEY, enqueued_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS jobs (job_id BIGINT PRIMARY KEY, payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', enqueued_at TIMESTAMPTZ NOT NULL DEFAULT now());
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS jobs_status_idx ON jobs (status, job_id);
CREATE TABLE IF NOT EXISTS claims (id BIGSERIAL PRIMARY KEY, job_id BIGINT NOT NULL, worker_id TEXT NOT NULL, claimed_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS claims_job_idx ON claims (job_id);
CREATE TABLE IF NOT EXISTS completions (id BIGSERIAL PRIMARY KEY, job_id BIGINT NOT NULL, worker_id TEXT NOT NULL, completed_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS completions_job_idx ON completions (job_id);
SQL
}

# docker compose exec has no timeout of its own, and `|| true` cannot fire on a
# call that never returns: a stuck `rabbitmqctl purge_queue` blocked one run for
# 88 minutes with no worker and no producer alive. Every reset call is bounded.
with_timeout() { # seconds cmd...
	local secs=$1
	shift
	"$@" &
	local pid=$!
	local waited=0
	while kill -0 "$pid" 2>/dev/null; do
		if [ "$waited" -ge "$secs" ]; then
			kill -9 "$pid" 2>/dev/null || true
			echo "TIMEOUT after ${secs}s: $*" >&2
			return 1
		fi
		sleep 1
		waited=$((waited + 1))
	done
	wait "$pid" 2>/dev/null || true
}

reset_state() {
	# All FOUR container execs are bounded. The psql TRUNCATE was still a bare
	# `docker compose exec` -- only the redis and rabbitmq calls had been
	# wrapped -- so the reset step retained exactly the unbounded call that
	# hung a previous run. `|| true` cannot fire on a call that never returns.
	hb_tick
	with_timeout 60 docker compose exec -T postgres psql -U bench -d bench -v ON_ERROR_STOP=1 -c "TRUNCATE planted, jobs, claims, completions" >/dev/null
	hb_tick
	with_timeout 30 docker compose exec -T redis redis-cli FLUSHALL >/dev/null || true
	with_timeout 30 docker compose exec -T rabbitmq rabbitmqctl purge_queue jobs >/dev/null 2>&1 || true
	with_timeout 30 docker compose exec -T rabbitmq rabbitmqctl delete_queue jobs >/dev/null 2>&1 || true
	hb_tick
}

# NOTE: every backgrounded worker MUST have its stdout redirected away from
# this function's own stdout. start_workers is called inside a command
# substitution to capture the PID, and a command substitution reads its pipe
# until EOF -- a background child that inherits that pipe holds it open for its
# whole life, so the substitution never returns and the run deadlocks on the
# first cell with a worker polling an empty table forever.
start_workers() {
	local arm=$1 conc=$2 wid=$3 work_ms=${4:-$WORK_MS}
	case $arm in
	skiplocked)
		POSTGRES_DSN="$PG_DSN" ./bin/worker-skiplocked -concurrency "$conc" -id "$wid" -work-ms "$work_ms" -stale-after 2s >>"$WORKER_LOG" 2>&1 &
		echo $!
		;;
	rabbitmq)
		POSTGRES_DSN="$PG_DSN" AMQP_URL="$AMQP_URL" ./bin/worker-rabbitmq -concurrency "$conc" -id "$wid" -work-ms "$work_ms" >>"$WORKER_LOG" 2>&1 &
		echo $!
		;;
	bullmq)
		# `exec` matters: without it $! is the SUBSHELL pid, so the crash
		# injection's `kill -9` killed the shell and left node running --
		# the "crash" cell measured no crash at all.
		(cd bullmq-worker && exec env POSTGRES_DSN="$PG_DSN" REDIS_PORT=$REDIS_PORT CONCURRENCY=$conc WORKER_ID=$wid WORK_MS=$work_ms node worker.mjs) >>"$WORKER_LOG" 2>&1 &
		echo $!
		;;
	esac
}

run_producer() {
	local arm=$1 dur=$2
	case $arm in
	skiplocked) ./bin/producer -arm skiplocked -dsn "$PG_DSN" -rate "$RATE" -dur "${dur}s" ;;
	rabbitmq) ./bin/producer -arm rabbitmq -dsn "$PG_DSN" -amqp "$AMQP_URL" -rate "$RATE" -dur "${dur}s" ;;
	bullmq) (cd bullmq-worker && POSTGRES_DSN="$PG_DSN" REDIS_PORT=$REDIS_PORT RATE=$RATE DUR_MS=$((dur * 1000)) node producer.mjs) ;;
	esac
}

run_cell() {
	local arm=$1 conc=$2 rep=$3 crash=$4
	local tag="${arm}-c${conc}-rep${rep}"
	[ "$crash" = "1" ] && tag="${tag}-crash"
	local outfile="results/raw/${tag}.json"
	if [ -f "$outfile" ]; then
		hb_cell "$tag"
		hb_done "$tag" skip
		return 0
	fi
	hb_cell "$tag"
	echo "=== $tag ==="
	reset_state

	local work_ms=$WORK_MS
	[ "$crash" = "1" ] && work_ms=$WORK_MS_CRASH

	local pids=()
	pids+=("$(start_workers "$arm" "$conc" w0 "$work_ms")")

	local crash_pid=""
	rm -f "$RESTART_PID_FILE"
	if [ "$crash" = "1" ]; then
		# SIGKILL one worker process partway through the load window: a real
		# kill -9, not a simulated exit, so in-flight (claimed, unacked/
		# unfinished) jobs are left exactly as an OS-level crash would.
		crash_pid=${pids[0]}
		(
			sleep "$(echo "$DUR/2" | bc)"
			hb_tick
			kill -9 "$crash_pid" 2>/dev/null || true
			start_workers "$arm" "$conc" w1r "$work_ms" >"$RESTART_PID_FILE"
		) &
	fi

	run_producer "$arm" "$DUR"
	hb_tick
	sleep "$DRAIN"
	hb_tick

	# The crash cell's REPLACEMENT worker used to be started, its pid written
	# to a file, and then never killed -- it survived into every later cell of
	# the same arm, consuming jobs at the wrong concurrency and with a stale
	# worker id. Read it back and kill it with the rest.
	local restart_pid=""
	[ -f "$RESTART_PID_FILE" ] && restart_pid=$(cat "$RESTART_PID_FILE" 2>/dev/null || true)
	for p in "${pids[@]}" "$crash_pid" "$restart_pid"; do
		[ -n "$p" ] && kill "$p" 2>/dev/null || true
	done
	# SIGTERM, then grace: the Go workers finish the job already claimed
	# (context.WithoutCancel) and BullMQ's worker.close() drains active jobs,
	# so an orderly shutdown does not manufacture claimed-never-completed
	# rows that reconcile would score as real data loss.
	sleep 4
	pkill -f "worker.mjs" 2>/dev/null || true
	sleep 1

	# bash 3.2 (the macOS system bash) treats "${arr[@]}" on an EMPTY array as an
	# unbound variable under `set -u`, so the empty-array expansion needs the
	# ${arr[@]+...} guard rather than being spliced in directly.
	local crash_flag=()
	[ "$crash" = "1" ] && crash_flag=(-crash)
	if go run ./cmd/reconcile -dsn "$PG_DSN" -arm "$arm" -concurrency "$conc" -rep "$rep" -wall "$DUR" \
		${crash_flag[@]+"${crash_flag[@]}"} -out results/raw; then
		hb_done "$tag" ok
	else
		hb_done "$tag" fail
		return 1
	fi
}

echo "acquiring benchmark lock..."
if [ -x "$LOCK" ]; then
	got=""
	for _ in $(seq 1 8); do
		if "$LOCK" acquire "$ME"; then
			got=yes
			break
		fi
		echo "still queued: $("$LOCK" status 2>/dev/null || true); re-issuing acquire"
	done
	[ -n "$got" ] || {
		echo "lock not acquired after 8 attempts; re-run to resume"
		exit 1
	}
else
	echo "WARNING: $LOCK not found/executable; proceeding WITHOUT the shared lock" >&2
fi
# The lock is reclaimable as stale after 45 idle minutes; the full sweep runs
# longer than that, so it must keep its own mtime fresh or a concurrent
# experiment will legitimately steal it mid-run.
if [ -x "$LOCK" ]; then
	(while true; do
		sleep 120
		"$LOCK" heartbeat "$ME" >/dev/null 2>&1 || exit 0
	done) &
	HEARTBEAT_PID=$!
fi
cleanup() {
	[ -n "${HEARTBEAT_PID:-}" ] && kill "$HEARTBEAT_PID" 2>/dev/null || true
	[ -x "$LOCK" ] && "$LOCK" release "$ME" >/dev/null 2>&1 || true
}
trap cleanup EXIT

wait_pg
migrate

# total cells = arms x concurrencies x reps, plus one crash cell per arm
n_arms=$(set -- $ARMS && echo $#)
n_concs=$(set -- $CONCS && echo $#)
hb_init $((n_arms * n_concs * REPS + n_arms))

for arm in $ARMS; do
	for conc in $CONCS; do
		for rep in $(seq 1 "$REPS"); do
			run_cell "$arm" "$conc" "$rep" 0
		done
	done
	# One crash-injection rep per arm, at a concurrency that KEEPS UP with the
	# offered rate. At concurrency 4 with 80ms handler work the arm offers
	# 500/s and can absorb ~50/s, so 17,800 of 20,000 jobs sat in backlog and
	# a job the crashed worker had claimed was requeued BEHIND all of them.
	# reconcile then scored it claimed-but-never-completed -- i.e. as data
	# loss -- when it was simply awaiting redelivery. That produced a
	# "bullmq loses 4 jobs" result that is not a loss at all. Unsaturated,
	# backlog is ~0 and a claimed-never-completed job really is lost.
	run_cell "$arm" "$CRASH_CONC" 1 1
done
hb_finish

cleanup
trap - EXIT

python3 scripts/summarize.py
