#!/usr/bin/env bash
# Full sweep: 3 arms x concurrency {1,4,16,64}, REPS reps (rep 1 discarded as
# warm-up), open-loop producer at a fixed rate, then crash injection per arm.
# Skip-if-exists: delete a cell's result file to force a re-measure.
set -euo pipefail
cd "$(dirname "$0")/.."

REPS=${REPS:-4}
ARMS=${ARMS:-"skiplocked rabbitmq bullmq"}
CONCS=${CONCS:-"1 4 16 64"}
RATE=${RATE:-500}  # jobs/sec, open-loop, fixed across cells (see README rationale)
DUR=${DUR:-15}     # seconds of producing; 500/s * 15s = 7500 samples, ample for p99
DRAIN=${DRAIN:-10} # extra seconds after producing stops, to observe backlog drain
WORK_MS=${WORK_MS:-5}
WORK_MS_CRASH=${WORK_MS_CRASH:-80} # wider handler window during crash cells to reliably catch an in-flight job
PG_DSN="postgres://bench:bench@localhost:15432/bench?sslmode=disable"
WORKER_LOG=${WORKER_LOG:-/tmp/qvsl-workers.log}
AMQP_URL="amqp://bench:bench@localhost:5673/"
REDIS_PORT=16379
LOCK=${LOCK:-/tmp/expbrief/benchlock.sh}
ME=queue-vs-skip-locked
mkdir -p results/raw

export POSTGRES_DSN="$PG_DSN"

wait_pg() {
	for _ in $(seq 60); do
		docker compose exec -T postgres pg_isready -U bench -d bench >/dev/null 2>&1 && return 0
		sleep 1
	done
	echo "postgres never became healthy" >&2
	return 1
}

migrate() {
	docker compose exec -T postgres psql -U bench -d bench -v ON_ERROR_STOP=1 <<'SQL' >/dev/null
CREATE TABLE IF NOT EXISTS planted (job_id BIGINT PRIMARY KEY, enqueued_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS jobs (job_id BIGINT PRIMARY KEY, payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', enqueued_at TIMESTAMPTZ NOT NULL DEFAULT now());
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
	docker compose exec -T postgres psql -U bench -d bench -v ON_ERROR_STOP=1 -c "TRUNCATE planted, jobs, claims, completions" >/dev/null
	with_timeout 30 docker compose exec -T redis redis-cli FLUSHALL >/dev/null || true
	with_timeout 30 docker compose exec -T rabbitmq rabbitmqctl purge_queue jobs >/dev/null 2>&1 || true
	with_timeout 30 docker compose exec -T rabbitmq rabbitmqctl delete_queue jobs >/dev/null 2>&1 || true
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
		(cd bullmq-worker && POSTGRES_DSN="$PG_DSN" REDIS_PORT=$REDIS_PORT CONCURRENCY=$conc WORKER_ID=$wid WORK_MS=$work_ms node worker.mjs) >>"$WORKER_LOG" 2>&1 &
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
		echo "skip (exists): $outfile"
		return 0
	fi
	echo "=== $tag ==="
	reset_state

	local work_ms=$WORK_MS
	[ "$crash" = "1" ] && work_ms=$WORK_MS_CRASH

	local pids=()
	pids+=("$(start_workers "$arm" "$conc" w0 "$work_ms")")

	local crash_pid=""
	if [ "$crash" = "1" ]; then
		# SIGKILL one worker process partway through the load window: a real
		# kill -9, not a simulated exit, so in-flight (claimed, unacked/
		# unfinished) jobs are left exactly as an OS-level crash would.
		crash_pid=${pids[0]}
		(
			sleep "$(echo "$DUR/2" | bc)"
			kill -9 "$crash_pid" 2>/dev/null || true
			start_workers "$arm" "$conc" w1r "$work_ms" >/tmp/qvsl-restart-pid
		) &
	fi

	run_producer "$arm" "$DUR"
	sleep "$DRAIN"

	for p in "${pids[@]}" "$crash_pid"; do
		[ -n "$p" ] && kill "$p" 2>/dev/null || true
	done
	pkill -f "worker.mjs" 2>/dev/null || true
	sleep 1

	# bash 3.2 (the macOS system bash) treats "${arr[@]}" on an EMPTY array as an
	# unbound variable under `set -u`, so the empty-array expansion needs the
	# ${arr[@]+...} guard rather than being spliced in directly.
	local crash_flag=()
	[ "$crash" = "1" ] && crash_flag=(-crash)
	go run ./cmd/reconcile -dsn "$PG_DSN" -arm "$arm" -concurrency "$conc" -rep "$rep" -wall "$DUR" \
		${crash_flag[@]+"${crash_flag[@]}"} -out results/raw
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
trap '[ -x "$LOCK" ] && "$LOCK" release "$ME" || true' EXIT

wait_pg
migrate

for arm in $ARMS; do
	for conc in $CONCS; do
		for rep in $(seq 1 "$REPS"); do
			run_cell "$arm" "$conc" "$rep" 0
		done
	done
	# one crash-injection rep per arm, at the concurrency where it matters most
	run_cell "$arm" 4 1 1
done

"$LOCK" release "$ME" 2>/dev/null || true
trap - EXIT

python3 scripts/summarize.py
