#!/usr/bin/env bash
# Go vs Kotlin Lockers: latency, SQL calls and fan-out bytes under identical workloads (L5 evidence).
#
# Builds the Kotlin server (gradle installDist), lockersd and the lockersload driver (go/cmd/lockersload),
# starts ONE ephemeral Postgres (initdb, pg_stat_statements preloaded, fsync off), then for each server in
# turn: starts it against a fresh database, runs the same workloads over the real wire protocol, stops it.
# SQL call counts are pg_stat_statements deltas (reset before each measured phase). The result is rendered
# into docs/go/PERF.md.
#
# Usage:
#   scripts/go-vs-kotlin-bench.sh                 # full run, rewrites docs/go/PERF.md (about 8-10 minutes)
#   BENCH_QUICK=1 scripts/go-vs-kotlin-bench.sh   # tiny workloads, writes a temp report (smoke test)
#
# Knobs (defaults in parentheses):
#   BENCH_OUT          report path (docs/go/PERF.md; a temp file when BENCH_QUICK=1)
#   BENCH_ONLY         "kotlin" or "go" to run one server (both); the report then has one column
#   BENCH_WORKLOADS    comma list for the main run (fanout,catchup,batch,snapshot,getall,idle)
#   BENCH_HEAVY        0 skips the saturation fan-out run (1)
#   BENCH_LOAD_ARGS    extra flags for `lockersload run` (e.g. "--rate 150 --fanout 8"); see lockersload run -h
#   BENCH_SKIP_BUILD   1 reuses existing server/run/build/install and go binaries in BENCH_BIN (0)
#   BENCH_BIN          directory for built Go binaries (<work dir>/bin)
#   BENCH_KEEP         1 keeps the work dir (logs, JSON, postgres data) (0)
#   BENCH_GO_BEFORE    comma list of Go result JSONs from an earlier build (a kept work dir's go.json,go-heavy.json);
#                      the report then has a "Go before and after" section
#   BENCH_BEFORE_LABEL one line describing that earlier build (commit, machine state)
#   PG_BIN             directory with initdb/postgres/pg_ctl/psql (PATH, else /opt/homebrew/bin)
#   LOCKERS_FH_WORKSPACE, LOCKERS_MAVEN_REPO   explicit isolated Gradle inputs, as in scripts/claim-load.sh
#
# Both servers run with their default resource limits (room write 50/s, room read 100/s, ...): those are
# identical in Go and Kotlin and Go does not expose them as knobs. Run alone on the machine; do not run
# other builds while it runs. Needs: go, java 17, gradle wrapper deps, postgres binaries, curl, python3.
set -euo pipefail
cd "$(dirname "$0")/.."
REPO=$PWD

QUICK="${BENCH_QUICK:-0}"
ONLY="${BENCH_ONLY:-}"
WORK="$(mktemp -d /tmp/lockers-bench.XXXXXX)"
BIN="${BENCH_BIN:-$WORK/bin}"
OUT_MD="${BENCH_OUT:-docs/go/PERF.md}"
if [[ "$QUICK" == 1 && -z "${BENCH_OUT:-}" ]]; then OUT_MD="$WORK/PERF.quick.md"; fi
mkdir -p "$BIN"

load_avg() { if [[ "$(uname -s)" == Darwin ]]; then sysctl -n vm.loadavg | tr -d '{}' | xargs; else cut -d' ' -f1-3 /proc/loadavg; fi; }
LOAD_START="$(load_avg)"
PIDS=()
PG_STARTED=0
cleanup() {
  for pid in "${PIDS[@]:-}"; do [[ -n "$pid" ]] && kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  if [[ "$PG_STARTED" == 1 ]]; then "$PGB/pg_ctl" -D "$WORK/pgdata" -m immediate stop >/dev/null 2>&1 || true; fi
  if [[ "${BENCH_KEEP:-0}" == 1 ]]; then echo "work dir kept: $WORK"; else rm -rf "$WORK" "${PGSOCK:-/nonexistent}"; fi
}
trap cleanup EXIT

free_port() { python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])'; }

# ---------------------------------------------------------------- binaries
PGB="${PG_BIN:-}"
if [[ -z "$PGB" ]]; then
  if command -v initdb >/dev/null 2>&1; then PGB="$(dirname "$(command -v initdb)")"; else PGB=/opt/homebrew/bin; fi
fi
for b in initdb postgres pg_ctl psql; do
  [[ -x "$PGB/$b" ]] || { echo "FATAL: $PGB/$b not found (install PostgreSQL or set PG_BIN)" >&2; exit 1; }
done

GRADLE_ARGS=()
if [[ -n "${LOCKERS_FH_WORKSPACE:-}" ]]; then GRADLE_ARGS+=("-PfhWorkspace=$LOCKERS_FH_WORKSPACE"); fi
if [[ -n "${LOCKERS_MAVEN_REPO:-}" ]]; then GRADLE_ARGS+=("-Dmaven.repo.local=$LOCKERS_MAVEN_REPO"); fi

KOTLIN_RUN="$REPO/server/run/build/install/run/bin/run"
if [[ "${BENCH_SKIP_BUILD:-0}" != 1 ]]; then
  if [[ "$ONLY" != go ]]; then
    echo "== building the Kotlin server (gradle :server:run:installDist) =="
    ./gradlew -q :server:run:installDist ${GRADLE_ARGS[@]+"${GRADLE_ARGS[@]}"}
  fi
  if [[ "$ONLY" != kotlin ]]; then
    echo "== building lockersd =="
    (cd go && go build -o "$BIN/lockersd" ./cmd/lockersd)
  fi
  echo "== building lockersload =="
  (cd go && go build -o "$BIN/lockersload" ./cmd/lockersload)
fi
[[ "$ONLY" == go || -x "$KOTLIN_RUN" ]] || { echo "FATAL: $KOTLIN_RUN missing" >&2; exit 1; }

# ---------------------------------------------------------------- postgres
PGPORT="$(free_port)"
PGSOCK="$(mktemp -d /tmp/lbpg.XXXXXX)"
echo "== starting ephemeral Postgres on 127.0.0.1:$PGPORT =="
"$PGB/initdb" -D "$WORK/pgdata" -U postgres -A trust -E UTF8 --no-locale --no-sync >"$WORK/initdb.log" 2>&1
"$PGB/pg_ctl" -D "$WORK/pgdata" -l "$WORK/postgres.log" -w -o "-p $PGPORT -k $PGSOCK -c listen_addresses=127.0.0.1 -c fsync=off -c synchronous_commit=off -c full_page_writes=off -c max_connections=300 -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track=all" start >/dev/null
PG_STARTED=1
psql_() { "$PGB/psql" -h 127.0.0.1 -p "$PGPORT" -U postgres -v ON_ERROR_STOP=1 -q "$@"; }
for db in postgres template1; do psql_ -d "$db" -c 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements'; done
PG_STATS_DSN="postgres://postgres@127.0.0.1:$PGPORT/postgres?sslmode=disable"
PG_VERSION="$("$PGB/postgres" --version)"

# ---------------------------------------------------------------- servers
wait_http() { # url name log
  for _ in $(seq 1 120); do
    if curl -fsS "$1" >/dev/null 2>&1; then return 0; fi
    sleep 0.5
  done
  echo "FATAL: $2 never became ready; log tail:" >&2; tail -30 "$3" >&2; exit 1
}

SERVER_PID=""
BASE_URL=""
start_kotlin() {
  psql_ -d postgres -c 'CREATE DATABASE lockers_kotlin'
  local port admin; port="$(free_port)"; admin="$(free_port)"
  LOCKERS_DB_URL="jdbc:postgresql://127.0.0.1:$PGPORT/lockers_kotlin?user=postgres" \
  LOCKERS_REQUIRE_DB=true LOCKERS_HTTP_PORT="$port" LOCKERS_ADMIN_PORT="$admin" \
    "$KOTLIN_RUN" >"$WORK/kotlin.log" 2>&1 &
  SERVER_PID=$!; PIDS+=("$SERVER_PID")
  # The gradle start script execs java; fall back to its child if it did not.
  case "$(ps -o comm= -p "$SERVER_PID" 2>/dev/null)" in
    *java*) ;;
    *) child="$(pgrep -P "$SERVER_PID" | head -1 || true)"; [[ -n "$child" ]] && SERVER_PID="$child" ;;
  esac
  BASE_URL="http://127.0.0.1:$port"
  wait_http "$BASE_URL/readyz" kotlin "$WORK/kotlin.log"
}

start_go() {
  "$BIN/lockersd" --listen 127.0.0.1:0 --storage postgres \
    --dsn "postgres://postgres@127.0.0.1:$PGPORT/postgres?sslmode=disable" --scratch-db \
    >"$WORK/go.out" 2>"$WORK/go.log" &
  SERVER_PID=$!; PIDS+=("$SERVER_PID")
  local addr=""
  for _ in $(seq 1 120); do
    addr="$(sed -n 's/^LISTENING //p' "$WORK/go.out" | head -1)"
    [[ -n "$addr" ]] && break
    kill -0 "$SERVER_PID" 2>/dev/null || { echo "FATAL: lockersd exited:" >&2; tail -20 "$WORK/go.log" >&2; exit 1; }
    sleep 0.5
  done
  [[ -n "$addr" ]] || { echo "FATAL: lockersd never listened" >&2; exit 1; }
  BASE_URL="http://$addr"
  wait_http "$BASE_URL/readyz" go "$WORK/go.log"
}

stop_server() {
  kill "$SERVER_PID" 2>/dev/null || true
  for _ in $(seq 1 40); do kill -0 "$SERVER_PID" 2>/dev/null || break; sleep 0.25; done
  kill -9 "$SERVER_PID" 2>/dev/null || true
  SERVER_PID=""
}

# ---------------------------------------------------------------- workloads
MAIN_ARGS=(--workloads "${BENCH_WORKLOADS:-fanout,catchup,batch,snapshot,getall,idle}")
HEAVY_ARGS=(--workloads fanout --suffix heavy --rate 200 --fanout 10 --duration 10s --warmup 0)
if [[ "$QUICK" == 1 ]]; then
  MAIN_ARGS+=(--warmup 1s --duration 4s --rate 50 --sessions 20 --rooms 10 --fanout 3
    --catchup-sessions 4 --catchup-rooms 4 --catchup-events 100 --batches 12 --batch-rooms 10
    --snap-lockers 300 --snap-count 2 --idle-sessions 10 --idle-duration 5s)
  HEAVY_ARGS+=(--duration 3s --rate 100 --fanout 5 --sessions 20 --rooms 10)
fi
# shellcheck disable=SC2206
EXTRA=(${BENCH_LOAD_ARGS:-})

FAILED=0
run_server() { # label start_fn
  local label=$1 start_fn=$2
  echo; echo "================ $label ================"
  "$start_fn"
  echo "$label ready at $BASE_URL (pid $SERVER_PID)"
  "$BIN/lockersload" run --target "$BASE_URL" --label "$label" --pg-dsn "$PG_STATS_DSN" --pid "$SERVER_PID" \
    "${MAIN_ARGS[@]}" ${EXTRA[@]+"${EXTRA[@]}"} --out "$WORK/$label.json" || FAILED=1
  if [[ "${BENCH_HEAVY:-1}" == 1 ]]; then
    "$BIN/lockersload" run --target "$BASE_URL" --label "$label" --pg-dsn "$PG_STATS_DSN" --pid "$SERVER_PID" \
      "${HEAVY_ARGS[@]}" --out "$WORK/$label-heavy.json" || FAILED=1
  fi
  stop_server
}

[[ "$ONLY" == go ]] || run_server kotlin start_kotlin
[[ "$ONLY" == kotlin ]] || run_server go start_go

# ---------------------------------------------------------------- report
pick() { # label -> comma list of existing result files
  local out="" f
  for f in "$WORK/$1.json" "$WORK/$1-heavy.json"; do [[ -f "$f" ]] && out="${out:+$out,}$f"; done
  echo "$out"
}
COMMIT="$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- . 2>/dev/null || echo '+dirty')"
{
  echo "Date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "Commit=$COMMIT ($(git rev-parse --abbrev-ref HEAD))"
  echo "Kotlin reference baseline=b7c2f38 (go/BASELINE.md)"
  if [[ "$(uname -s)" == Darwin ]]; then
    echo "Machine=$(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.ncpu) logical CPUs, $(( $(sysctl -n hw.memsize) / 1073741824 )) GiB RAM, $(sw_vers -productName) $(sw_vers -productVersion)"
  else
    echo "Machine=$(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs), $(nproc) logical CPUs, $(awk '/MemTotal/ {printf "%d", $2/1048576}' /proc/meminfo) GiB RAM, $(uname -sr)"
  fi
  echo "Go=$(cd go && go version)"
  echo "Kotlin runtime=$(java -version 2>&1 | head -1) (gradle installDist launcher, default JVM flags)"
  echo "Postgres=$PG_VERSION, ephemeral, fsync=off, synchronous_commit=off, full_page_writes=off, pg_stat_statements.track=all"
  echo "Kotlin storage=Postgres via ktstore (LOCKERS_DB_URL, LOCKERS_ROOM_OWNERSHIP default local)"
  echo "Go storage=Postgres via lockersd --storage postgres --scratch-db"
  echo "Quick mode=$([[ "$QUICK" == 1 ]] && echo yes || echo no)"
  echo "Driver flags=${MAIN_ARGS[*]} ${EXTRA[*]:-}"
  echo "Load average (1/5/15 min) at start / end=$LOAD_START / $(load_avg) (other processes on the machine compete with the run)"
} >"$WORK/meta.txt"

BEFORE_ARGS=()
if [[ -n "${BENCH_GO_BEFORE:-}" ]]; then BEFORE_ARGS=(--go-before "$BENCH_GO_BEFORE" --before-label "${BENCH_BEFORE_LABEL:-}"); fi
"$BIN/lockersload" report --kotlin "$(pick kotlin)" --go "$(pick go)" --meta "$WORK/meta.txt" ${BEFORE_ARGS[@]+"${BEFORE_ARGS[@]}"} --out "$OUT_MD"
echo; echo "wrote $OUT_MD"
if [[ "$FAILED" == 1 ]]; then echo "WARNING: at least one workload failed; see the report and logs (BENCH_KEEP=1)" >&2; exit 1; fi
