#!/usr/bin/env bash
#
# Benchmarks mini-redis against real Redis on SET and GET.
#
# The comparison is deliberately not just throughput. mini-redis runs two
# goroutines per connection plus a store goroutine and will happily use every
# core; Redis executes commands on one thread. Raw ops/sec would flatter us for
# reasons that have nothing to do with the cache, so every run also records the
# CPU seconds the server process burned, and the summary reports ops per
# CPU-second alongside ops per wall-clock second.
#
# Usage:
#   bench/run.sh                                  # full matrix, ~15-25 min
#   bench/run.sh --profiles mini-redis            # one server
#   bench/run.sh --commands get --reps 1          # quick check
#
set -euo pipefail

cd "$(dirname "$0")/.."

RESULTS_DIR=bench/results
RAW="$RESULTS_DIR/raw.csv"
SERVER_BIN=/tmp/mini-redis-bench

PROFILES=(mini-redis redis redis-io4)
COMMANDS=(set get)
REPS=3
KEYSPACE=100000

# Ports are deliberately away from 6379 so a Redis someone left running does not
# get benchmarked by accident.
declare -A PORTS=([mini-redis]=7001 [redis]=7002 [redis-io4]=7003)

while [[ $# -gt 0 ]]; do
	case "$1" in
	--profiles) IFS=, read -ra PROFILES <<<"$2"; shift 2 ;;
	--commands) IFS=, read -ra COMMANDS <<<"$2"; shift 2 ;;
	--reps) REPS="$2"; shift 2 ;;
	*) echo "unknown option: $1" >&2; exit 2 ;;
	esac
done

# The matrix: clients, pipeline, payload bytes. The first six are the primary
# sweep at the redis-benchmark default payload; the last adds a payload point at
# the default concurrency.
#
# Request counts scale with pipelining so that no run is too short to measure —
# at -P 16 a 100k-request run can finish in under a tenth of a second, which is
# all startup noise.
CONFIGS=(
	"1 1 3"
	"50 1 3"
	"200 1 3"
	"1 16 3"
	"50 16 3"
	"200 16 3"
	"50 1 512"
)

requests_for() { # clients pipeline
	if [[ "$2" -gt 1 ]]; then echo 1000000
	elif [[ "$1" -eq 1 ]]; then echo 50000
	else echo 100000
	fi
}

CLK_TCK=$(getconf CLK_TCK)

# If this script dies mid-run, the benchmark client it launched is left behind
# spinning on connections to a server that no longer exists — a 4-thread process
# burning 4 cores indefinitely, which then silently corrupts every subsequent
# measurement on the machine. Clean up on any exit, not just the happy one.
cleanup() {
	# Written as an if rather than `[[ ... ]] && kill`: that form returns 1 when
	# the test is false, and under `set -e` a non-zero status from the EXIT trap
	# makes a fully successful run exit 1.
	if [[ -n "${SERVER_PID:-}" ]]; then
		kill "$SERVER_PID" 2>/dev/null || true
	fi
	pkill -P $$ redis-benchmark 2>/dev/null || true
	return 0
}
trap cleanup EXIT INT TERM

# cpu_seconds reads utime+stime for the whole process, every thread included —
# which is the entire point, since Redis with --io-threads has several.
#
# The comm field is parenthesised and may itself contain spaces, so the fields
# are counted after stripping through the closing paren: utime and stime are
# fields 14 and 15 of the raw line, hence 12 and 13 of what remains.
cpu_seconds() {
	local pid=$1
	[[ -r /proc/$pid/stat ]] || { echo 0; return; }
	awk -v tck="$CLK_TCK" '{gsub(/^.*\) /,""); printf "%.3f", ($12+$13)/tck}' "/proc/$pid/stat"
}

mem_kb() { # pid field
	local v
	v=$(awk -v k="$2:" '$1==k {print $2}' "/proc/$1/status" 2>/dev/null || true)
	echo "${v:-0}"
}

# start_server sets the global SERVER_PID rather than echoing it. That is not a
# style choice: `pid=$(start_server ...)` would launch the server inside a
# command-substitution subshell, leaving it orphaned rather than a child of this
# shell, so the `wait` in stop_server would silently do nothing. Redis takes
# noticeably longer than Go to release a listening socket on SIGTERM, so the next
# server would then fail to bind and the benchmark would measure a dying server.
SERVER_PID=""

start_server() { # profile
	local profile=$1 port=${PORTS[$1]}
	case "$profile" in
	mini-redis)
		"$SERVER_BIN" -addr ":$port" -maxmemory 0 >/dev/null 2>&1 &
		;;
	redis)
		# Persistence off because mini-redis has none; leaving RDB snapshots on
		# would benchmark a feature we do not implement. Eviction off on both
		# sides for the same reason.
		redis-server --port "$port" --save '' --appendonly no --maxmemory 0 \
			--io-threads 1 --daemonize no >/dev/null 2>&1 &
		;;
	redis-io4)
		redis-server --port "$port" --save '' --appendonly no --maxmemory 0 \
			--io-threads 4 --daemonize no >/dev/null 2>&1 &
		;;
	esac
	SERVER_PID=$!

	for _ in $(seq 1 100); do
		# Both conditions matter. A ping alone can be answered by a previous
		# server that has not finished exiting, while ours already died on a
		# bind failure — which is exactly how a run ends up measuring nothing.
		if ! kill -0 "$SERVER_PID" 2>/dev/null; then
			echo "server $profile exited during startup (port $port still held?)" >&2
			return 1
		fi
		if redis-cli -p "$port" ping >/dev/null 2>&1; then return 0; fi
		sleep 0.1
	done
	echo "server $profile failed to come up on port $port" >&2
	return 1
}

stop_server() { # port
	local port=$1
	[[ -n "$SERVER_PID" ]] || return 0
	kill "$SERVER_PID" 2>/dev/null || true
	wait "$SERVER_PID" 2>/dev/null || true

	# The process being gone is not the same as the port being free. Wait for the
	# socket to actually stop answering before the next server tries to bind it.
	for _ in $(seq 1 200); do
		redis-cli -p "$port" ping >/dev/null 2>&1 || { SERVER_PID=""; return 0; }
		sleep 0.05
	done
	echo "port $port still answering after shutdown" >&2
	SERVER_PID=""
}

# one_run prints a raw.csv row, or nothing if the benchmark produced no result.
one_run() { # profile command clients pipeline payload requests rep
	local profile=$1 cmd=$2 clients=$3 pipeline=$4 payload=$5 requests=$6 rep=$7
	local port=${PORTS[$profile]} pid csv cpu0 cpu1

	start_server "$profile"
	pid=$SERVER_PID

	# GET against an empty keyspace measures the miss path, which is a different
	# and much cheaper thing than a hit. -t set writes key:__rand_int__, the same
	# pattern -t get reads, so the two line up by construction.
	if [[ "$cmd" == get ]]; then
		redis-benchmark -p "$port" -t set -n "$KEYSPACE" -r "$KEYSPACE" \
			-d "$payload" -c 50 -P 32 -q >/dev/null 2>&1
	fi

	# Sampled AFTER the populate, or the populate's CPU lands in the measurement.
	cpu0=$(cpu_seconds "$pid")

	csv=$(redis-benchmark -p "$port" -t "$cmd" -n "$requests" -r "$KEYSPACE" \
		-d "$payload" -c "$clients" -P "$pipeline" --threads 4 --precision 3 \
		--csv 2>/dev/null | tail -n1)

	cpu1=$(cpu_seconds "$pid")
	local rss hwm
	rss=$(mem_kb "$pid" VmRSS)
	hwm=$(mem_kb "$pid" VmHWM)

	stop_server "$port"

	# A data row starts with an upper-case test name ("SET"); the header starts
	# with "test". Getting the header here means the benchmark produced no result
	# at all, and parsing it would silently write the literal string "rps" into
	# the rps column. Refuse rather than record it.
	if [[ ! "$csv" =~ ^\"[A-Z] ]]; then
		echo "no result: $profile $cmd c=$clients P=$pipeline d=$payload (got: ${csv:-<empty>})" >&2
		return 0
	fi

	echo "$csv" | tr -d '"' | awk -F, -v OFS=, \
		-v p="$profile" -v c="$cmd" -v cl="$clients" -v pl="$pipeline" \
		-v d="$payload" -v n="$requests" -v r="$rep" \
		-v cpu="$(awk -v a="$cpu1" -v b="$cpu0" 'BEGIN{printf "%.3f", a-b}')" \
		-v rss="$rss" -v hwm="$hwm" \
		'{print p,c,cl,pl,d,n,r,$2,$3,$4,$5,$6,$7,$8,cpu,rss,hwm}'
}

# ---- environment capture -------------------------------------------------
# Numbers without the machine they came from are not reproducible.
capture_env() {
	{
		echo "date:        $(date -Is)"
		echo "kernel:      $(uname -sr)"
		echo "cpu:         $(awk -F: '/model name/{print $2; exit}' /proc/cpuinfo | sed 's/^ *//')"
		echo "cores:       $(nproc)"
		echo "governor:    $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)"
		echo "memory:      $(awk '/MemTotal/{printf "%.1f GiB", $2/1048576}' /proc/meminfo)"
		echo "go:          $(go version | awk '{print $3}')"
		echo "redis:       $(redis-server --version | awk '{print $3}')"
		echo "benchmark:   $(redis-benchmark --version | awk '{print $2}')"
		echo "mini-redis:  $(git rev-parse --short HEAD)$(git diff --quiet || echo '-dirty')"
	} >"$RESULTS_DIR/environment.txt"
}

# ---- main ----------------------------------------------------------------
mkdir -p "$RESULTS_DIR"

for port in "${PORTS[@]}"; do
	if redis-cli -p "$port" ping >/dev/null 2>&1; then
		echo "something is already listening on port $port; refusing to run" >&2
		exit 1
	fi
done

# A leftover benchmark client from an aborted run competes for cores with the
# server under test and depresses every number without any visible symptom.
if pgrep -x redis-benchmark >/dev/null 2>&1; then
	echo "a redis-benchmark process is already running; it would compete for CPU" >&2
	pgrep -ax redis-benchmark >&2
	exit 1
fi

# Not fatal, but the absolute numbers mean much less on a scaling governor, so
# say so rather than let the reader assume peak clocks.
gov=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)
[[ "$gov" == performance ]] || echo "note: cpu governor is '$gov', not 'performance' — absolute numbers will be conservative" >&2

go build -o "$SERVER_BIN" .
capture_env

echo "profile,command,clients,pipeline,payload,requests,rep,rps,avg_ms,min_ms,p50_ms,p95_ms,p99_ms,max_ms,cpu_s,rss_kb,hwm_kb" >"$RAW"

total=$((${#PROFILES[@]} * ${#COMMANDS[@]} * ${#CONFIGS[@]}))
done_n=0
start_time=$SECONDS

for profile in "${PROFILES[@]}"; do
	for cmd in "${COMMANDS[@]}"; do
		for config in "${CONFIGS[@]}"; do
			read -r clients pipeline payload <<<"$config"
			requests=$(requests_for "$clients" "$pipeline")

			done_n=$((done_n + 1))
			printf '[%2d/%2d] %-10s %-3s c=%-3d P=%-2d d=%-3d n=%-7d ' \
				"$done_n" "$total" "$profile" "$cmd" "$clients" "$pipeline" "$payload" "$requests"

			# Warm-up, discarded: the first run of a fresh Go process pays for
			# map growth and the first GC cycles.
			one_run "$profile" "$cmd" "$clients" "$pipeline" "$payload" "$requests" 0 >/dev/null

			for rep in $(seq 1 "$REPS"); do
				row=$(one_run "$profile" "$cmd" "$clients" "$pipeline" "$payload" "$requests" "$rep")
				[[ -n "$row" ]] || continue
				echo "$row" >>"$RAW"
				printf '%s ' "$(echo "$row" | cut -d, -f8 | cut -d. -f1)"
			done
			echo
		done
	done
done

rm -f "$SERVER_BIN"

awk -f bench/summarize.awk "$RAW" >"$RESULTS_DIR/summary.csv"

echo
echo "done in $((SECONDS - start_time))s -> $RAW, $RESULTS_DIR/summary.csv"
