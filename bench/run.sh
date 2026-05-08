#!/usr/bin/env bash
# bench/run.sh — drive bench-producer and bench-consumer for both modes,
# capture sysinfo, print a summary table.
#
#   ./bench/run.sh                # default 5s per measurement, pin to cores 2 and 4
#   ./bench/run.sh --duration 10 --pin-prod 6 --pin-cons 8
#   ./bench/run.sh --modes raw-shm
#
# Writes results to bench/results/<timestamp>/ with stdout, stderr, and a
# JSON sidecar of system info per the BENCHMARK.md reproducibility checklist.

set -u
set -o pipefail

REPO="$(cd "$(dirname "$0")/.." && pwd)"
BENCH_PROD="$REPO/bench/bench-producer"
BENCH_CONS="$REPO/bench/bench-consumer"
BROKER="$REPO/src/broker"

DURATION=5
PIN_PROD=2
PIN_CONS=4
MODES=("raw-shm" "broker-shm")
RESULTS_DIR="$REPO/bench/results/$(date +%Y%m%d-%H%M%S)"

usage() {
    cat <<EOF
usage: $0 [--duration N] [--pin-prod CORE] [--pin-cons CORE] [--modes "raw-shm broker-shm"]
EOF
    exit 1
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --duration)  DURATION="$2"; shift 2 ;;
        --pin-prod)  PIN_PROD="$2"; shift 2 ;;
        --pin-cons)  PIN_CONS="$2"; shift 2 ;;
        --modes)     IFS=' ' read -r -a MODES <<< "$2"; shift 2 ;;
        -h|--help)   usage ;;
        *) echo "unknown arg: $1" >&2; usage ;;
    esac
done

for f in "$BENCH_PROD" "$BENCH_CONS" "$BROKER"; do
    if [[ ! -x "$f" ]]; then
        echo "FATAL: $f not built (run \`make\` first)" >&2
        exit 1
    fi
done

mkdir -p "$RESULTS_DIR"
echo "results -> $RESULTS_DIR"

# ---- record sysinfo ----
record_sysinfo() {
    local f="$RESULTS_DIR/sysinfo.txt"
    {
        echo "# uname -a"
        uname -a
        echo
        echo "# date"
        date -u +%Y-%m-%dT%H:%M:%SZ
        echo
        echo "# cat /etc/os-release"
        cat /etc/os-release 2>/dev/null || true
        echo
        echo "# lscpu"
        lscpu 2>/dev/null || true
        echo
        echo "# cpu freq governor"
        for g in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
            [[ -r "$g" ]] && echo "$g: $(cat "$g")"
        done
        echo
        echo "# cpu freq (current)"
        cpupower frequency-info 2>/dev/null || true
        echo
        echo "# meminfo (top 6 lines)"
        head -6 /proc/meminfo
        echo
        echo "# uptime"
        uptime
        echo
        echo "# pinning: producer=core$PIN_PROD consumer=core$PIN_CONS"
        echo "# duration: ${DURATION}s per measurement"
        echo "# broker commit: $(cd "$REPO" && git rev-parse --short HEAD 2>/dev/null || echo unknown)"
        echo "# CFLAGS: ${CFLAGS:-(default from Makefile)}"
    } >"$f"
    echo "sysinfo -> $f"
}

cleanup() {
    local pids=("$@")
    for p in "${pids[@]}"; do
        if [[ -n "${p:-}" ]] && kill -0 "$p" 2>/dev/null; then
            kill -INT "$p" 2>/dev/null || true
        fi
    done
    for p in "${pids[@]}"; do
        if [[ -n "${p:-}" ]]; then
            wait "$p" 2>/dev/null || true
        fi
    done
}

run_raw_shm() {
    local prod_out="$RESULTS_DIR/raw-shm.prod.out"
    local prod_err="$RESULTS_DIR/raw-shm.prod.err"
    local cons_out="$RESULTS_DIR/raw-shm.cons.out"
    local cons_err="$RESULTS_DIR/raw-shm.cons.err"

    rm -f /tmp/broker-bench.sock
    echo
    echo "==> raw-shm (producer pin=$PIN_PROD, consumer pin=$PIN_CONS, duration=${DURATION}s)"

    taskset -c "$PIN_PROD" "$BENCH_PROD" \
        --mode raw-shm --measure both --duration "$DURATION" \
        --pin "$PIN_PROD" >"$prod_out" 2>"$prod_err" &
    local pp=$!
    sleep 0.3
    taskset -c "$PIN_CONS" "$BENCH_CONS" \
        --mode raw-shm --measure both --duration "$DURATION" \
        --pin "$PIN_CONS" >"$cons_out" 2>"$cons_err"
    wait "$pp" 2>/dev/null || true

    echo "--- consumer one-way ---"
    grep -E '^(label|raw-shm one-way)' "$cons_out" || cat "$cons_out"
    echo "--- producer ping-pong ---"
    grep -E '^(label|raw-shm ping-pong)' "$prod_out" || cat "$prod_out"
}

run_broker_shm() {
    local prod_out="$RESULTS_DIR/broker-shm.prod.out"
    local prod_err="$RESULTS_DIR/broker-shm.prod.err"
    local cons_out="$RESULTS_DIR/broker-shm.cons.out"
    local cons_err="$RESULTS_DIR/broker-shm.cons.err"
    local broker_log="$RESULTS_DIR/broker-shm.broker.log"

    echo
    echo "==> broker-shm (producer pin=$PIN_PROD, consumer pin=$PIN_CONS, duration=${DURATION}s)"
    "$BROKER" >"$broker_log" 2>&1 &
    local bp=$!
    sleep 0.4

    taskset -c "$PIN_PROD" "$BENCH_PROD" \
        --mode broker-shm --measure both --duration "$DURATION" \
        --pin "$PIN_PROD" >"$prod_out" 2>"$prod_err" &
    local pp=$!
    sleep 0.3
    taskset -c "$PIN_CONS" "$BENCH_CONS" \
        --mode broker-shm --measure both --duration "$DURATION" \
        --pin "$PIN_CONS" >"$cons_out" 2>"$cons_err"
    wait "$pp" 2>/dev/null || true
    cleanup "$bp"

    echo "--- consumer one-way ---"
    grep -E '^(label|broker-shm one-way)' "$cons_out" || cat "$cons_out"
    echo "--- producer ping-pong ---"
    grep -E '^(label|broker-shm ping-pong)' "$prod_out" || cat "$prod_out"
}

trap 'cleanup ${pp:-} ${bp:-}' EXIT INT TERM

record_sysinfo

for mode in "${MODES[@]}"; do
    case "$mode" in
        raw-shm)    run_raw_shm ;;
        broker-shm) run_broker_shm ;;
        *) echo "unknown mode: $mode" >&2 ;;
    esac
done

echo
echo "All output captured in: $RESULTS_DIR"
