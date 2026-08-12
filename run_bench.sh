#!/usr/bin/env bash
# ============================================================================
# run_bench.sh — load test and performance comparison of the three servers.
#
#   ./run_bench.sh                 # 20 clients, 20 messages each, 100ms apart
#   ./run_bench.sh 50 30 50        # 50 clients, 30 messages each, 50ms apart
#   ./run_bench.sh 50 30 50 server # only the fork server
#
# For each server it starts the discovery server, starts the chat server,
# launches N concurrent bench_client processes, and then reports:
#   * end-to-end latency (min / median / p95 / max), from latency_log.txt
#   * peak CPU % and peak PSS memory, from metrics_<label>.csv
#   * delivered vs expected message count, to expose drops under load
#
# Results land in bench_results/<server>/ so runs are not overwritten.
#
# NOTE: all clients and both servers run on one machine here, so the latency
# figures include loopback only. That is fine for comparing the three
# architectures against each other, which is the point — just say so in your
# report rather than presenting them as wide-area numbers.
# ============================================================================
set -u
set +m

CLIENTS=${1:-20}
MSGS=${2:-20}
INTERVAL_MS=${3:-100}
ONLY=${4:-all}

# Where results are written. run_scaling.sh overrides this so each client-count
# sweep lands in its own directory instead of overwriting the previous one.
OUTROOT=${BENCH_OUT:-bench_results}

cleanup() {
  pkill -9 -f './bench_client'  2>/dev/null
  pkill -9 -f './dns'           2>/dev/null
  pkill -9 -f './server'        2>/dev/null
  pkill -9 -f './thread_server' 2>/dev/null
  pkill -9 -f './select_server' 2>/dev/null
  sleep 0.3
}
trap cleanup EXIT

# Percentile from a sorted numeric file: pctl <file> <0-100>
pctl() {
  local f=$1 p=$2 n
  n=$(wc -l < "$f")
  [ "$n" -eq 0 ] && { echo "n/a"; return; }
  local idx=$(( (n * p + 99) / 100 ))
  [ "$idx" -lt 1 ] && idx=1
  sed -n "${idx}p" "$f"
}

bench_one() {
  local SRV=$1 LABEL=$2
  local OUT="$OUTROOT/$SRV"
  mkdir -p "$OUT"
  cleanup
  rm -f users.dat history.dat latency_log.txt "metrics_${LABEL}.csv"

  echo ""
  echo "=========================================================="
  echo " Benchmarking: $SRV  ($CLIENTS clients x $MSGS msgs, ${INTERVAL_MS}ms apart)"
  echo "=========================================================="

  ./dns > "$OUT/dns.log" 2>&1 & disown
  sleep 0.5
  # Sample memory/CPU more often than the 2 s default so short runs still
  # produce a usable curve rather than four scattered points.
  MONITOR_INTERVAL_MS=500 ./"$SRV" > "$OUT/server.log" 2>&1 & disown
  sleep 0.5

  # Pre-register every account serially. Doing it here rather than inside the
  # timed section keeps registration cost out of the measurement.
  for i in $(seq 1 "$CLIENTS"); do
    ./bench_client "u$i" "pw$i" 0 0 >/dev/null 2>&1
  done
  sleep 0.5
  rm -f latency_log.txt      # discard anything from the registration pass

  local START END
  START=$(date +%s.%N)

  local pids=()
  for i in $(seq 1 "$CLIENTS"); do
    ./bench_client "u$i" "pw$i" "$MSGS" "$INTERVAL_MS" > "$OUT/client_$i.log" 2>&1 &
    pids+=($!)
  done
  for p in "${pids[@]}"; do wait "$p" 2>/dev/null; done

  END=$(date +%s.%N)
  local ELAPSED
  ELAPSED=$(echo "$END - $START" | bc)

  sleep 2.5                  # let the monitor write one last sample
  cleanup

  # ---- results ----
  local SENT RECV EXPECTED
  SENT=$(grep -ho 'sent=[0-9]*'     "$OUT"/client_*.log | cut -d= -f2 | paste -sd+ | bc)
  RECV=$(grep -ho 'received=[0-9]*' "$OUT"/client_*.log | cut -d= -f2 | paste -sd+ | bc)
  # Every broadcast should reach all clients except its sender.
  EXPECTED=$(( SENT * (CLIENTS - 1) ))

  echo "  elapsed              : ${ELAPSED}s"
  echo "  messages sent        : ${SENT}"
  echo "  deliveries expected  : ${EXPECTED}"
  echo "  deliveries received  : ${RECV}"
  if [ "$EXPECTED" -gt 0 ]; then
    echo "  delivery rate        : $(echo "scale=2; 100*$RECV/$EXPECTED" | bc)%"
  fi

  if [ -s latency_log.txt ]; then
    sort -n latency_log.txt > "$OUT/latency_sorted.txt"
    cp latency_log.txt "$OUT/latency_raw.txt"
    local N MEAN
    N=$(wc -l < "$OUT/latency_sorted.txt")
    MEAN=$(awk '{s+=$1} END {printf "%.0f", s/NR}' "$OUT/latency_sorted.txt")
    echo "  latency samples      : $N"
    echo "  latency min / median : $(pctl "$OUT/latency_sorted.txt" 0) / $(pctl "$OUT/latency_sorted.txt" 50) us"
    echo "  latency mean / p95   : ${MEAN} / $(pctl "$OUT/latency_sorted.txt" 95) us"
    echo "  latency max          : $(pctl "$OUT/latency_sorted.txt" 100) us"
  else
    echo "  latency samples      : none recorded"
  fi

  if [ -s "metrics_${LABEL}.csv" ]; then
    cp "metrics_${LABEL}.csv" "$OUT/"
    echo "  peak CPU             : $(tail -n +2 "metrics_${LABEL}.csv" | cut -d, -f2 | sort -n | tail -1)%"
    echo "  peak RSS (tree sum)  : $(tail -n +2 "metrics_${LABEL}.csv" | cut -d, -f3 | sort -n | tail -1) KB"
    echo "  peak PSS (accurate)  : $(tail -n +2 "metrics_${LABEL}.csv" | cut -d, -f4 | sort -n | tail -1) KB"
  fi

  local FAILED
  FAILED=$(grep -lc 'login failed\|connect failed' "$OUT"/client_*.log 2>/dev/null | wc -l)
  echo "  clients that failed  : $FAILED / $CLIENTS"

  # Machine-readable summary consumed by plot_results.py.
  local LMIN LMED LP95 LP99 LMAX LMEAN LN PCPU PRSS PPSS
  if [ -s "$OUT/latency_sorted.txt" ]; then
    LN=$(wc -l < "$OUT/latency_sorted.txt")
    LMIN=$(pctl "$OUT/latency_sorted.txt" 0)
    LMED=$(pctl "$OUT/latency_sorted.txt" 50)
    LP95=$(pctl "$OUT/latency_sorted.txt" 95)
    LP99=$(pctl "$OUT/latency_sorted.txt" 99)
    LMAX=$(pctl "$OUT/latency_sorted.txt" 100)
    LMEAN=$(awk '{s+=$1} END {printf "%.0f", s/NR}' "$OUT/latency_sorted.txt")
  else
    LN=0; LMIN=0; LMED=0; LP95=0; LP99=0; LMAX=0; LMEAN=0
  fi
  if [ -s "$OUT/metrics_${LABEL}.csv" ]; then
    PCPU=$(tail -n +2 "$OUT/metrics_${LABEL}.csv" | cut -d, -f2 | sort -n | tail -1)
    PRSS=$(tail -n +2 "$OUT/metrics_${LABEL}.csv" | cut -d, -f3 | sort -n | tail -1)
    PPSS=$(tail -n +2 "$OUT/metrics_${LABEL}.csv" | cut -d, -f4 | sort -n | tail -1)
  else
    PCPU=0; PRSS=0; PPSS=0
  fi
  cat > "$OUT/summary.json" <<JSON
{
  "server": "$SRV",
  "label": "$LABEL",
  "clients": $CLIENTS,
  "messages_per_client": $MSGS,
  "interval_ms": $INTERVAL_MS,
  "elapsed_s": ${ELAPSED:-0},
  "messages_sent": ${SENT:-0},
  "deliveries_expected": ${EXPECTED:-0},
  "deliveries_received": ${RECV:-0},
  "latency_samples": $LN,
  "latency_min_us": $LMIN,
  "latency_mean_us": $LMEAN,
  "latency_p50_us": $LMED,
  "latency_p95_us": $LP95,
  "latency_p99_us": $LP99,
  "latency_max_us": $LMAX,
  "peak_cpu_pct": $PCPU,
  "peak_rss_kb": $PRSS,
  "peak_pss_kb": $PPSS,
  "clients_failed": $FAILED
}
JSON
  echo "  full output in       : $OUT/"
}

echo "Building..."
make >/dev/null 2>&1 || { echo "BUILD FAILED"; exit 1; }
mkdir -p "$OUTROOT"

case "$ONLY" in
  all)
    bench_one server        fork
    bench_one thread_server thread
    bench_one select_server select
    ;;
  server)        bench_one server        fork   ;;
  thread_server) bench_one thread_server thread ;;
  select_server) bench_one select_server select ;;
  *) echo "unknown server: $ONLY"; exit 1 ;;
esac

echo ""
echo "Done. Results in $OUTROOT/ — run 'make plots' to chart them."
