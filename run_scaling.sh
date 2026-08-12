#!/usr/bin/env bash
# ============================================================================
# run_scaling.sh — run the benchmark at several client counts.
#
#   ./run_scaling.sh                    # 5 10 20 40 clients
#   ./run_scaling.sh "5 10 25 50 75"    # custom sweep
#
# At low concurrency the three architectures look almost identical; the
# differences only appear as the client count rises, which is what this sweep
# is for. Results land in bench_results/scaling/c<N>/<server>/ and are charted
# by:  ./plot_results.py --scaling bench_results/scaling
#
# Each client count runs all three servers, so the whole sweep takes a while —
# roughly (number of counts) x 3 x (msgs x interval + ~10s of setup).
# ============================================================================
set -u

COUNTS=${1:-"5 10 20 40"}
MSGS=${2:-20}
INTERVAL_MS=${3:-50}

ROOT=bench_results/scaling
mkdir -p "$ROOT"

echo "Sweep: clients = $COUNTS, $MSGS msgs each, ${INTERVAL_MS}ms apart"

for n in $COUNTS; do
  echo ""
  echo "##########  $n concurrent clients  ##########"
  BENCH_OUT="$ROOT/c$n" ./run_bench.sh "$n" "$MSGS" "$INTERVAL_MS" all
done

echo ""
echo "Sweep complete. Chart it with:"
echo "    ./plot_results.py --scaling $ROOT"
