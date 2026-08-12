# ============================================================================
# Build and test the chat system.
#
#   make                build all binaries
#   make test           build, then run the functional test suite (all servers)
#   make bench          build, then run the load benchmark (all servers)
#   make plots          build, benchmark, and generate comparison charts
#   make scaling        sweep several client counts and chart the scaling
#   make report         everything: tests + benchmark + charts
#   make clean          remove binaries
#   make distclean      also remove results, charts and runtime data files
#
# Tunable on the command line, e.g.
#   make plots CLIENTS=50 MSGS=30 INTERVAL=50
#   make test SERVER=select_server
#   make scaling COUNTS="5 10 25 50"
#
# NOTE: history.c and monitor.c are #included by the servers rather than
# compiled separately, so they appear only as dependencies.
#
# MsgHeader is packed (13 bytes, not 16). All binaries must be built from the
# same protocol.h -- run `make clean` first if you are upgrading from the old
# code, or the client and server will disagree about the wire format.
# ============================================================================

CXX      := g++
CXXFLAGS := -Wall -Wextra -O2 -g -pthread
COMMON   := protocol.h
SRVDEPS  := $(COMMON) history.c monitor.c

BINS     := dns server thread_server select_server client bench_client

# Benchmark parameters (override on the command line)
CLIENTS  ?= 20
MSGS     ?= 20
INTERVAL ?= 100
COUNTS   ?= 5 10 20 40
SERVER   ?= all

PYTHON   ?= python3

all: $(BINS)

dns: discovery_server.cpp $(COMMON)
	$(CXX) $(CXXFLAGS) -o $@ discovery_server.cpp

server: fork_server.cpp $(SRVDEPS)
	$(CXX) $(CXXFLAGS) -o $@ fork_server.cpp

thread_server: thread_server.cpp $(SRVDEPS)
	$(CXX) $(CXXFLAGS) -o $@ thread_server.cpp

select_server: select_server.cpp $(SRVDEPS)
	$(CXX) $(CXXFLAGS) -o $@ select_server.cpp

client: chat_client.cpp $(COMMON)
	$(CXX) $(CXXFLAGS) -o $@ chat_client.cpp

bench_client: bench_client.cpp $(COMMON)
	$(CXX) $(CXXFLAGS) -o $@ bench_client.cpp

# ---------------------------------------------------------------------------
# Testing and measurement
# ---------------------------------------------------------------------------

# Functional suite. `make test SERVER=select_server` runs just one.
test: $(BINS)
	@chmod +x run_tests.sh
	@./run_tests.sh $(SERVER)

# Load benchmark. Writes bench_results/<server>/.
bench: $(BINS)
	@chmod +x run_bench.sh
	@./run_bench.sh $(CLIENTS) $(MSGS) $(INTERVAL) $(SERVER)

# Benchmark, then chart it. This is the usual target for report figures.
plots: bench
	@$(MAKE) --no-print-directory charts

# Chart whatever is already in bench_results/ without re-running the benchmark.
charts:
	@chmod +x plot_results.py
	@$(PYTHON) plot_results.py --input bench_results --outdir plots

# Sweep several client counts, then chart how each design scales.
scaling: $(BINS)
	@chmod +x run_scaling.sh plot_results.py
	@./run_scaling.sh "$(COUNTS)" $(MSGS) $(INTERVAL)
	@$(PYTHON) plot_results.py --scaling bench_results/scaling --outdir plots

# Everything needed for a submission: correctness, then performance.
report: test plots
	@echo ""
	@echo "Functional tests passed, benchmark run, charts written to plots/."

# One-off dependency install for the plotting script.
deps:
	$(PYTHON) -m pip install --user numpy matplotlib

# ---------------------------------------------------------------------------
clean:
	rm -f $(BINS)

# Also wipes runtime state: registered users, history, measurements, charts.
distclean: clean
	rm -f users.dat history.dat latency_log.txt metrics_*.csv *.out *.log
	rm -rf bench_results plots

.PHONY: all test bench plots charts scaling report deps clean distclean
