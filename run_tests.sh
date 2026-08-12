#!/usr/bin/env bash
# ============================================================================
# run_tests.sh — automated functional test for one server implementation.
#
#   ./run_tests.sh server           # fork server
#   ./run_tests.sh thread_server
#   ./run_tests.sh select_server
#   ./run_tests.sh all              # all three in turn
#
# Checks, in order:
#   1. registration succeeds
#   2. duplicate registration is refused
#   3. login works
#   4. logout then login again works      <- the original crash-report bug
#   5. wrong password is rejected but the connection survives for a retry
#   6. broadcast reaches other users
#   7. private message reaches only the target
#   8. user list shows logged-in users
#   9. history is persisted and returned
#  10. the same account cannot log in twice at once
#  11. slots are recycled, not leaked, across many reconnects
#  12. no zombie processes are left behind
#  13. the discovery server keeps registrations across a restart
# ============================================================================
set -u
set +m   # no "Killed" job notifications when we tear the servers down

PASS=0; FAIL=0
ok()   { echo "  [PASS] $1"; PASS=$((PASS+1)); }
bad()  { echo "  [FAIL] $1"; FAIL=$((FAIL+1)); }
check(){ if [ "$2" -ge "${3:-1}" ]; then ok "$1"; else bad "$1 (got $2, wanted >= ${3:-1})"; fi; }

cleanup() {
  pkill -9 -f './dns'           2>/dev/null
  pkill -9 -f './server'        2>/dev/null
  pkill -9 -f './thread_server' 2>/dev/null
  pkill -9 -f './select_server' 2>/dev/null
  pkill -9 -f './client'        2>/dev/null
  sleep 0.3
}
trap cleanup EXIT

# Drive the interactive client from a script. Arguments are lines to type;
# "SLEEP:n" pauses so replies have time to arrive before the next menu choice.
drive() {
  local out=$1; shift
  { for line in "$@"; do
      case "$line" in
        SLEEP:*) sleep "${line#SLEEP:}" ;;
        *)       printf '%s\n' "$line" ;;
      esac
    done
    sleep 0.4
  } | timeout 20 ./client > "$out" 2>&1
}

run_suite() {
  local SRV=$1
  echo ""
  echo "=========================================================="
  echo " Testing: $SRV"
  echo "=========================================================="
  cleanup
  rm -f users.dat history.dat latency_log.txt *.out

  ./dns > dns.out 2>&1 & disown
  sleep 0.4
  ./"$SRV" > srv.out 2>&1 & disown
  sleep 0.4

  # --- 1 & 2: registration -------------------------------------------------
  drive reg.out 2 alice alicepw 2 bob bobpw 2 alice alicepw 3
  check "registration succeeds"            "$(grep -c 'Registration successful' reg.out)" 2
  check "duplicate registration refused"   "$(grep -c 'Registration failed'     reg.out)" 1

  # --- 3 & 4: login, logout, login again (the reported bug) ----------------
  drive login1.out 1 alice alicepw SLEEP:1 3 SLEEP:1 5
  check "first login + user list"          "$(grep -c 'Active Users' login1.out)"
  sleep 0.5
  drive login2.out 1 alice alicepw SLEEP:1 3 SLEEP:1 5
  check "SECOND login after logout"        "$(grep -c 'Active Users' login2.out)"
  check "no bogus duplicate rejection"     "$(( 1 - $(grep -c 'rejected: already logged in' srv.out) ))"

  # --- 5: wrong password, then retry on the same connection ----------------
  drive retry.out 1 alice WRONGPW SLEEP:0.5 1 alice alicepw SLEEP:1 3 SLEEP:1 5
  check "wrong password rejected"          "$(grep -c 'Login failed' retry.out)"
  check "retry on same connection works"   "$(grep -c 'Active Users' retry.out)"

  # --- 6,7,8,9: two users exchanging messages ------------------------------
  drive bob.out 1 bob bobpw SLEEP:6 5 &
  local BOB=$!
  sleep 1.5
  drive alice.out 1 alice alicepw SLEEP:0.6 1 "hello everyone" SLEEP:0.8 \
                  2 bob "private hi" SLEEP:0.8 3 SLEEP:0.8 4 SLEEP:0.8 5
  wait $BOB 2>/dev/null
  check "broadcast delivered"              "$(grep -c 'Broadcast\]' bob.out)"
  check "private message delivered"        "$(grep -c 'Private from alice' bob.out)"
  check "user list shows both users"       "$(grep -A3 'Active Users' alice.out | grep -c 'bob')"
  check "history returned"                 "$(grep -c 'Message History' alice.out)"
  check "history file written"             "$(wc -l < history.dat 2>/dev/null || echo 0)" 2

  # --- 10: same account twice at once --------------------------------------
  drive hold.out 1 alice alicepw SLEEP:4 5 &
  local HOLD=$!
  sleep 1.5
  drive dup.out 1 alice alicepw SLEEP:0.5 3
  check "concurrent duplicate login blocked" "$(grep -c 'rejected: already logged in' srv.out)"
  wait $HOLD 2>/dev/null
  sleep 0.5

  # --- 11 & 12: slot recycling and zombies ---------------------------------
  for _ in $(seq 1 12); do drive /dev/null 1 bob bobpw 5; done
  sleep 0.5
  local top
  top=$(grep -oE 'slot [0-9]+' srv.out | grep -oE '[0-9]+' | sort -n | tail -1)
  if [ "${top:-99}" -le 3 ]; then ok "slots recycled (highest used: $top)"
  else bad "slots leaking (highest used: $top after 12 reconnects)"; fi
  check "no zombie processes"              "$(( 1 - $(ps -eo stat= | grep -c '^Z') ))"

  # --- 13: discovery server survives a restart -----------------------------
  pkill -9 -f './dns'; sleep 0.5
  ./dns > dns2.out 2>&1 & disown
  sleep 0.6
  drive persist.out 1 alice alicepw SLEEP:1 3 SLEEP:0.5 5
  check "registrations survive DNS restart" "$(grep -c 'Active Users' persist.out)"

  cleanup
}

echo "Building..."
make >/dev/null 2>&1 || { echo "BUILD FAILED"; exit 1; }

case "${1:-all}" in
  all) for s in server thread_server select_server; do run_suite "$s"; done ;;
  *)   run_suite "$1" ;;
esac

echo ""
echo "=========================================================="
echo " TOTAL: $PASS passed, $FAIL failed"
echo "=========================================================="
[ "$FAIL" -eq 0 ]
