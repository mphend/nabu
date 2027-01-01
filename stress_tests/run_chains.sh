#!/bin/bash
#
# Copyright notice:
# Free use is permitted under the guidelines and in accordance with the most current
# version of the MIT License.
# https://www.opensource.org/licenses/MIT
#
# run_chains.sh -- run the stress tests repeatedly, looking for rare failures
#
# A chain is several runs of one stress test against the same database,
# with one random set of parameters; each run gets its own seed. Several
# bugs have only shown up in the second or later run against a database,
# so a chain, not a single run, is the unit of testing. Chains run until a
# time limit or a chain count is reached, a few at a time.
#
# A chain that fails keeps everything needed to reproduce it in
# <work>/failures/<chain>: the database, every run's log, and a 'replay'
# script with the exact commands. A chain that passes is deleted, since
# each database holds tens of thousands of files and /tmp-like filesystems
# run out of inodes (which shows up as fake corruption).
#
# A run fails on a nonzero exit, or on any sanitizer report in its log
# (UndefinedBehaviorSanitizer reports without exiting).
#
# With --kill-percent, a run (other than a chain's last) is killed at a
# random moment with that probability, and the runs after it must recover:
# whatever the killed run left behind is the next run's starting point.

set -u

usage() {
    cat <<EOF
usage: $0 [options] work-dir

  --build DIR          build tree whose stress_tests/ to run (default: build)
  --hours H            stop starting chains after H hours (default: 1)
  --chains N           stop after N chains (default: no limit)
  --parallel N         chains run at once (default: 2)
  --runs N             runs per chain (default: 3)
  --test NAME          sync, rw, or mixed (default: mixed)
  --kill-percent P     chance, in percent, of killing a run partway (default: 0)
  --min-free-inodes N  wait before a chain while fewer are free (default: 400000)
EOF
    exit 2
}

BUILD=build
HOURS=1
CHAINS=0
PARALLEL=2
RUNS=3
TEST=mixed
KILL_PERCENT=0
MIN_FREE_INODES=400000
WORK=

while [ $# -gt 0 ]; do
    case "$1" in
        --build) BUILD=$2; shift 2 ;;
        --hours) HOURS=$2; shift 2 ;;
        --chains) CHAINS=$2; shift 2 ;;
        --parallel) PARALLEL=$2; shift 2 ;;
        --runs) RUNS=$2; shift 2 ;;
        --test) TEST=$2; shift 2 ;;
        --kill-percent) KILL_PERCENT=$2; shift 2 ;;
        --min-free-inodes) MIN_FREE_INODES=$2; shift 2 ;;
        -h|--help) usage ;;
        -*) echo "unknown option $1"; usage ;;
        *) WORK=$1; shift ;;
    esac
done
[ -n "$WORK" ] || usage
case "$TEST" in sync|rw|mixed) ;; *) echo "--test must be sync, rw or mixed"; exit 2 ;; esac

BUILD=$(cd "$BUILD" && pwd) || exit 2
for b in branch_tag_sync_stress concurrent_rw_stress; do
    [ -x "$BUILD/stress_tests/$b" ] || { echo "no $BUILD/stress_tests/$b -- build it first"; exit 2; }
done
mkdir -p "$WORK/failures" || exit 2
WORK=$(cd "$WORK" && pwd)
RESULTS=$WORK/results.txt

# sanitizer defaults, unless the caller set their own. Deadlock reports are
# off: the label existence locks are always taken with a timeout, and
# ThreadSanitizer reports their order across labels during branch creation.
export ASAN_OPTIONS=${ASAN_OPTIONS:-detect_leaks=1}
export UBSAN_OPTIONS=${UBSAN_OPTIONS:-print_stacktrace=1}
export TSAN_OPTIONS=${TSAN_OPTIONS:-halt_on_error=0 detect_deadlocks=0 history_size=4}

SANITIZER_PATTERN='ERROR: AddressSanitizer|ERROR: LeakSanitizer|WARNING: ThreadSanitizer|runtime error:'

rand() { # rand LOW HIGH
    echo $(( $1 + RANDOM % ($2 - $1 + 1) ))
}

free_inodes() {
    df -iP "$WORK" | awk 'NR == 2 { print $4 }'
}

# prints one chain's test and parameters, chosen at random
choose() {
    local test=$TEST
    [ "$test" = mixed ] && test=$([ $((RANDOM % 2)) = 0 ] && echo sync || echo rw)

    # narrow regions make writers and readers collide in the same leaves
    local half=$(( $(rand 0 2) == 0 ? $(rand 200 1000) : $(rand 2000 20000) ))
    local args="--writers $(rand 1 8) --readers $(rand 1 8) --duration $(rand 10 30)"
    args="$args --batch-size $(rand 5 200) --read-span $(rand 5 200) --read-batch-size $(rand 10 1000)"
    args="$args --region-min=-$half --region-max=$half"
    if [ "$test" = sync ]; then
        args="$args --copies $(rand 1 6) --churn-threads $(rand 1 6)"
        args="$args --branch-pool $(rand 2 16) --tag-pool $(rand 2 16)"
        echo "branch_tag_sync_stress $args"
    else
        echo "concurrent_rw_stress $args"
    fi
}

# runs one chain; prints one summary line per run to the results file
chain() {
    local id=$1
    local dir=$WORK/chains/$id
    rm -rf "$dir"
    mkdir -p "$dir"

    local spec
    spec=$(choose)
    local binary=${spec%% *}
    local args=${spec#* }
    local duration
    duration=$(echo "$args" | sed -n 's/.*--duration \([0-9]*\).*/\1/p')

    # a replay is kept only once the chain has failed, and moved to
    # failures/ -- so its paths name where it will be, in full
    local kept=$WORK/failures/$id
    {
        echo "#!/bin/bash"
        echo "# chain $id -- replays its runs, in order, against a fresh database"
        echo "# (replay-db beside this script; db is the failing chain's own"
        echo "# database, kept as it was)"
        echo "rm -rf $kept/replay-db"
    } > "$dir/replay"
    chmod +x "$dir/replay"

    local failed=0 n
    for n in $(seq 1 "$RUNS"); do
        local seed=$RANDOM$RANDOM
        local log=$dir/run$n.txt
        local cmd="$BUILD/stress_tests/$binary $args --seed $seed $dir/db"
        local killed=0 rc

        if [ "$n" -lt "$RUNS" ] && [ "$(rand 1 100)" -le "$KILL_PERCENT" ]; then
            local after=$(rand 2 $((duration + 5)))
            echo "timeout -s KILL $after $BUILD/stress_tests/$binary $args --seed $seed $kept/replay-db  # killed" >> "$dir/replay"
            timeout -s KILL "$after" $cmd > "$log" 2>&1
            rc=$?
            # 124 is timeout's report that it killed the run -- the kill
            # itself, not a failure
            [ "$rc" = 124 ] && killed=1
        else
            echo "$BUILD/stress_tests/$binary $args --seed $seed $kept/replay-db" >> "$dir/replay"
            $cmd > "$log" 2>&1
            rc=$?
        fi

        local outcome=pass
        if grep -qE "$SANITIZER_PATTERN" "$log"; then
            outcome="FAIL (sanitizer report)"
        elif [ "$killed" = 1 ]; then
            outcome=killed
        elif [ "$rc" != 0 ]; then
            outcome="FAIL (exit $rc)"
        fi
        echo "$(date '+%F %T') chain $id run $n: $outcome -- $binary $args --seed $seed" >> "$RESULTS"

        if [ "${outcome:0:4}" = FAIL ]; then
            failed=1
            break
        fi
    done

    if [ "$failed" = 1 ]; then
        rm -rf "$WORK/failures/$id"
        mv "$dir" "$WORK/failures/$id"
    else
        rm -rf "$dir"
    fi
}

deadline=$(( $(date +%s) + $(awk "BEGIN { printf \"%d\", $HOURS * 3600 }") ))
started=0
START="$(date '+%F %T') starting:"
echo "$START build $BUILD, $RUNS runs per chain, $PARALLEL at once, test $TEST, kill $KILL_PERCENT%" >> "$RESULTS"

while true; do
    [ "$(date +%s)" -ge "$deadline" ] && break
    [ "$CHAINS" -gt 0 ] && [ "$started" -ge "$CHAINS" ] && break

    while [ "$(jobs -rp | wc -l)" -ge "$PARALLEL" ]; do
        wait -n
    done
    while [ "$(free_inodes)" -lt "$MIN_FREE_INODES" ]; do
        if [ "$(jobs -rp | wc -l)" = 0 ]; then
            echo "$(date '+%F %T') only $(free_inodes) inodes free with nothing running -- stopping" >> "$RESULTS"
            break 2
        fi
        wait -n
    done

    started=$((started + 1))
    chain "$(date +%Y%m%d-%H%M%S)-$started" &
done
wait

# counts only this invocation's runs: the results file is appended to
this_run=$(awk -v start="$START" 'index($0, start) { keep = 1 } keep' "$RESULTS")
passed=$(echo "$this_run" | grep -c ": pass")
killed=$(echo "$this_run" | grep -c ": killed")
failures=$(echo "$this_run" | grep -c ": FAIL")
echo "$(date '+%F %T') done: $started chains started, $passed runs passed, $killed killed, $failures chains failed (see $WORK/failures)" | tee -a "$RESULTS"
