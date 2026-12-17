#!/bin/bash
# On your machine: run a series of two-site runs one after the other, unattended (e.g.
# with and without dispatcher), and copy each one into results/<run>/.
#
#   scripts/run-series.sh <series-file> [--dry-run]
#
# The series file, one item per line, `#` starts a comment:
#   placement placements/split-ffmpeg1.yaml   # published once, from the cloud, at the start
#   agents on                                 # on (default) or off, for every run
#   <run> <minutes> dispatch on|off
#
# Before each run, on both servers: the dispatcher as asked, every stage of the placement
# back to one replica, the agents on (also after a profiling campaign turned them off), scripts/prepare-run.sh (which also
# checks the link). Then the edge monitor and scripts/run-experiment.sh start in tmux,
# and once both have saved their logs, scripts/fetch-run.sh copies the run here. At the
# end the dispatcher is back on.
#
# It logs in with the SSH hosts of scripts/fetch.env, many times and without asking:
# open a shared connection to each server first (one password, then reused), e.g. in
# ~/.ssh/config:  ControlMaster auto / ControlPath ~/.ssh/cm-%C / ControlPersist 12h
# then `ssh <host> true` once for each. The tunnel between the sites must be up, and the
# machine must stay awake until the end (the runs themselves go on in tmux if it does not).
set -eu

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
usage() { sed -n '2,22p' "$0" | sed 's/^# \{0,1\}//'; }
FILE=""
DRY_RUN="false"
for a in "$@"; do
    case "$a" in
        --dry-run) DRY_RUN="true" ;;
        -h|--help) usage; exit 0 ;;
        *) FILE="$a" ;;
    esac
done
[ -n "$FILE" ] && [ -f "$FILE" ] || { usage; exit 1; }
die() { echo "Error: $*" >&2; exit 1; }
log() { echo "$(date '+%Y-%m-%d %H:%M:%S') $*"; }

PLACEMENT=""
AGENTS_MODE="on"
RUNS=()
while read -r a b c d rest; do
    [ -z "$a" ] || [ "${a#\#}" != "$a" ] && continue
    if [ "$a" = "placement" ]; then PLACEMENT="$b"; continue; fi
    if [ "$a" = "agents" ]; then
        [ "$b" = "on" ] || [ "$b" = "off" ] || die "agents must be on or off"
        AGENTS_MODE="$b"; continue
    fi
    [ "$c" = "dispatch" ] && { [ "$d" = "on" ] || [ "$d" = "off" ]; } && [ -z "$rest" ] \
        && [ "$b" -gt 0 ] 2>/dev/null || die "bad line in $FILE: '$a $b $c $d $rest'"
    RUNS+=("$a $b $d")
done < "$FILE"
[ -n "$PLACEMENT" ] && [ -f "$ROOT/$PLACEMENT" ] || die "the series file must name an existing placement"
[ ${#RUNS[@]} -gt 0 ] || die "no runs in $FILE"
for r in "${RUNS[@]}"; do
    read -r run _ _ <<< "$r"
    [ ! -e "$ROOT/results/$run" ] || die "results/$run already exists: choose another run name"
done

# One replica for every stage of each site in the placement.
start_replicas() {
    "$ROOT/.venv/bin/python" - "$ROOT/$PLACEMENT" "$1" <<'PY'
import sys, yaml
stages = yaml.safe_load(open(sys.argv[1]))["stages"]
print(",".join(f"{s}=1" for s, site in stages.items() if site == sys.argv[2]))
PY
}
EDGE_REPLICAS=$(start_replicas edge)
CLOUD_REPLICAS=$(start_replicas cloud)

total=0
for r in "${RUNS[@]}"; do read -r _ m _ <<< "$r"; total=$(( total + m + 8 )); done
echo "Series of ${#RUNS[@]} runs, placement $PLACEMENT, about $(( total / 60 )) h $(( total % 60 )) min:"
for r in "${RUNS[@]}"; do echo "  $r"; done
echo "Start replicas: edge $EDGE_REPLICAS, cloud $CLOUD_REPLICAS; agents $AGENTS_MODE"
[ "$DRY_RUN" = "false" ] || exit 0

. "$ROOT/scripts/fetch.env"
: "${EDGE_SSH:?set EDGE_SSH in scripts/fetch.env}"
: "${CLOUD_SSH:?set CLOUD_SSH in scripts/fetch.env}"
# On a server, in the checkout, with the kubectl of k3s.
on() {
    ssh -o BatchMode=yes "$1" "export KUBECONFIG=\${KUBECONFIG:-\$HOME/.kube/config}; cd ~/multisite-videosearcher-FIGARO && $2"
}
for host in "$EDGE_SSH" "$CLOUD_SSH"; do
    on "$host" true || die "cannot log in to $host without a password: open a shared connection first"
done
# The two sites reach each other: a few probes from the cloud broker to the edge controller
# and back, through the tunnel and the bridge.
link_ok() {
    on "$CLOUD_SSH" "timeout 60 .venv/bin/python scripts/link_probe.py --broker localhost:31883 --from cloud --to edge -n 5 --timeout 10" \
        | grep -q "^round trip: n=5 "
}
# A run is over when both monitors have saved the logs.
saved() {
    on "$CLOUD_SSH" "grep -q saved ~/runs/$1-cloud.console" 2>/dev/null \
        && on "$EDGE_SSH" "grep -q saved ~/runs/$1-edge.console" 2>/dev/null
}

link_ok || die "the sites do not reach each other: is the tunnel up? (scripts/tunnel.sh on the edge)"
log "publishing $PLACEMENT"
on "$CLOUD_SSH" ".venv/bin/python scripts/placement.py publish $PLACEMENT --broker localhost:31883 --timeout 300 | tail -1" \
    || die "the placement was not acknowledged by both sites within 5 minutes"

failed=0
for r in "${RUNS[@]}"; do
    read -r run minutes mode <<< "$r"
    if ! link_ok; then
        log "FAILED $run: the sites do not reach each other (tunnel down?)"; failed=$((failed + 1)); continue
    fi
    log "preparing $run: $minutes min, dispatch $mode"
    ok="true"
    for pair in "$CLOUD_SSH|$CLOUD_REPLICAS" "$EDGE_SSH|$EDGE_REPLICAS"; do
        host="${pair%%|*}"; replicas="${pair#*|}"
        on "$host" "scripts/run-mode.sh --dispatch $mode >/dev/null && scripts/run-mode.sh --replicas $replicas >/dev/null \
            && scripts/run-mode.sh --agents $AGENTS_MODE >/dev/null && scripts/prepare-run.sh > ~/runs/$run-prepare.log 2>&1 && scripts/run-mode.sh | head -3" || ok="false"
    done
    if [ "$ok" = "false" ]; then
        log "FAILED $run: a site is not ready (see ~/runs/$run-prepare.log on the servers)"; failed=$((failed + 1)); continue
    fi
    on "$EDGE_SSH" "tmux new-session -d -s $run \"bash -c 'export KUBECONFIG=\\\${KUBECONFIG:-\\\$HOME/.kube/config}; scripts/monitor-run.sh $run $minutes 2>&1 | tee ~/runs/$run-edge.console; exec bash'\""
    sleep 3
    on "$CLOUD_SSH" "tmux new-session -d -s $run \"bash -c 'scripts/run-experiment.sh $run $minutes 2>&1 | tee ~/runs/$run-cloud.console; exec bash'\""
    log "started $run"
    sleep $(( minutes * 60 ))
    waited=0
    until saved "$run"; do
        sleep 60; waited=$((waited + 1))
        [ $waited -lt 30 ] || { log "FAILED $run: logs not saved 30 min after the end"; failed=$((failed + 1)); continue 2; }
    done
    log "saved $run"
    "$ROOT/scripts/fetch-run.sh" "$run" 2>&1 | sed -n '/^Checks:/,$p'
done

for host in "$CLOUD_SSH" "$EDGE_SSH"; do on "$host" "scripts/run-mode.sh --dispatch on >/dev/null; scripts/run-mode.sh | head -2"; done
log "series ended: ${#RUNS[@]} runs, $failed failed"
