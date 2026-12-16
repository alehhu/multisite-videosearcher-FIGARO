#!/bin/bash
# Run a list of profiling runs on THIS site alone, one after the other, unattended (also
# overnight): for each, set the replicas, clean up, load the site with
# scripts/site_load.py while scripts/monitor-run.sh records CPU and logs.
#
#   scripts/run-campaign.sh campaigns/<file>.txt [--name <campaign>] [--dry-run]
#
# Before: stop the tunnel (the link to the other site must be down), and start this in
# tmux. The campaign file sets the placement and the runs (see campaigns/README.md).
# Each run goes to ~/runs/<campaign>/<run>/<site>/ (site_load/, top.csv, the logs,
# run.yaml); a run that fails is recorded in ~/runs/<campaign>/campaign.log and the
# next one starts anyway. At the end the broker of this site is recreated
# (scripts/reset-broker.sh), so that nothing of the campaign reaches the other site when
# the link is opened again. No sudo.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() { sed -n '2,14p' "$0" | sed 's/^# \{0,1\}//'; }

FILE=""
NAME=""
DRY_RUN="false"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --name) NAME="${2:-}"; shift 2 ;;
        --dry-run) DRY_RUN="true"; shift ;;
        -h|--help) usage; exit 0 ;;
        -*) echo "Error: unknown option '$1'" >&2; usage; exit 1 ;;
        *) FILE="$1"; shift ;;
    esac
done
[[ -n "$FILE" && -f "$FILE" ]] || { usage; exit 1; }
NAME="${NAME:-$(basename "$FILE" .txt)-$(date +%Y%m%d-%H%M)}"

load_site
cd "$ROOT"

# The campaign file: `site edge|cloud`, `placement <file>`, `dispatch on|off`, then one run per line:
#   <run> <replicas> <concurrency> <minutes>
CAMPAIGN_SITE=""
PLACEMENT=""
DISPATCH_MODE="on"
RUN_LINES=()
while read -r a b c d rest; do
    [[ -z "$a" || "$a" == \#* ]] && continue
    case "$a" in
        site) CAMPAIGN_SITE="$b" ;;
        placement) PLACEMENT="$b" ;;
        dispatch) DISPATCH_MODE="$b" ;;
        *)
            [[ -n "$d" && -z "$rest" ]] || die "bad run line in $FILE: '$a $b $c $d $rest'"
            [[ "$c" =~ ^[0-9]+$ && "$d" =~ ^[0-9]+$ ]] || die "run $a: concurrency and minutes must be numbers"
            RUN_LINES+=("$a $b $c $d") ;;
    esac
done < "$FILE"
[[ -n "$PLACEMENT" && -f "$PLACEMENT" ]] || die "the campaign file must name an existing placement file"
[[ ${#RUN_LINES[@]} -gt 0 ]] || die "no runs in $FILE"
[[ "$CAMPAIGN_SITE" == "$SITE" ]] || die "$FILE is for site '$CAMPAIGN_SITE', this server is $SITE"

total=0
for line in "${RUN_LINES[@]}"; do read -r _ _ _ m <<< "$line"; total=$(( total + m + 2 )); done
echo "Campaign '$NAME' on $SITE: ${#RUN_LINES[@]} runs, placement $PLACEMENT, dispatch $DISPATCH_MODE,"
echo "about $(( total / 60 )) h $(( total % 60 )) min (each run: its minutes + about 2 for setup and the last jobs)."
for line in "${RUN_LINES[@]}"; do echo "  $line"; done

# The replicas of every run must fit on the CPU of this server (one core per replica).
if kubectl get nodes >/dev/null 2>&1; then
    sets=(); for line in "${RUN_LINES[@]}"; do read -r _ r _ _ <<< "$line"; sets+=("$r"); done
    python3 scripts/check_capacity.py "${sets[@]}" || die "some runs do not fit on this server: change $FILE"
fi
[[ "$DRY_RUN" == "false" ]] || exit 0

DIR="$RUNS_DIR/$NAME"
[[ ! -e "$DIR" ]] || die "$DIR already exists"
mkdir -p "$DIR"
cp "$FILE" "$DIR/campaign.txt"
LOG="$DIR/campaign.log"
note() { echo "$(date '+%Y-%m-%d %H:%M:%S') $*" | tee -a "$LOG"; }

step "Placement for this site alone"
scripts/prepare-run.sh --isolated --check || die "this site is not ready for a run alone"
.venv/bin/python scripts/placement.py publish "$PLACEMENT" --broker localhost:31883 --sites "$SITE" --isolated | tee -a "$LOG"
scripts/run-mode.sh --dispatch "$DISPATCH_MODE" --agents off | tee -a "$LOG"

failed=0
for line in "${RUN_LINES[@]}"; do
    read -r run replicas concurrency minutes <<< "$line"
    step "Run $run: $replicas, $concurrency jobs at a time, $minutes min"
    note "start $run"
    out="$DIR/$run/$SITE"
    if ! scripts/run-mode.sh --replicas "$replicas" >> "$LOG" 2>&1; then
        note "FAILED $run: could not set the replicas $replicas (more than fit on this server?)"
        failed=$((failed + 1))
        # Back to one replica each, so that pods left Pending do not hold up the next runs.
        scripts/run-mode.sh --replicas "$(echo "$replicas" | sed 's/=[0-9]*/=1/g')" >> "$LOG" 2>&1 || true
        continue
    fi
    if ! scripts/prepare-run.sh --isolated >> "$LOG" 2>&1; then
        note "FAILED $run: prepare-run (see $LOG)"; failed=$((failed + 1)); continue
    fi
    RUNS_DIR="$DIR" scripts/monitor-run.sh "$run" "$((minutes + 15))" --grace 0 --isolated \
        > "$DIR/monitor-$run.log" 2>&1 &
    monitor=$!
    sleep 2
    mkdir -p "$out"   # normally made by the monitor
    commit=$(git rev-parse --short HEAD)
    cat > "$out/run.yaml" <<EOF
name: $run
campaign: $NAME
started: $(date -Iseconds)
site: $SITE (alone, link down)
commit: $commit
placement: $PLACEMENT
load: site_load.py, $concurrency jobs at a time, $minutes minutes
mode: |
$(scripts/run-mode.sh | sed 's/^/  /')
EOF
    if .venv/bin/python scripts/site_load.py --broker localhost:31883 --site "$SITE" \
            --concurrency "$concurrency" --minutes "$minutes" --out "$out/site_load" \
            > "$out/site_load.log" 2>&1; then
        note "done $run"
    else
        note "FAILED $run: site_load.py (see $out/site_load.log)"; failed=$((failed + 1))
    fi
    # TERM, not INT: a background job of a script ignores SIGINT. It saves the logs and exits.
    kill -TERM "$monitor" 2>/dev/null || true
    wait "$monitor" 2>/dev/null || true
    sed -n '/^service time per stage/,$p' "$out/site_load.log" | tee -a "$LOG"
done

step "Summary"
.venv/bin/python scripts/campaign_summary.py "$DIR" | tee "$DIR/summary.txt" || echo "no summary"
note "campaign ended: ${#RUN_LINES[@]} runs, $failed failed"

step "Emptying the broker (nothing must reach the other site later)"
scripts/reset-broker.sh | tee -a "$LOG"
echo "Results in $DIR"
