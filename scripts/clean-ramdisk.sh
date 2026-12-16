#!/bin/bash
# Remove the job directories left on a site's ramdisk after an experiment: the workers
# delete them when a job leaves the site, so these are failed jobs, or jobs that ended
# on this site without a final cleanup. Run this on EACH node between experiments.
#
#   scripts/clean-ramdisk.sh                  # dry run: shows what would be removed
#   scripts/clean-ramdisk.sh --delete         # actually removes (no sudo if a stage pod runs)
#   scripts/clean-ramdisk.sh --dir /mnt/ramdisk --pattern 'test-*' --delete
#
# Only directories directly under --dir whose name matches --pattern are touched:
# seed/, video.mp4 and anything else are left alone. By default these are the names of
# the jobs: job-<uuid> from the gateway, <timestamp> from Locust. Jobs sent with another
# "dir" (e.g. test-1) need their own --pattern.
set -euo pipefail

DIR="/mnt/ramdisk"
NAMES=(-name 'job-*' -o -name '[0-9]*')
LABEL="job-* or [0-9]*"
DELETE="false"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --dir) DIR="${2:-}"; shift 2 ;;
        --pattern)
            PATTERN="${2:-}"; shift 2
            if [[ -z "$PATTERN" || "$PATTERN" == "*" || "$PATTERN" == "seed" || "$PATTERN" == "seed*" ]]; then
                echo "Error: refusing pattern '$PATTERN' (it would match the seeds)" >&2; exit 1
            fi
            NAMES=(-name "$PATTERN"); LABEL="$PATTERN" ;;
        --delete) DELETE="true"; shift ;;
        -h|--help) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) echo "Error: unknown argument '$1'" >&2; exit 1 ;;
    esac
done

if [[ ! -d "$DIR" ]]; then
    echo "Error: $DIR is not a directory" >&2; exit 1
fi

COUNT=$(find "$DIR" -mindepth 1 -maxdepth 1 -type d \( "${NAMES[@]}" \) | wc -l | tr -d ' ')
SIZE=$(find "$DIR" -mindepth 1 -maxdepth 1 -type d \( "${NAMES[@]}" \) -exec du -sk {} + 2>/dev/null | awk '{s+=$1} END {printf "%.1f", s/1024}')
echo "$COUNT job directories matching '$LABEL' in $DIR (${SIZE:-0.0} MB)"

if [[ "$DELETE" != "true" ]]; then
    find "$DIR" -mindepth 1 -maxdepth 1 -type d \( "${NAMES[@]}" \) | sort | head -5
    echo "Dry run: nothing removed. Re-run with --delete."
    exit 0
fi
# The pods write the job directories as root. Without sudo (e.g. in an unattended
# sequence of runs) they are removed from inside a stage pod, which mounts the ramdisk
# as root; sudo only if no stage pod runs here.
RM=(rm -rf)
NOT_MINE=$(find "$DIR" -mindepth 1 -maxdepth 2 \( -path "$DIR/seed" -prune -o ! -user "$(id -u)" -print \) | grep -cv "^$DIR/seed" || true)
if [[ $EUID -ne 0 && "$NOT_MINE" -gt 0 ]]; then
    if [[ -z "${KUBECONFIG:-}" && -f "$HOME/.kube/config" ]]; then export KUBECONFIG="$HOME/.kube/config"; fi
    pod=$(kubectl -n multisite get pods -l tier=pipeline --field-selector=status.phase=Running \
          -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
    if [[ -n "$pod" && "$DIR" == "/mnt/ramdisk" ]]; then
        echo "Job directories written by the pods: removing them from inside $pod."
        kubectl -n multisite exec "$pod" -- \
            find "$DIR" -mindepth 1 -maxdepth 1 -type d \( "${NAMES[@]}" \) -exec rm -rf {} +
        echo "Removed. Left in $DIR:"; ls "$DIR"
        exit 0
    fi
    echo "Some job directories belong to another user (the pods write them as root): removing them with sudo."
    RM=(sudo rm -rf)
fi
find "$DIR" -mindepth 1 -maxdepth 1 -type d \( "${NAMES[@]}" \) -exec "${RM[@]}" {} +
echo "Removed. Left in $DIR:"; ls "$DIR"
