#!/bin/bash
# On your machine: copy a campaign (scripts/run-campaign.sh) from the server that ran it
# into results/campaigns/<campaign>/, and print its summary.
#
#   scripts/fetch-campaign.sh edge|cloud <campaign>
#
# The SSH hosts come from scripts/fetch.env, as for scripts/fetch-run.sh. One connection.
set -eu

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
[ $# -eq 2 ] || { sed -n '2,7p' "$0" | sed 's/^# \{0,1\}//'; exit 0; }
SITE="$1"
CAMPAIGN="$2"
. "$ROOT/scripts/fetch.env"
case "$SITE" in
    edge) HOST="${EDGE_SSH:?set EDGE_SSH in scripts/fetch.env}" ;;
    cloud) HOST="${CLOUD_SSH:?set CLOUD_SSH in scripts/fetch.env}" ;;
    *) echo "Error: the site must be edge or cloud" >&2; exit 1 ;;
esac
OUT="$ROOT/results/campaigns"
[ ! -e "$OUT/$CAMPAIGN" ] || { echo "Error: $OUT/$CAMPAIGN already exists" >&2; exit 1; }
mkdir -p "$OUT"
echo "=== Copying campaign '$CAMPAIGN' from the $SITE ($HOST) ==="
ssh "$HOST" "tar -C runs -cf - '$CAMPAIGN'" | tar -C "$OUT" -xf -
"$ROOT/.venv/bin/python" "$ROOT/scripts/campaign_summary.py" "$OUT/$CAMPAIGN"
echo "Copied to $OUT/$CAMPAIGN"
