#!/bin/bash
# Empty this site's broker: recreate its pod, which loses everything it kept (its data is
# an emptyDir). Run it on a site after runs of that site alone (scripts/site_load.py),
# BEFORE the link to the other site is opened again.
#
#   scripts/reset-broker.sh
#
# Why: while the link is down the bridge sessions (cleansession false) keep what is meant
# for the other site: the jobs leaving this site, and the placement published here. Once
# the link is back the other site would receive all of them. Recreating the broker drops
# them, together with the retained placement and status and the dispatcher's session.
# The workers, the dispatcher, the controller and the gateway reconnect by themselves and
# keep the placement they know. Afterwards publish a placement again (the versions come
# from the clock, so the new one is always newer than what the sites remember):
#   .venv/bin/python scripts/placement.py publish placements/<file>.yaml --broker localhost:31883 [--sites <site>]
# Between runs only: jobs inside the pipeline at that moment are lost. No sudo.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

[[ "${1:-}" != "-h" && "${1:-}" != "--help" ]] || { sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//'; exit 0; }

load_site
step "Recreating the broker of $SITE"
kubectl -n "$NS" rollout restart deployment mosquitto-deployment >/dev/null
kubectl -n "$NS" rollout status deployment mosquitto-deployment --timeout=300s
# The clients reconnect with a back-off of up to 30 s.
sleep 35
echo "Broker recreated. Placement in force now:"
.venv/bin/python scripts/placement.py show --broker localhost:31883 | sed -n 1p
echo "Publish a placement again before the next run."
