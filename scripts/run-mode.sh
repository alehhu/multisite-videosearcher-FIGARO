#!/bin/bash
# Show or change how this site runs, between runs: dispatcher on or off, agents on or off,
# fixed replicas per stage. Without options it only shows the current mode.
#
#   scripts/run-mode.sh                                  # show
#   scripts/run-mode.sh --dispatch off                   # workers on shared subscriptions
#   scripts/run-mode.sh --agents off --replicas deepspeech=4,ffmpeg2=4
#   scripts/run-mode.sh --dispatch on --agents on        # back to the normal setup
#
# --dispatch sets DISPATCH on the dispatcher and on every stage (they restart): use the
#   same value on both sites. With off the dispatcher clears its session and idles.
# --agents sets AGENTS on the local controller (it restarts). off: the agents are scaled
#   to 0 and every stage keeps the replicas it has; on: the agents of the stages running
#   here are started again, one at a time. Only on a site set up with AGENTS="true".
# --replicas scales stages that run here to a fixed number (with the agents off; with
#   them on, the next decision of the agent overrides it).
# It waits until what it restarted is ready. No sudo.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

usage() { sed -n '2,18p' "$0" | sed 's/^# \{0,1\}//'; }

DISPATCH=""
AGENTS_MODE=""
REPLICAS=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --dispatch) DISPATCH="${2:-}"; shift 2 ;;
        --agents) AGENTS_MODE="${2:-}"; shift 2 ;;
        --replicas) REPLICAS="${2:-}"; shift 2 ;;
        -h|--help) usage; exit 0 ;;
        *) echo "Error: unknown argument '$1'" >&2; usage; exit 1 ;;
    esac
done
[[ -z "$DISPATCH" || "$DISPATCH" == "on" || "$DISPATCH" == "off" ]] || die "--dispatch must be on or off"
[[ -z "$AGENTS_MODE" || "$AGENTS_MODE" == "on" || "$AGENTS_MODE" == "off" ]] || die "--agents must be on or off"

load_site

# Value of an environment variable set on a deployment ("" if not set there).
env_of() {
    kubectl -n "$NS" get deployment "$1" \
        -o jsonpath="{.spec.template.spec.containers[0].env[?(@.name==\"$2\")].value}" 2>/dev/null || true
}

wait_ready() {
    local d
    for d in "$@"; do
        if [[ "$(replicas "$d")" -gt 0 ]]; then
            kubectl -n "$NS" rollout status deployment "$d" --timeout=900s >/dev/null \
                || die "$d not ready after 15 minutes"
        fi
    done
}

show() {
    local dispatch agents s line=""
    dispatch=$(env_of dispatcher DISPATCH)
    agents=$(env_of local-controller AGENTS)
    [[ -n "$agents" ]] || agents=$([[ "$AGENTS" == "true" ]] && echo 1 || echo 0)
    echo "site:     $SITE"
    echo "dispatch: $([[ "$dispatch" == "0" ]] && echo off || echo on)"
    echo "agents:   $([[ "$agents" == "0" ]] && echo off || echo on)"
    for s in "${STAGES[@]}"; do line+="$s=$(replicas "$s-deployment") "; done
    echo "replicas: $line"
}

if [[ -z "$DISPATCH$AGENTS_MODE$REPLICAS" ]]; then
    show
    exit 0
fi

if [[ -n "$DISPATCH" ]]; then
    value=$([[ "$DISPATCH" == "on" ]] && echo 1 || echo 0)
    step "Dispatcher $DISPATCH"
    deployments=(dispatcher)
    for s in "${STAGES[@]}"; do deployments+=("$s-deployment"); done
    for d in "${deployments[@]}"; do
        if [[ "$(env_of "$d" DISPATCH)" != "$value" ]]; then
            kubectl -n "$NS" set env deployment "$d" "DISPATCH=$value" >/dev/null
        fi
    done
    wait_ready "${deployments[@]}"
    echo "done: dispatcher and stages restarted with DISPATCH=$value"
fi

if [[ -n "$AGENTS_MODE" ]]; then
    agent_deployments=$(kubectl -n "$NS" get deployment -l tier=agent -o name 2>/dev/null || true)
    if [[ "$AGENTS_MODE" == "on" && -z "$agent_deployments" ]]; then
        die "no agents on this site: set AGENTS=\"true\" in site.env and run scripts/setup-site.sh"
    fi
    value=$([[ "$AGENTS_MODE" == "on" ]] && echo 1 || echo 0)
    step "Agents $AGENTS_MODE"
    if [[ "$AGENTS_MODE" == "off" ]]; then
        for d in $agent_deployments; do
            kubectl -n "$NS" scale "$d" --replicas=0 >/dev/null
        done
    else
        # One at a time: an agent (Ray) takes a lot of memory while it starts.
        for s in $(running_stages); do
            if kubectl -n "$NS" get deployment "agent-$s" >/dev/null 2>&1; then
                kubectl -n "$NS" scale deployment "agent-$s" --replicas=1 >/dev/null
                wait_ready "agent-$s"
            fi
        done
    fi
    if [[ "$(env_of local-controller AGENTS)" != "$value" ]]; then
        kubectl -n "$NS" set env deployment local-controller "AGENTS=$value" >/dev/null
    fi
    wait_ready local-controller
    echo "done: AGENTS=$value on the controller"
fi

if [[ -n "$REPLICAS" ]]; then
    step "Fixed replicas"
    IFS=',' read -ra pairs <<< "$REPLICAS"
    scaled=()
    for pair in "${pairs[@]}"; do
        s="${pair%%=*}"; n="${pair#*=}"
        [[ " ${STAGES[*]} " == *" $s "* ]] || die "unknown stage '$s'"
        [[ "$n" =~ ^[0-9]+$ && "$n" -ge 1 ]] || die "$s: replicas must be a number >= 1"
        [[ "$(replicas "$s-deployment")" -gt 0 ]] || die "$s does not run on this site (placement)"
        kubectl -n "$NS" scale deployment "$s-deployment" --replicas="$n" >/dev/null
        scaled+=("$s-deployment")
    done
    wait_ready "${scaled[@]}"
    echo "done: $REPLICAS"
fi

echo
show
