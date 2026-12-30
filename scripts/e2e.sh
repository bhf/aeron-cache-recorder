#!/usr/bin/env bash
# End-to-end test against a real Aeron Cache WebSocket gateway.
#
# Stands up the `ws` pattern from aeron-cache-patterns, forwards its port, and runs tests/e2e.rs. The same locally
# (minikube, the default) and on CI (kind). Needs Postgres at TEST_DATABASE_URL.
#
# Env:
#   CLUSTER       minikube | kind         (default minikube)
#   CACHE_TYPE    ephemeral | clustered   (default ephemeral)
#   PATTERNS_DIR  path to aeron-cache-patterns (default: sibling of this repo)
#   KEEP          set to 1 to skip teardown
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER="${CLUSTER:-minikube}"
CACHE_TYPE="${CACHE_TYPE:-ephemeral}"
PATTERNS_DIR="${PATTERNS_DIR:-$REPO_ROOT/../aeron-cache-patterns}"
NAMESPACE=aeroncache-patterns
: "${TEST_DATABASE_URL:?must be set}"
[ -d "$PATTERNS_DIR" ] || { echo "aeron-cache-patterns not found at '$PATTERNS_DIR' (set PATTERNS_DIR)" >&2; exit 1; }

FORWARD_PID=
cleanup() {
  [ -z "$FORWARD_PID" ] || kill "$FORWARD_PID" 2>/dev/null || true
  [ "${KEEP:-}" = 1 ] || make -C "$PATTERNS_DIR" down PATTERN=ws CLUSTER="$CLUSTER" || true
}
trap cleanup EXIT

echo "==> Deploying the ws pattern"
make -C "$PATTERNS_DIR" cluster-up PATTERN=ws CLUSTER="$CLUSTER"
make -C "$PATTERNS_DIR" deploy PATTERN=ws CACHE_TYPE="$CACHE_TYPE"
# `kubectl wait --all` fails if it runs before any pod exists.
for _ in $(seq 30); do
  [ -z "$(kubectl get pods -n "$NAMESPACE" --no-headers 2>/dev/null)" ] || break
  sleep 2
done
kubectl wait -n "$NAMESPACE" --for=condition=ready pod --all --timeout=300s

kubectl port-forward -n "$NAMESPACE" svc/aeroncache-ws 7071:7071 >/dev/null &
FORWARD_PID=$!
curl --fail --silent --show-error --retry 20 --retry-delay 2 --retry-connrefused http://localhost:7071/readiness/ >/dev/null

echo "==> Running the end-to-end test"
cd "$REPO_ROOT"
RECORDER_E2E_WS_URL=ws://localhost:7071 cargo test --locked --test e2e -- --nocapture
