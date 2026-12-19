#!/bin/sh
# One-shot deploy of the optional Cloudflare Worker sentinel.
#
#   sh examples/deploy/deploy-sentinel.sh
#
# What it does, in order:
#   1. checks wrangler is available (override with WRANGLER=...);
#   2. if wrangler.toml is missing, copies the example template to
#      the repo root and stops so you can fill in the KV id;
#   3. if the KV namespace id is still the placeholder, offers to
#      run `wrangler kv namespace create SENTINEL_KV` and stops so
#      you can paste the printed id into wrangler.toml;
#   4. sets the SENTINEL_TOKEN secret via `wrangler secret put`
#      (wrangler prompts you; the value never touches this script,
#      the repo, or your shell history).  SKIP_SECRET=1 skips this
#      step when the secret is already set;
#   5. deploys with SENTINEL_MODE=probe_only by default.
#
# probe_only is the safe default: the sentinel holds NO provider
# credential, only probes the duty machine and records needsWake.
# SENTINEL_MODE=wake is an explicit opt-in -- read the split-brain
# section in README.md first, implement wakeMachine(), and bind
# provider credentials ONLY as Worker secrets.
#
# Prerequisites: a Cloudflare account and `wrangler login` done.
# This script contains no real ids, tokens or hostnames.
set -eu

WRANGLER=${WRANGLER:-wrangler}
SENTINEL_MODE=${SENTINEL_MODE:-probe_only}
SKIP_SECRET=${SKIP_SECRET:-0}

case "$SENTINEL_MODE" in
  probe_only)
    ;;
  wake)
    echo "WARNING: SENTINEL_MODE=wake -- the sentinel will hold provider" >&2
    echo "credentials as Worker secrets and can wake machines.  Make sure" >&2
    echo "you have read the split-brain section in README.md." >&2
    ;;
  *)
    echo "error: SENTINEL_MODE must be probe_only or wake, got '$SENTINEL_MODE'" >&2
    exit 1
    ;;
esac

if ! command -v "$WRANGLER" >/dev/null 2>&1; then
  echo "error: '$WRANGLER' not found in PATH." >&2
  echo "Install it first, e.g.:  npm install -g wrangler" >&2
  echo "or point WRANGLER at the binary: WRANGLER=/path/to/wrangler sh $0" >&2
  exit 1
fi

# Run from the repo root: wrangler.toml and sentinel/worker.js live
# there / relative to there.  This script is in examples/deploy/.
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
REPO_ROOT=$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd)
cd "$REPO_ROOT"

if [ ! -f sentinel/worker.js ]; then
  echo "error: sentinel/worker.js not found under $REPO_ROOT" >&2
  exit 1
fi

if [ ! -f wrangler.toml ]; then
  cp examples/deploy/wrangler.toml.example wrangler.toml
  echo "Created wrangler.toml from examples/deploy/wrangler.toml.example."
  echo "Next: create the KV namespace and paste its id into wrangler.toml:"
  echo "  $WRANGLER kv namespace create SENTINEL_KV"
  echo "Then re-run this script.  (wrangler.toml is yours; do not put"
  echo "any token or provider credential in it.)"
  exit 1
fi

if grep -q '<your-kv-namespace-id>' wrangler.toml; then
  echo "wrangler.toml still contains the placeholder KV namespace id."
  echo "Create the namespace with:"
  echo "  $WRANGLER kv namespace create SENTINEL_KV"
  if [ -t 0 ]; then
    printf 'Run that now? [y/N] '
    read -r answer || answer=""
    case "$answer" in
      y|Y|yes|YES)
        "$WRANGLER" kv namespace create SENTINEL_KV
        ;;
      *)
        echo "Skipped.  Run it yourself, paste the id, then re-run."
        ;;
    esac
  fi
  echo "Paste the printed id into wrangler.toml (replacing"
  echo "<your-kv-namespace-id>), then re-run this script."
  exit 1
fi

if [ "$SKIP_SECRET" = "1" ]; then
  echo "SKIP_SECRET=1: leaving the existing SENTINEL_TOKEN secret as is."
else
  echo "Setting SENTINEL_TOKEN secret (wrangler will prompt for the"
  echo "value; use the same token your keeper heartbeat sends in the"
  echo "X-Sentinel-Token header).  Re-run with SKIP_SECRET=1 to skip."
  "$WRANGLER" secret put SENTINEL_TOKEN
fi

echo "Deploying sentinel with SENTINEL_MODE=$SENTINEL_MODE ..."
"$WRANGLER" deploy --var "SENTINEL_MODE:$SENTINEL_MODE"

echo "Done.  Sentinel deployed in $SENTINEL_MODE mode."
if [ "$SENTINEL_MODE" = "probe_only" ]; then
  echo "It holds no provider credential: it only probes the duty"
  echo "machine and records needsWake.  Watch /status and wire an"
  echo "alert channel to needsWake before considering wake mode."
fi
