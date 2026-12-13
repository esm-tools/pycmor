#!/usr/bin/env bash
# Make the CMIP7 Data Request metadata file used by pycmor (CMIP7_DReq_metadata):
#   ecearth4/cmip7_metadata/<version>/metadata.json (ignored by git, see .gitignore)
#   (for ecearth4 runs; run.sh and env_mn5.sh use their own copy in $PYCMOR_WORK, made by env_mn5.sh install)
# Needs export_dreq_lists_json (CMIP7-data-request-api) on PATH and internet access.
# Usage: get-cmip7-metadata.sh [version]   (default v1.2.2.6)
set -euo pipefail

version=${1:-v1.2.2.6}
out=$(cd "$(dirname "$0")" && pwd)/cmip7_metadata/$version/metadata.json

# Keep the API config and download cache in a temporary folder, not in $HOME
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export CMIP7_DR_API_CONFIGFILE=$tmp/config.yaml
printf 'cache_dir: %s\ncheck_api_version: false\n' "$tmp/cache" > "$CMIP7_DR_API_CONFIGFILE"

mkdir -p "$(dirname "$out")"
export_dreq_lists_json -a "$version" "$tmp/experiments.json" -m "$out"

python3 - "$out" <<'EOF'
import json, sys
h = json.load(open(sys.argv[1]))["Header"]
print(sys.argv[1])
for k in ("dreq content version", "no. of variables", "dreq content sha256 hash", "dreq api version"):
    print(f"  {k}: {h.get(k)}")
EOF
