#!/usr/bin/env bash
# pycmor env on MN5 from pixi.lock, plus CMIP7 DReq metadata.
# Usage: env_mn5.sh plan|install|check  (settings: ecearth4/settings.example)
# install needs internet (login node with access).
set -euo pipefail

PIXI_VERSION=${PIXI_VERSION:-0.81.0}
# sha256 of the 0.81.0 musl tarball; set both when changing the version.
PIXI_SHA256=${PIXI_SHA256:-7aa3ec39aecceff9062fa2ed4d42cbaa0bdc25ddea727d048e061cf188d434f6}
DREQ_VERSION=${DREQ_VERSION:-v1.2.2.4}
DREQ_API_VERSION=${DREQ_API_VERSION:-1.5.1}
# remap_conservative (remap_method pycdo): pycdo in the env, cdo from conda-forge (pixi global).
PYCDO_VERSION=${PYCDO_VERSION:-0.2.1}
EARTHKIT_GEO_VERSION=${EARTHKIT_GEO_VERSION:-1.2.0}
CDO_VERSION=${CDO_VERSION:-2.6.5}

SRC=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
# Settings: ecearth4/ecearth4.env (git-ignored), or the file in
# ECEARTH4_SETTINGS. Lines NAME=value; variables already set win.
SETTINGS=${ECEARTH4_SETTINGS:-$SRC/ecearth4/ecearth4.env}
if [ -f "$SETTINGS" ]; then
    # shortcut: needs shell syntax (quote values with spaces); variables exported before win.
    _env=$(export -p); set -a; source "$SETTINGS"; set +a; eval "$_env"
fi
WORK=${PYCMOR_WORK:?set PYCMOR_WORK in $SETTINGS}
PIXI=$WORK/bin/pixi
DREQ_VENV=$WORK/dreq-venv
export PIXI_HOME=$WORK/pixi-global
METADATA=$WORK/cmip7_metadata/$DREQ_VERSION/metadata.json
# cmip7-cmor-common, for steps that use it: public repo at a tag; a local
# checkout in CMIP7_CMOR_COMMON overrides it (development).
COMMON_URL=${COMMON_URL:-https://github.com/matDDTCmor/cmip7-cmor-common.git}
COMMON_TAG=${COMMON_TAG:-v0.3.0}
COMMON=${CMIP7_CMOR_COMMON:-}
COMMON_SRC=${COMMON:-git+$COMMON_URL@$COMMON_TAG}
COMMON_MIN=0.3.0

# Locked env only: no ~/.local packages (pip --user) on top of it.
export PYTHONNOUSERSITE=1

# Caches off HOME (quota).
export PIXI_CACHE_DIR=$WORK/cache/pixi RATTLER_CACHE_DIR=$WORK/cache/rattler
export UV_CACHE_DIR=$WORK/cache/uv PIP_CACHE_DIR=$WORK/cache/pip

plan() {
    cat <<EOF
settings   $SETTINGS $([ -f "$SETTINGS" ] && echo found || echo missing)
src        $SRC ($(git -C "$SRC" rev-parse --short HEAD))
work       $WORK
pixi       $PIXI_VERSION -> $PIXI
env        $SRC/.pixi/envs/default (pixi install --frozen)
submodules $(git -C "$SRC" submodule status | awk '{printf "%s@%.8s ", $2, $1}')
dreq       CMIP7-data-request-api $DREQ_API_VERSION in $DREQ_VENV
metadata   $METADATA
common     $COMMON_SRC $([ -n "$COMMON" ] && git -C "$COMMON" log -1 --format="(%h %s)" 2>/dev/null)
pycdo      $PYCDO_VERSION in the env
earthkit-geo $EARTHKIT_GEO_VERSION in the env (optional, remap_method earthkit)
cdo        $CDO_VERSION -> $PIXI_HOME/bin/cdo (pixi global, conda-forge)
EOF
}

install() {
    if [ -n "$COMMON" ] && [ ! -d "$COMMON" ]; then
        echo "CMIP7_CMOR_COMMON not found: '$COMMON' (unset it to use $COMMON_URL@$COMMON_TAG)" >&2; exit 1
    fi
    curl -fsS -o /dev/null https://conda.anaconda.org/conda-forge/channeldata.json \
        || { echo "no internet: run on a login node with access" >&2; exit 1; }
    mkdir -p "$WORK/bin" "$(dirname "$METADATA")"
    if [ ! -x "$PIXI" ]; then
        tgz=$(mktemp)
        curl -fsSL -o "$tgz" "https://github.com/prefix-dev/pixi/releases/download/v$PIXI_VERSION/pixi-x86_64-unknown-linux-musl.tar.gz"
        echo "$PIXI_SHA256  $tgz" | sha256sum -c --quiet || { echo "pixi checksum mismatch" >&2; rm -f "$tgz"; exit 1; }
        tar xzf "$tgz" -C "$WORK/bin" pixi
        rm -f "$tgz"
    fi
    git -C "$SRC" submodule update --init
    # --frozen: the lock is older than pyproject.toml (--locked refuses it).
    "$PIXI" install --frozen --manifest-path "$SRC/pyproject.toml"
    # DReq API is not in the lock; separate venv, only for metadata.json.
    if [ ! -x "$DREQ_VENV/bin/export_dreq_lists_json" ]; then
        "$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" python -m venv "$DREQ_VENV"
        "$DREQ_VENV/bin/pip" install -q "CMIP7-data-request-api==$DREQ_API_VERSION"
    fi
    # common deps (numpy, netCDF4) are in the lock: --no-deps keeps it intact.
    "$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" python -m ensurepip > /dev/null
    "$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" python -m pip install -q --no-deps --force-reinstall "$COMMON_SRC"
    "$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" python -m pip install -q --no-deps "pycdo==$PYCDO_VERSION"
    "$PIXI" global install "cdo==$CDO_VERSION"
    # optional (remap_method earthkit): a failure must not break the env; the dry run shows what would change.
    PYRUN=("$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" python)
    "${PYRUN[@]}" -m pip install --dry-run "earthkit-geo==$EARTHKIT_GEO_VERSION" || echo "earthkit-geo dry run failed (optional)"
    "${PYRUN[@]}" -m pip install -q "earthkit-geo==$EARTHKIT_GEO_VERSION" || echo "earthkit-geo not installed (optional)"
    "${PYRUN[@]}" -m pip check || echo "pip check reports conflicts (see above)"
    if [ ! -s "$METADATA" ]; then
        tmp=$(mktemp -d)
        "$DREQ_VENV/bin/export_dreq_lists_json" -a "$DREQ_VERSION" "$tmp/experiments.json" -m "$METADATA"
        rm -rf "$tmp"
    fi
    check
}

check() {
    "$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" python -c \
        'import sys, pycmor; print("pycmor", pycmor.__version__, "python", sys.version.split()[0])'
    # Every module must come from the env (sys.prefix), not from ~/.local.
    "$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" python -c \
        'import sys, numpy, xarray; [print(m.__name__, m.__version__, "ok" if m.__file__.startswith(sys.prefix) else "OUTSIDE ENV " + m.__file__) for m in (numpy, xarray)]'
    "$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" python -c '
import json, sys
from importlib.metadata import distribution
d = distribution("cmip7-cmor-common")
v = d.version
ok = tuple(map(int, v.split(".")[:3])) >= tuple(map(int, sys.argv[1].split(".")))
u = json.loads(d.read_text("direct_url.json") or "{}")
vcs = u.get("vcs_info", {})
src = u.get("url", "?")
if vcs:
    src += "@" + vcs.get("requested_revision", "") + " " + vcs.get("commit_id", "")[:8]
print("cmip7-cmor-common", v, "ok" if ok else "OLDER THAN " + sys.argv[1] + ": rerun install", "from", src)
' "$COMMON_MIN" 2>/dev/null || echo "cmip7-cmor-common not installed: rerun install"
    "$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" python -c \
        'from importlib.metadata import version; print("pycdo", version("pycdo"))' 2>/dev/null || echo "pycdo not installed: rerun install"
    "$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" python -c \
        'from importlib.metadata import version; print("earthkit-geo", version("earthkit-geo"))' 2>/dev/null || echo "earthkit-geo not installed (optional, remap_method earthkit)"
    "$PIXI_HOME/bin/cdo" -V 2>&1 | sed -n 1p || echo "cdo not installed: rerun install"
    python3 - "$METADATA" <<'EOF'
import hashlib, json, sys
p = sys.argv[1]
h = json.load(open(p))["Header"]
print("metadata", h["dreq content version"], h["no. of variables"], "variables, api", h["dreq api version"])
print("sha256", hashlib.sha256(open(p, "rb").read()).hexdigest())
EOF
    # Content pycmor picks up when paths are not set explicitly (set them).
    cache=${XDG_CACHE_HOME:-$HOME/.cache}/pycmor
    echo "pycmor cache $cache:"
    ls -ld --time-style=+%F "$cache"/*/* 2>/dev/null | awk '{print "  " $6, $7}' || true
}

case ${1:-} in
    plan|install|check) "$1" ;;
    *) sed -n '2,4p' "$0"; exit 2 ;;
esac
