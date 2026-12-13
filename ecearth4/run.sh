#!/usr/bin/env bash
# Render <case>.yaml.in and run pycmor on it (cases: ecearth4/*.yaml.in).
# Usage: run.sh plan|run <case> [<exp>]  (settings: ecearth4/settings.example)
# <exp> defaults to the case name before "_". Output to <root>/pycmor-out/<exp>,
# log to <root>/logs/<exp>; OUT_DIR and LOG_DIR override. The log holds the
# rendered config, pycmor's log and a summary of each output file.
# run on a compute or interactive node; env from env_mn5.sh.
# REMAP_METHOD (env var): conservative remap of the lpjg cases: pycdo (default, cdo remapcon via pycdo, the baseline),
# numpy (exact lat/lon-rectangle weights in numpy) or cdo_weights (weights of the cdo gencon command applied here,
# no pycdo) or earthkit (MIR grid-box-average through earthkit-geo, F<n> targets only; MIR_CACHE_PATH, default
# $WORK/cache/mir).
# ACTIVITY_ID, EXPERIMENT_ID, VARIANT_LABEL (env vars, default CMIP, historical, r1i1p1f1) and LEG (leg folder
# glob, default *) fill @ACTIVITY@, @EXPERIMENT@, @VARIANT@, @LEG@ (oifs_predictions).
# Rule options and PYCMOR_REMAP_DUMP (debug dump of the remap input): ecearth4/README.md, _remap_conservative_da.
set -euo pipefail

SRC=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
MODE=${1:-}
CASE=${2:-}
TEMPLATE=$SRC/ecearth4/$CASE.yaml.in
EXP=${3:-${CASE%%_*}}
# Settings: ecearth4/ecearth4.env (git-ignored), or the file in
# ECEARTH4_SETTINGS. Lines NAME=value; variables already set win.
SETTINGS=${ECEARTH4_SETTINGS:-$SRC/ecearth4/ecearth4.env}
if [ -f "$SETTINGS" ]; then
    # Lines NAME=value (shell quoting); a variable already set and not empty wins. No export -p round trip:
    # it fails on readonly variables (TMOUT) and lets an empty exported variable hide the file's value.
    while IFS= read -r _line || [ -n "$_line" ]; do
        [[ $_line =~ ^[A-Za-z_][A-Za-z0-9_]*= ]] || continue
        _name=${_line%%=*}
        [ -n "${!_name:-}" ] || eval "export $_line"
    done < "$SETTINGS"
fi
WORK=${PYCMOR_WORK:?set PYCMOR_WORK in $SETTINGS}
ROOT=${ECE4_SAMPLES_ROOT:?set ECE4_SAMPLES_ROOT in $SETTINGS}
SAMPLES=${ECE4_SAMPLES_DIR:-$ROOT/samples}
# Full experiment inputs (cases using @SOURCE@): <root>/<exp>/source.
# Falls back to <samples>/<exp>/... (ecearth4-output-samples layout) when absent under <root>.
SOURCE=${SOURCE_DIR:-$ROOT/$EXP/source}
[ -z "${SOURCE_DIR:-}" ] && [ ! -d "$SOURCE" ] && [ -d "$SAMPLES/$EXP/source" ] && SOURCE=$SAMPLES/$EXP/source
# Run output in the EC-Earth4 layout (cases using @OUTPUT@): <root>/<exp>/output.
OUTPUT=${EXP_OUTPUT:-$ROOT/$EXP/output}
[ -z "${EXP_OUTPUT:-}" ] && [ ! -d "$OUTPUT" ] && [ -d "$SAMPLES/$EXP/output" ] && OUTPUT=$SAMPLES/$EXP/output
# NEMO domain file (cases using @NEMO_DOMAIN@): <samples>/<exp>/domain_cfg.nc unless NEMO_DOMAIN is set.
NEMO_DOMAIN=${NEMO_DOMAIN:-$SAMPLES/$EXP/domain_cfg.nc}
DREQ_VERSION=${DREQ_VERSION:-v1.2.2.6}
METADATA=$WORK/cmip7_metadata/$DREQ_VERSION/metadata.json
# cdo for remap_conservative (remap_method pycdo; env_mn5.sh install).
export PATH=$WORK/pixi-global/bin:$PATH
# MIR matrix cache of remap_method earthkit (never the shared /tmp/cache).
export MIR_CACHE_PATH=${MIR_CACHE_PATH:-$WORK/cache/mir}
# Only earthkit uses the MIR cache; plan mode and a shared read-only $WORK must not need it.
if [ "${REMAP_METHOD:-pycdo}" = earthkit ] && [ "$MODE" = run ]; then mkdir -p "$MIR_CACHE_PATH"; fi
TS=$(date +%Y%m%d_%H%M%S)
OUT=${OUT_DIR:-$ROOT/pycmor-out/$EXP}
LOGS=${LOG_DIR:-$ROOT/logs/$EXP}
# Rendered configs: per user when PYCMOR_WORK is shared (read-only).
TMP=${RUN_DIR:-$WORK/runs}/tmp_$TS
PIXI=${PIXI:-$WORK/bin/pixi}
# Locked env only (no ~/.local); caches as env_mn5.sh.
export PYTHONNOUSERSITE=1
# Prefect: own database per run (a shared ~/.prefect made by another Prefect version stops its server),
# no telemetry (compute nodes are offline). Rules are Prefect tasks, so Prefect cannot be switched off fully.
export PREFECT_HOME=$TMP/.prefect PREFECT_SERVER_ANALYTICS_ENABLED=false
export PIXI_CACHE_DIR=$WORK/cache/pixi RATTLER_CACHE_DIR=$WORK/cache/rattler

render() {
    sed -e "s|@SRC@|$SRC|g" -e "s|@METADATA@|$METADATA|g" \
        -e "s|@SAMPLES@|$SAMPLES|g" -e "s|@ROOT@|$ROOT|g" -e "s|@SOURCE@|$SOURCE|g" -e "s|@OUT@|$OUT|g" \
        -e "s|@REMAP_METHOD@|${REMAP_METHOD:-pycdo}|g"  -e "s|@EXP@|$EXP|g" -e "s|@OUTPUT@|$OUTPUT|g" \
        -e "s|@NEMO_DOMAIN_DIR@|$(dirname "${NEMO_DOMAIN:-.}")|g" -e "s|@NEMO_DOMAIN_NAME@|$(basename "${NEMO_DOMAIN:-.}")|g" \
        -e "s|@NEMO_DOMAIN@|$NEMO_DOMAIN|g" -e "s|@ACTIVITY@|${ACTIVITY_ID:-CMIP}|g" \
        -e "s|@EXPERIMENT@|${EXPERIMENT_ID:-historical}|g" -e "s|@VARIANT@|${VARIANT_LABEL:-r1i1p1f1}|g" \
        -e "s|@LEG@|${LEG:-*}|g" "$TEMPLATE"
}

if [ ! -d "$SAMPLES" ]; then
    echo "samples dir not found: '$SAMPLES' (check ECE4_SAMPLES_ROOT in $SETTINGS)" >&2
    exit 2
fi
if [ -z "$CASE" ] || [ ! -f "$TEMPLATE" ] || { [ "$MODE" != plan ] && [ "$MODE" != run ]; }; then
    sed -n '2,4p' "$0"
    ls "$SRC"/ecearth4/*.yaml.in 2>/dev/null | sed 's|.*/||; s|\.yaml\.in$||; s|^|  case: |'
    exit 2
fi

if grep -q '@NEMO_DOMAIN' "$TEMPLATE" && [ ! -f "$NEMO_DOMAIN" ]; then
    echo "NEMO domain file not found: '$NEMO_DOMAIN' (set NEMO_DOMAIN in $SETTINGS)" >&2
    exit 2
fi

if grep -q '@OUTPUT@' "$TEMPLATE" && [ ! -d "$OUTPUT" ]; then
    echo "run output not found: '$OUTPUT' (experiment '$EXP': pass it as the 3rd argument, or set EXP_OUTPUT in $SETTINGS)" >&2
    exit 2
fi

case $MODE in
    plan) echo "# settings $SETTINGS"; echo "# exp  $EXP"; echo "# source $SOURCE"; echo "# output $OUTPUT"; echo "# domain ${NEMO_DOMAIN:-none}"; echo "# out  $OUT"; echo "# log  $LOGS/${CASE}_$TS.log"; render ;;
    run)
        mkdir -p "$OUT" "$LOGS" "$TMP"
        CFG=$TMP/${CASE}.yaml
        LOG=$LOGS/${CASE}_$TS.log
        render > "$CFG"
        # pycmor writes ./logs/pycmor-process_*.log: run in TMP, collect after.
        (cd "$TMP" && "$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" \
            pycmor process "$CFG") || rc=$?
        NEW=$(find "$OUT" -name '*.nc' -newer "$CFG" | sort)
        {
            echo "##### case $CASE  pycmor $(git -C "$SRC" rev-parse --short HEAD)  rc ${rc:-0}"
            echo "##### config"
            cat "$CFG"
            echo "##### pycmor"
            cat "$TMP"/logs/pycmor-process_*.log 2>/dev/null
            echo "##### outputs"
            [ -n "$NEW" ] && "$PIXI" run --frozen --manifest-path "$SRC/pyproject.toml" \
                python "$SRC/ecearth4/nc_summary.py" $NEW
        } > "$LOG"
        rm -rf "$TMP"
        echo "log  $LOG"
        echo "$NEW"
        exit "${rc:-0}"
        ;;
esac
