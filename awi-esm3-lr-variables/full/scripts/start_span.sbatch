#!/bin/bash
#SBATCH --job-name=lr-cmor-plan
#SBATCH --partition=shared
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=4
#SBATCH --mem=12G
#SBATCH --time=08:00:00
# Audit, plan and gate a span of whole years of one LR experiment:
#
#   sbatch --account=ACCOUNT --output=LOG full/scripts/start_span.sbatch EXPERIMENT YYYY-YYYY CONFIG
#
# Planning a decade peaks near 6 GB (esm-hist 1850-1859, 2026-12-14). On the
# shared partition the memory request decides how many cores the job holds,
# and those count against the per-user core cap the conversion workers share,
# so keep this job small. The test, gate and conversion jobs it submits go to
# ESM_ACCOUNT (default: this job's account); their size comes from the config
# (memory for workers, planner_memory and planner_cpus for gate and report).
set -eu
EXPERIMENT=$1 YEARS=$2 CONFIG=$3
export ESM_ACCOUNT=${ESM_ACCOUNT:-$SLURM_JOB_ACCOUNT}
export OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 HDF5_USE_FILE_LOCKING=FALSE
# python and repo as load_config reads them: relative to the config file.
read -r PYTHON REPO < <(python3 -c '
import json, os, sys
c = json.load(open(sys.argv[1])); base = os.path.dirname(os.path.abspath(sys.argv[1]))
print(*(os.path.abspath(os.path.join(base, os.path.expanduser(os.path.expandvars(c[k])))) for k in ("python", "repo")))
' "$CONFIG")
export PYTHONPATH=$REPO/src:$REPO/awi-esm3-lr-variables/full/scripts
cd "$REPO/awi-esm3-lr-variables/full/scripts"
"$PYTHON" start_verified_leg.py "$EXPERIMENT" --years "$YEARS" --config "$CONFIG"
