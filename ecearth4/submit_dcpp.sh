#!/usr/bin/env bash
# DCPP hindcast case: oifs_predictions on one leg of an ac9c-style forecast run (output/<leg>/oifs), as CMIP historical
# (dcppA-hindcast is not a CMIP7 experiment_id); the start date is in the variant label.
# Usage: hpc submit ecearth4/submit_dcpp.sh [<output dir> [<leg> [<variant>]]]
# Default: ac9c start 20201101 member fc00 leg 001 (r1i202011p1f1). Output and logs under <root>/{pycmor-out,logs}/ac9c-dcpp.
#SBATCH --job-name=pycmor_dcpp
#SBATCH --time=01:00:00
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=4
#SBATCH --output=logs/%x_%j.out
#SBATCH --error=logs/%x_%j.err
set -uo pipefail
HERE=${SLURM_SUBMIT_DIR:?run from the repo root with hpc submit}/ecearth4
export EXP_OUTPUT=${1:-/gpfs/scratch/bsc32/bsc183983/pycmor-data/samples/ac9c/20201101/fc00/output}
export LEG=${2:-001} VARIANT_LABEL=${3:-r1i202011p1f1}
W=${PYCMOR_WORK:-/gpfs/projects/bsc32/$USER/work/pycmor}
export OUT_DIR=$W/pycmor-out/ac9c-dcpp LOG_DIR=$W/logs/ac9c-dcpp
bash "$HERE/run.sh" run oifs_predictions ac9c
