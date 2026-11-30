#!/usr/bin/env bash
# Runs the LPJ-GUESS cases (lpjg_carbon, lpjg_yearly) into a separate output dir, e.g. to compare
# the xESMF remap with an earlier run: hpc submit ecearth4/submit_lpjg.sh <exp> <out_dir> <log_dir>
#SBATCH --job-name=pycmor_lpjg
#SBATCH --time=01:00:00
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=4
#SBATCH --output=logs/%x_%j.out
#SBATCH --error=logs/%x_%j.err
set -uo pipefail
[ $# -ge 3 ] || { echo "usage: submit_lpjg.sh <exp> <out_dir> <log_dir>" >&2; exit 2; }
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
EXP=$1
export OUT_DIR=$2 LOG_DIR=$3
rc=0
for case in lpjg_carbon lpjg_yearly; do
    bash "$HERE/run.sh" run "$case" "$EXP" || { echo "FAILED $case rc=$?"; rc=1; }
done
exit $rc
