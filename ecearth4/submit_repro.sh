#!/usr/bin/env bash
# Reproducibility test cases on one experiment: hpc submit ecearth4/submit_repro.sh [<exp>]
# Runs oifs_repro and nemo_repro (run.sh run), exp defaults to abx4. Output and logs as run.sh.
#SBATCH --job-name=pycmor_repro
#SBATCH --time=01:00:00
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=4
#SBATCH --output=logs/%x_%j.out
#SBATCH --error=logs/%x_%j.err
set -uo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
EXP=${1:-abx4}
rc=0
for case in oifs_repro nemo_repro; do
    bash "$HERE/run.sh" run "$case" "$EXP" || { echo "FAILED $case rc=$?"; rc=1; }
done
exit $rc
