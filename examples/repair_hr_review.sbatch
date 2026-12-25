#!/bin/bash
#SBATCH --job-name=repair-hr-review
#SBATCH --partition=compute
#SBATCH --account=ab0246
#SBATCH --nodes=1
#SBATCH --exclusive
#SBATCH --time=08:00:00
#SBATCH --mail-type=FAIL,TIME_LIMIT
#SBATCH --output=repair_hr_review_%A_%a.log
# Run repair_hr_review.py over published years, ten years per array task.
#
#   sbatch --array=0-<n> --mail-user=<you> \
#     --export=ALL,CODE=<campaign>/code,PYENV=<campaign_root>/envs/awiesm3-veg-hr-cmip7-1,\
#MEMBER=<.../AWI-ESM3-4-2-veg-HR/<experiment>/r1i1p1f1>,RUN_ROOT=<run_root of the campaign>,FIRST=<first year>,LAST=<last year> \
#     <campaign>/code/examples/repair_hr_review.sbatch
#
# Task i takes FIRST+10*i .. FIRST+10*i+9 (at most LAST); task 0 also takes the
# fx files, which belong to no year. Files that are right already are skipped,
# so a failed or timed-out task can be submitted again with the same index.
set -euo pipefail
: "${CODE:?}" "${PYENV:?}" "${MEMBER:?}" "${RUN_ROOT:?}" "${FIRST:?}" "${LAST:?}"
export PATH="$PYENV/bin:$PATH" OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
lo=$((FIRST + 10 * SLURM_ARRAY_TASK_ID))
hi=$((lo + 9 < LAST ? lo + 9 : LAST))
if [ "$lo" -gt "$LAST" ]; then
  echo "task $SLURM_ARRAY_TASK_ID: nothing to do ($lo > $LAST)"
  exit 0
fi
fx=()
if [ "$SLURM_ARRAY_TASK_ID" -eq 0 ]; then
  fx=(--with-fx)
fi
python "$CODE/examples/repair_hr_review.py" "$MEMBER" --run-root "$RUN_ROOT" "${fx[@]}" \
  --years "$lo-$hi" --jobs "${JOBS:-16}" --apply
