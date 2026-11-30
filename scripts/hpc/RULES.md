# Project rules for pycmor on MN5

These come after the shared rules (`hpc rules`) and win over them for this project.

## Running scripts

- Run scripts directly as simple bash commands (`hpc run 'bash ecearth4/<script>.sh ...'`, in the
  background with `nohup` and a log file when it takes long), not as `sbatch` jobs
  (`hpc submit`), unless the user asks for a batch job.
- Check progress with the log file (`tail`, `grep` for the first real error) and `pgrep`.
- Login-node limits still apply: if a run is killed for CPU time, tell the user and propose
  `hpc submit -q interactive` or a batch job; do not switch on your own.
