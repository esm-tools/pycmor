# EC-Earth4 CMORization cases (MN5)

`run.sh plan|run <case> [<exp>]` renders `<case>.yaml.in` and runs `pycmor process` on it.
Cases: `nemo_core`, `oifs_predictions` (core variables), `nemo_repro`, `oifs_repro` (issue-332 repro, section 4),
`lpjg_carbon`, `lpjg_yearly` (LPJ-GUESS, section 1 step 7). Settings: `settings.example`
(copy it to `ecearth4/ecearth4.env`, which git ignores). Run `run.sh` on a compute or interactive node
(heavy work is killed on the login nodes).

## 0. Prepare the pixi env (once)

`env_mn5.sh` builds everything under `PYCMOR_WORK` (pixi, caches, DReq venv, `metadata.json`,
`cdo`); the pycmor env itself goes in `<checkout>/.pixi/envs/default`, from `pixi.lock`.

1. `cp ecearth4/settings.example ecearth4/ecearth4.env` (git-ignored) and
   set `PYCMOR_WORK` (a directory with room for the env and caches, not `$HOME`) and
   `ECE4_SAMPLES_ROOT` (the samples root, see section 1). The other entries are commented out;
   uncomment one only to override its default: `RUN_DIR`, `EXP_OUTPUT`, `NEMO_DOMAIN`.
2. Check what it will do: `ecearth4/env_mn5.sh plan`
3. Install on a login node with internet access (it downloads pixi, conda-forge packages,
   the submodules and the DReq API):
   `ecearth4/env_mn5.sh install`
   It installs the locked env (`pixi install --frozen`), pycdo, cdo, and exports
   the DReq `metadata.json` for `DREQ_VERSION` (default v1.2.2.6). It ends by running `check`.
4. Check any time, offline: `ecearth4/env_mn5.sh check`. Every module must say `ok`, and
   none `OUTSIDE ENV`. Rerun `install` if it reports a missing
   pycdo or cdo.

Compute nodes have no internet: install first, then run.

## 1. Run abxi (eORCA1, N128 atmosphere)

Sample data layout: `<ECE4_SAMPLES_ROOT>/samples/abxi/output/<leg>/{nemo,oifs}/abxi_*.nc`.

1. Prepare the env (section 0).
2. `ECE4_SAMPLES_ROOT` is set in `ecearth4.env`. Leave `NEMO_DOMAIN` commented out: `run.sh` uses
   `samples/abxi/domain_cfg.nc` (eORCA1), so the file must be there.
3. Check the paths: `ecearth4/run.sh plan nemo_core abxi`
4. Run the NEMO test: `ecearth4/run.sh run nemo_core abxi` (or submit it with `hpc submit`).
5. Run the OIFS test: `ecearth4/run.sh run oifs_predictions abxi` (same options; no domain file needed).
   The input is `*/oifs/abxi_atm_cmip6_{1m,1d}_*.nc` (reduced Gaussian, regridded to a regular
   256 x 512 grid by `reduced_to_regular`).
6. Check the remapping: `pixi run python ecearth4/check_remap.py abxi <ECE4_SAMPLES_ROOT>`
   (as in section 0, with `--frozen --manifest-path pyproject.toml`). It compares the monthly
   `tas`, `psl`, `pr` output with the source (grid latitudes, NaNs, global means, row means and the
   pattern against the nearest source cell) and exits 1 on a failure. It works for any reduced
   Gaussian source grid (TL linear or TCO octahedral). Same command for abx2 and abx3.
   `reduced_to_regular` is linear interpolation along each latitude row (periodic, no meridional
   interpolation, output longitudes = the longest row), so it needs no change for TCO grids. Two more
   checks, same arguments (`<exp> <ECE4_SAMPLES_ROOT>`), both exit 1 on a failure:
   - `ecearth4/check_interp.py`: analytic fields on the real source grid; the error must grow as the
     square of the wavenumber (second order) and a constant must be exact;
   - `ecearth4/check_cdo.py`: against `cdo setgridtype,regular` on `tas` (cdo on `PATH`, as
     `<PYCMOR_WORK>/pixi-global/bin`): same grid, differences below 1e-3 of the field sd. CDO reads the
     XIOS files as unstructured, so the script gives it a `gaussian_reduced` grid description built
     from the row counts.
   All three scripts pass for abxi, abx2 and abx3.
7. Run the LPJ-GUESS tests: `ecearth4/run.sh run lpjg_carbon abxi` and
   `ecearth4/run.sh run lpjg_yearly abxi` (same options). The input is
   `*/lpjg/<var>_{monthly,yearly}.out[.gz]` (`.out.gz` is read as is). The land points are put on the
   reduced Gaussian grid of the OIFS files (`*/oifs/*_1m_*.nc`, so the OIFS output must exist) and
   remapped conservatively to the regular F128 grid (method, options and results: section 5; default
   `cdo remapcon` via pycdo).
   - `lpjg_carbon` (monthly): `cLand`, `netAtmosLandCO2Flux`, `nbp` (land means, missing over
     ocean), `fco2antt`, `fco2nat` (grid-cell means, 0 over ocean).
   - `lpjg_yearly`: `vegFrac`, `treeFrac` (fractions of the grid cell, 0 over ocean).
   Both ran for abxi (1990, rc 0); the methods are compared in section 5.

Output: `<ECE4_SAMPLES_ROOT>/pycmor-out/abxi`, log: `<ECE4_SAMPLES_ROOT>/logs/abxi/`.

## 2. Run abx2 (ORCA2, TL63 atmosphere)

Same steps, with these differences:

- **Domain file**: `samples/abx2/domain_cfg.nc` (ORCA2), found automatically. Keep
  `NEMO_DOMAIN` commented out in `ecearth4.env`: it would override it.
- **Experiment name**: the file names must start with the experiment name, in the `nemo/` and
  the `oifs/` folders (`abx2_oce_1m_T_*.nc`, `abx2_atm_cmip6_1m_*.nc`), because the patterns in
  `nemo_core.yaml.in` and `oifs_predictions.yaml.in` use `@EXP@`. A mismatch gives
  `OSError: no files to open` (the abx2 OIFS files must be renamed from `abxi_atm_*` too).
- **OIFS grid**: TL63 is regridded to a regular 64 x 128 grid (N32, not 256 x 512).
  `oifs_predictions.yaml.in` still sets the abxi values (`grid_label` g114, "N128", `nominal_resolution`
  "100 km"), so these labels are also provisional. `g210` in the EMD (regular Gaussian,
  128 x 64) is the matching grid cell, but is not used yet.
- **Grid labels (provisional)**: the EMD has no ORCA2 grid, so `nemo_core.yaml.in` still sets
  the eORCA1 values (`grid_label` g147, g148 for `tauuo`, `nominal_resolution` "100 km", `grid`
  text "eORCA1 ... 360 x 331"). The abx2 files carry these labels in their attributes and in the
  output path. Treat the output as test data until an ORCA2 entry exists.
- **Queue**: `gp_debug` allows one job per user; another debug job blocks it.

Results (1990, rc 0), for abxi and abx2:
- `nemo_core`: `areacello`, `tos`, `thetao`, `tauuo`, `siconc` (monthly).
- `nemo_repro`, `oifs_repro` (issue-332 repro cases): see section 4 (ran for abx4 only).
- `oifs_predictions`: `tas` (daily `tavg`, `tmax`, `tmin`; monthly `tavg`, `tmaxavg`, `tminavg`), `pr`, `psl`
  (monthly). The reduced-to-regular remapping preserves the global means (checked on `tas`, `psl`, `pr`).

## 3. abx3 (TCO atmosphere)

Octahedral reduced Gaussian grid (TCO79): 28480 cells, 160 latitude rows of 20 to 336 points. The OIFS
test (`ecearth4/run.sh run oifs_predictions abx3`) regrids it to a regular 160 x 336 grid (the longitudes
follow the longest row, so not N80's 320).

- **Layout**: `samples/abx3/output/<leg>/{nemo,oifs}/abx3_*.nc` (`001`), with the OIFS files named
  `abx3_atm_cmip6_*.nc`, as for abx2.
- **Result** (1990, rc 0): the same 8 `oifs_predictions` files as abxi. `check_remap.py abx3` passes
  (latitudes at the Gaussian values, global means within 1.1e-4, pattern within 0.08 sd).
  `check_interp.py` and `check_cdo.py` pass too.
- **Labels (provisional)**: `oifs_predictions.yaml.in` has the abxi values (`g114`, "N128", "100 km"),
  which do not match this grid.

## 4. abx4 (reproducibility test: new XIOS templates and output-prediction.yml)

Cases `oifs_repro` and `nemo_repro` (issue 332), run with the new XIOS templates and `output-prediction.yml`.
Monthly `rsds`, `rsus`, `rlds`, `rlus` need the XIOS `_1m` file with the four radiation fields (change on
branch `nemo-daily-output` of the ecearth4 fork) and the preset `output-prediction.yml` (ecearth4
`scripts/runtime/templates/output/prediction/`) with `daily_sfc: true`.

- **Layout**: `samples/abx4/output/001/{nemo,oifs}/`, with `samples/abx4/domain_cfg.nc`. The files were
  renamed from `abxi_*` to `abx4_*` (the patterns use `@EXP@`).
- **Variables** (1990, monthly): `nemo_repro` `tos`, `sos`, `siconc`; `oifs_repro` `tas`, `psl`, `pr`, `tauu`,
  `tauv`, `hfss`, `hfls`, `rlds`, `rsds`, `rlus`, `rsus` (`_1m`), and `ua`, `va`, `ta` (200, 850 hPa),
  `hus` (300, 850 hPa) from `_pl_1m` via `extract_plevels`. `hfsso`/`hflso` are not in the CMIP7 data
  request and NEMO does not write them.
- **Run**: `ecearth4/run.sh plan oifs_repro abx4`, then `bash ecearth4/submit_repro.sh [abx4]` as a plain
  shell script on the login node (`scripts/hpc/RULES.md`: not `sbatch`). It runs both cases.
- **Result**: 18 monthly files (15 OIFS, 3 NEMO) in `<ECE4_SAMPLES_ROOT>/pycmor-out/abx4`.
- **Open points**: the plev axis keeps the name `plev19` with only 2 levels; the grid label `g114`/N128
  is provisional for the TCO grid; `pr` is in kg m-2 s-1.

## 5. Conservative remap methods (LPJ-GUESS cases)

Select with the env var `REMAP_METHOD` of `run.sh`, rendered into the `inherit` section
of the templates (`@REMAP_METHOD@`); a rule can override. Example:
`REMAP_METHOD=numpy bash ecearth4/run.sh run lpjg_carbon abxi`.

| `remap_method` | How | Needs |
|---|---|---|
| `pycdo` (default) | `cdo remapcon` through pycdo: the baseline | pycdo, cdo |
| `cdo_weights` | weights from the `cdo gencon` command, applied here (no pycdo); the weights mask comes from the rule and the cell placement, never from the data values: the placed land cells (LPJ-GUESS land variables), or the full grid when `remap_fill` is set; 2 sets per run (land and unmasked), cached per process; a missing value inside the mask raises an error (use `remap_fill`, or `pycdo`/`numpy`, which handle missing values per time step) | cdo, scipy |
| `numpy` | exact lat/lon-rectangle weights, no intermediate grid | scipy |
| `earthkit` | MIR `grid-box-average` through earthkit-geo; `F<n>` target and ECMWF `N<n>` source only (the source points are checked against MIR's, else ValueError); `remap_target_edges` does not apply | earthkit-geo |

xesmf (ESMF great-circle edges, weight row sums 0.976-1.017) and xcdat (supergrid; lost 1102 coastal `cLand`
cells) were tried and removed; `remap_apply: xesmf` was bit-identical to numpy.

Options (rule level):

| Option | Meaning |
|---|---|
| `remap_na_thres` | a target cell is masked when more than this fraction of its source area is missing (1.0 keeps any cell with some valid source area) |
| `remap_target_edges` | `gauss` or `midpoint` (cdo convention) target cell edges, numpy only (default `midpoint`) |
| `remap_min_overlap` | numpy only: links with a latitude overlap below it (radians, default `1e-9`) are dropped, as cdo does; 0 keeps all |
| `remap_fill` | value given to the missing source cells before the remap: the cells of the full grid outside the data (the ocean for LPJ-GUESS) and any NaN in the data. **Not set** (default): they are left out; a target cell gets the mean over its land part (per m² of land) and is missing over the ocean: land means (`-lnd`: cLand, nbp, netAtmosLandCO2Flux). **`0.0`**: they count as 0; a target cell gets the mean over its whole area (per m² of grid cell) and 0 over the ocean: grid-cell means (`-u`: fco2antt, fco2nat; vegFrac, treeFrac). Example: a target cell half land with land value 10 gets 10 without fill, 5 with `0.0`. A missing land value also becomes the fill value. With `cdo_weights`, a fill picks the unmasked weights, no fill the land weights |

Debug: `PYCMOR_REMAP_DUMP=<dir>` writes the exact source field handed to the remap (`<rule>.npz`), with the `valid` mask of `cdo_weights` (all True when there is none).

### Source coordinates snapped to the exact Gaussian grid

The LPJ-GUESS land points are placed on the TL255 grid read from an OIFS XIOS output file (`remap_source_grid`),
and the remap builds its cell edges from that file's `lat`/`lon`. Those latitudes are not exactly the N128
Gaussian latitudes (max 1.2e-4 deg near the pole, 49482 of 88838 cells off by more than 1e-6 deg; constant per
row, antisymmetric). Cell edges built from them gave sliver overlaps with
the exact F128 target rows (valid fractions 1e-6..4.5e-5) and made some coastal target cells valid only through
coordinate noise. With rule option `remap_snap_source: true` (default `false`; set in the LPJ-GUESS yamls for
the old float32 files) `_remap_source` snaps the source coordinates of every method to the exact grid
(Gauss-Legendre latitudes, longitudes j * 360 / count; only if the rows are within 1e-3 deg of them; the data cells
are matched with the file coordinates first). Each run logs the largest shift (abxi: 1.22e-4 deg in latitude,
3.66e-5 deg in longitude).

`reduced_to_regular` uses the same option: it then takes the output latitudes from the exact Gaussian grid under the
same condition (and logs `OIFS latitudes snapped to exact N<n> Gaussian: max shift ...`); it is set in
`oifs_predictions.yaml.in` and `oifs_repro.yaml.in`. The interpolation runs along rows only, so the values do not change;
only `lat` (and the bounds and areas derived from it later) does. On abx4 the 15 OIFS repro variables are
bit-identical, with `lat` moved by up to 1.22e-4 deg and `lat_bnds` by up to 1.9e-4 deg. Non-Gaussian rows keep the
file latitudes.
Files from the XIOS fix (prec=8) are already exact, so the option then shifts ~0.

The baseline was regenerated with the snapped coordinates (`baseline/cdo-remapcon-abxi-snapped`, the `pycdo` run);
the old one (`baseline/cdo-remapcon-abxi`, file coordinates) is kept. Against the new baseline on abxi (7 variables)
`cdo_weights` and `numpy` are bit-identical (fco2nat 7e-15 for `numpy`); `cLand` month 1 has 31697 valid cells
(33519 with the file coordinates: the 1822 cells lost were coastal slivers). Snapped against old baseline: max/sd
2.7e-3 (fco2nat), 7.6e-4 (fco2antt), 2.7e-4 (treeFrac), 1.5e-4 (vegFrac), and the land variables' masks differ.

### Accuracy against the cdo benchmark (file coordinates, before snapping)

abxi, 1990, N128 -> F128; the baseline is the earlier cdo `remapcon` run (`pycdo`), compared with
`check_remapcon.py` (pass = max difference 1e-3 of the field sd and mean 1e-6 relative). Max difference / sd:
full-grid variables = `fco2antt`, `fco2nat`, `treeFrac`, `vegFrac`; land variables = `cLand`, `nbp`,
`netAtmosLandCO2Flux`. `cLand` month 1 has 33519 valid cells in the baseline.

| Method | Variables passing (of 7) | `cLand` valid cells only in method / only in baseline | Max diff / sd, full-grid \| land | Comment |
|---|---|---|---|---|
| `pycdo` | 7/7 | 0 / 0 | 0 \| 0 | exact (the benchmark itself; identical after the env relock) |
| `cdo_weights` final (per-variable mask) | 7/7 | 0 / 0 | 0 \| 0 | bit-identical |
| `numpy` final (sliver rule `remap_min_overlap`) | 7/7 | 0 / 0 | 6e-11..5e-10 \| 8.4e-6 | max relative difference on common cells 3.6e-6 `cLand`, 1.5e-5 `nbp`/`netAtmosLandCO2Flux` |

History: the first `cdo_weights` (weights from an all-valid field) left 4 `cLand` coastal cells valid only in the
baseline, and the first `numpy` 40 and 4 cells: cdo drops sliver links (latitude overlap below about
5.7e-8 deg = 1e-9 rad) and builds its weights per source mask; the final versions reproduce both. The remaining
`numpy` difference (<= 1.5e-5 relative) comes from sliver link weights (suspected: cdo clips great-circle
edges; not tested).

Weights and fields against cdo's own weights (local, N128 -> F128, `compare_remap_methods.py`):

| Method | Result |
|---|---|
| `cdo_weights`, `numpy` | same link set as cdo (200192 links), max weight difference 5e-12, field differences 1e-11 or smaller, identical valid cells |

### Performance

Measured on abxi (N128 -> F128) on the MN5 login node, one worker with 4 threads, 3 rounds of the three
methods run one after another; values are the mean of the 3 rounds. `remap_conservative` logs one line per
variable: `remap <var> <method>: <n> slices, <s> s, peak allocated <MiB>, max RSS process <MiB>, child <MiB>`.

Remap step per variable, seconds (min-max where it varied):

| Variable | `pycdo` | `cdo_weights` | `numpy` |
|---|---|---|---|
| cLand | 2.43 (1.41-3.32) | 1.57 (1.45-1.72), builds the land weights | 0.13, builds the weights |
| nbp | 1.39 | 0.02 (cached) | 0.03 |
| netAtmosLandCO2Flux | 1.39 | 0.02 (cached) | 0.03 |
| fco2antt | 1.43 | 1.61 (1.49-1.82), builds the unmasked weights | 0.03 |
| fco2nat | 1.45 | 0.03 (cached) | 0.02 |
| vegFrac (yearly) | 1.46 | 1.47, builds the unmasked weights | 0.13, builds the weights |
| treeFrac (yearly) | 1.40 | 0.01 (cached) | 0.01 |
| **total per round** | **10.9** | **4.7** | **0.38** |

`pycdo` pays about 1.4 s for every variable (cdo started, weights rebuilt); `cdo_weights` about 1.5 s per weight
set (3 per run), then 0.01-0.03 s per variable; `numpy` 0.13 s for its weights.

`earthkit` (not part of the tables above): same result as `numpy` to round-off. On abxi with the snapped source
coordinates it equals the snapped baseline like `numpy` (bit-identical, fco2nat 7e-15; same missing cells), with a
remap time of 4.0 s per run (lpjg_carbon and lpjg_yearly).

Why `earthkit` makes several MIR calls: MIR `grid-box-average` computes, for every target cell, the area-weighted
sum of the source values it overlaps divided by the total overlap area. It has no notion of missing values: one NaN
in a source cell makes every target cell it touches NaN (that would lose 1032 coastal cells on abxi), and a gap filled with 0 would
pull the mean down. The wanted result is the mean over the valid source cells only (what `cdo remapcon` does). It
comes from two linear regrids with the same weights w:

- `num = regrid(v with gaps set to 0) = sum(w*v over valid cells) / sum(w over all cells)`
- `cov = regrid(valid as 0/1) = sum(w over valid cells) / sum(w over all cells)`
- `mean = num / cov` (the common denominator cancels)

Example: 3 source cells with weights 0.5, 0.3, 0.2 and values 10, 20, NaN: `num = (0.5*10 + 0.3*20 + 0) / 1 = 11`,
`cov = 0.8`, `mean = 11 / 0.8 = 13.75` (= (5 + 6) / 0.8, the mean over the two valid cells).

`cov` is also the fraction of the target cell covered by valid source cells; the mask step uses it with
`remap_na_thres` to set target cells with too little valid coverage (slivers) to missing, like `numpy`.

`cov` depends only on the valid mask, not on the values. The mask and `cov` are therefore taken from the first slice
and used for all slices, which must share that mask (e.g. the land mask of LPJ-GUESS over all months); a slice with
other missing-value cells raises a `ValueError` (like `cdo_weights`; use `pycdo`, `numpy` or `remap_fill` for data
whose mask changes). Calls: 1 per slice without gaps; with gaps 1 per slice (`num`) plus 1 for `cov` in total (12
monthly slices = 13 calls). Cost: the first call about 0.6 s (matrix, cached on disk in `MIR_CACHE_PATH`), then about
8 ms per call.

Wall time per case, seconds (first to last log timestamp; the 3 rounds in brackets). It is dominated by pycmor
itself and varies with the login-node load, so it does not separate the methods reliably:

| Method | `lpjg_carbon` (5 variables, 12 months) | `lpjg_yearly` (2 variables) |
|---|---|---|
| `pycdo` | 27.6 (36.6, 21.6, 24.6) | 15.3 (14.8, 16.2, 14.8) |
| `cdo_weights` | 19.0 (16.9, 21.8, 18.5) | 12.6 (12.2, 12.1, 13.5) |
| `numpy` | 19.4 (13.5, 13.8, 31.0) | 13.0 (10.7, 11.5, 16.7) |

Memory:

| | `pycdo` | `cdo_weights` | `numpy` |
|---|---|---|---|
| peak allocated in the remap step (mean / max, `tracemalloc`) | 29 / 37 MiB | 28 / 46 MiB | 26 / 45 MiB |
| peak RSS of the pycmor process | 2.74 GB | 2.74 GB | 2.74 GB |
| largest child process RSS | 514 MiB | 476 MiB | 352 MiB |

The process RSS is pycmor, Dask and Prefect, the same for all methods. The child RSS is the largest child process
so far, Prefect's server included (hence 352 MiB for `numpy`, which starts no cdo): an upper bound, not cdo alone.
These values were measured when the cases still ran with Prefect; the cases now run without it (`pipeline_workflow_orchestrator: native`).

Local micro-benchmarks (N128 -> F128):

| Item | Time |
|---|---|
| numpy weights build (one set) | 0.10 s |
| cdo `gencon` | about 1.0 s first call, 1 ms cached |
| numpy apply | under 10 ms per slice |
| pycdo | about 1.0 s per field |

Weight sets: `lpjg_carbon` computes 2 sets with `cdo_weights` (1 masked land set shared by `cLand`, `nbp`,
`netAtmosLandCO2Flux`; 1 unmasked set shared by `fco2antt`, `fco2nat`); `lpjg_yearly` 1 unmasked set (separate
process, no sharing).

**Bounds**: the raw OIFS XIOS files carry `bounds_lat`/`bounds_lon` (float32) that agree with
`_reduced_gaussian_bounds` to float32 rounding. The regular-grid output `lat_bnds`/`lon_bnds` are midpoint
edges, equal to cdo's within float32.

## 6. Environment for the remap methods (MN5)

- pycdo and cdo (pixi global, `env_mn5.sh install`) for the default; scipy for numpy and cdo_weights.
- earthkit-geo (`earthkit-geo==1.2.0`, MIR backend) for `earthkit`: `env_mn5.sh install` pip-installs it into the pixi
  env (optional step: dry run, install, `pip check`; a failure does not break the env). MIR caches its matrices in
  `MIR_CACHE_PATH`; `run.sh` sets `$WORK/cache/mir` (the MIR default `/tmp/cache` is shared between users).
- The MN5 `pixi.lock` was relocked on MN5 only; the committed/local `pixi.lock` is stale and unchanged.

## 7. Tools

- `ecearth4/check_remapcon.py <baseline_dir> <new_dir>`: matches `*.nc` by variable_id and period; per
  variable prints max and rms difference over the field sd and the relative area-weighted global mean
  difference; exit 1 on failure or an unmatched baseline file.
- `ecearth4/compare_remap_methods.py`: local script comparing the weights and fields of the three methods with
  cdo's weights (needs the `cdo gencon` weights file and the N128 grid npz, see its header).
- `bash ecearth4/submit_lpjg.sh <exp> <out_dir> <log_dir>`: runs `lpjg_carbon` and `lpjg_yearly` (with
  `REMAP_METHOD`) into a separate output dir, to compare with an earlier run. Plain bash command.
