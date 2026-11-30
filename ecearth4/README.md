# EC-Earth4 CMORization cases (MN5)

`run.sh plan|run <case> [<exp>]` renders `<case>.yaml.in` and runs `pycmor process` on it.
Cases: `nemo_core`, `oifs_core` (core variables), `nemo_repro`, `oifs_repro` (issue-332 repro, section 4),
`lpjg_carbon`, `lpjg_yearly` (LPJ-GUESS, section 1 step 7). Settings: `settings.example`
(copy it to `ecearth4/ecearth4.env`, which git ignores). Run `run.sh` on a compute or interactive node
(heavy work is killed on the login nodes).

## 0. Prepare the pixi env (once)

`env_mn5.sh` builds everything under `PYCMOR_WORK` (pixi, caches, DReq venv, `metadata.json`,
`cdo`); the pycmor env itself goes in `<checkout>/.pixi/envs/default`, from `pixi.lock`.

1. `cp ecearth4/settings.example ecearth4/ecearth4.env` (git-ignored) and
   set `PYCMOR_WORK` (a directory with room for the env and caches, not `$HOME`) and
   `ECE4_SAMPLES_ROOT` (the samples root, see section 1). The other entries are commented out;
   uncomment one only to override its default: `CMIP7_CMOR_COMMON` (local cmip7-cmor-common
   checkout, 0.3.0 or later), `RUN_DIR`, `EXP_OUTPUT`, `NEMO_DOMAIN`.
2. Check what it will do: `ecearth4/env_mn5.sh plan`
3. Install on a login node with internet access (it downloads pixi, conda-forge packages,
   the submodules and the DReq API):
   `ecearth4/env_mn5.sh install`
   It installs the locked env (`pixi install --frozen`), cmip7-cmor-common, pycdo, cdo, and exports
   the DReq `metadata.json` for `DREQ_VERSION` (default v1.2.2.4). It ends by running `check`.
4. Check any time, offline: `ecearth4/env_mn5.sh check`. Every module must say `ok`, and
   none `OUTSIDE ENV`. Rerun `install` if it reports an older cmip7-cmor-common or a missing
   pycdo or cdo.

Compute nodes have no internet: install first, then run.

## 1. Run abxi (eORCA1, N128 atmosphere)

Sample data layout: `<ECE4_SAMPLES_ROOT>/samples/abxi/output/<leg>/{nemo,oifs}/abxi_*.nc`.

1. Prepare the env (section 0).
2. `ECE4_SAMPLES_ROOT` is set in `ecearth4.env`. Leave `NEMO_DOMAIN` commented out: `run.sh` uses
   `samples/abxi/domain_cfg.nc` (eORCA1), so the file must be there.
3. Check the paths: `ecearth4/run.sh plan nemo_core abxi`
4. Run the NEMO test: `ecearth4/run.sh run nemo_core abxi` (or submit it with `hpc submit`).
5. Run the OIFS test: `ecearth4/run.sh run oifs_core abxi` (same options; no domain file needed).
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
  `nemo_core.yaml.in` and `oifs_core.yaml.in` use `@EXP@`. A mismatch gives
  `OSError: no files to open` (the abx2 OIFS files must be renamed from `abxi_atm_*` too).
- **OIFS grid**: TL63 is regridded to a regular 64 x 128 grid (N32, not 256 x 512).
  `oifs_core.yaml.in` still sets the abxi values (`grid_label` g114, "N128", `nominal_resolution`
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
- `oifs_core`: `tas` (daily `tavg`, `tmax`, `tmin`; monthly `tavg`, `tmaxavg`, `tminavg`), `pr`, `psl`
  (monthly). The reduced-to-regular remapping preserves the global means (checked on `tas`, `psl`, `pr`).

## 3. abx3 (TCO atmosphere)

Octahedral reduced Gaussian grid (TCO79): 28480 cells, 160 latitude rows of 20 to 336 points. The OIFS
test (`ecearth4/run.sh run oifs_core abx3`) regrids it to a regular 160 x 336 grid (the longitudes
follow the longest row, so not N80's 320).

- **Layout**: `samples/abx3/output/<leg>/{nemo,oifs}/abx3_*.nc` (`001`), with the OIFS files named
  `abx3_atm_cmip6_*.nc`, as for abx2.
- **Result** (1990, rc 0): the same 8 `oifs_core` files as abxi. `check_remap.py abx3` passes
  (latitudes at the Gaussian values, global means within 1.1e-4, pattern within 0.08 sd).
  `check_interp.py` and `check_cdo.py` pass too.
- **Labels (provisional)**: `oifs_core.yaml.in` has the abxi values (`g114`, "N128", "100 km"),
  which do not match this grid.

## 4. abx4 (reproducibility test: new XIOS templates and output-prediction.yml)

Cases `oifs_repro` and `nemo_repro` (issue 332), run with the new XIOS templates and `output-prediction.yml`.
Monthly `rsds`, `rsus`, `rlds`, `rlus` need the XIOS `_1m` file with the four radiation fields (change on
branch `nemo-daily-output` of the ecearth4 fork) and the preset `output_cfg/output-prediction.yml` with
`daily_sfc: true`.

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

Select with the env var `REMAP_METHOD` (and `REMAP_APPLY`) of `run.sh`, rendered into the `inherit` section
of the templates (`@REMAP_METHOD@`, `@REMAP_APPLY@`); a rule can override. Example:
`REMAP_METHOD=numpy bash ecearth4/run.sh run lpjg_carbon abxi`.

| `remap_method` | How | Needs |
|---|---|---|
| `pycdo` (default) | `cdo remapcon` through pycdo: the baseline | pycdo, cdo |
| `cdo_weights` | weights from the `cdo gencon` command, applied here (no pycdo) | cdo, scipy (+ xesmf for `remap_apply: xesmf`) |
| `numpy` | exact lat/lon-rectangle weights, no intermediate grid | scipy |
| `xcdat` | xCDAT regrid2 through an exact rectilinear supergrid (256 x 28429) | xcdat |
| `xesmf` | ESMF mesh weights | xesmf, esmf (nompi), esmpy |

Options (rule level):

| Option | Meaning |
|---|---|
| `remap_na_thres` | a target cell is masked when more than this fraction of its source area is missing (1.0 keeps any cell with some valid source area) |
| `remap_target_edges` | `gauss` or `midpoint` (cdo convention) target cell edges; default `gauss` for xesmf, `midpoint` for xcdat and numpy; not used by pycdo and cdo_weights |
| `remap_min_overlap` | numpy only: links with a latitude overlap below it (radians, default `1e-9`) are dropped, as cdo does; 0 keeps all |
| `remap_apply` | cdo_weights only: `numpy` (default) or `xesmf` |
| `remap_weights_mask` | cdo_weights only: `data` (default) builds the weights per variable mask, one set per distinct valid mask plus one unmasked set shared by all-valid variables, cached per process (max 8 masked sets); `none` uses one unmasked set |
| `remap_weights_file` | cdo_weights, only with mask `none`: npz of the weights, reused when it exists |
| `remap_fill` | value (float) for the cells of the full source grid that the data does not contain, and for any NaN already in the data; default: missing, so they do not count in the remap (0.0 gives grid-cell means with 0 over the ocean, as for fco2antt, fco2nat, vegFrac, treeFrac) |

Debug: `PYCMOR_REMAP_DUMP=<dir>` writes the exact source field handed to the remap (`<rule>.npz`).

### Accuracy against the cdo benchmark

abxi, 1990, N128 -> F128; the baseline is the earlier cdo `remapcon` run (`pycdo`), compared with
`check_remapcon.py` (pass = max difference 1e-3 of the field sd and mean 1e-6 relative). Max difference / sd:
full-grid variables = `fco2antt`, `fco2nat`, `treeFrac`, `vegFrac`; land variables = `cLand`, `nbp`,
`netAtmosLandCO2Flux`. `cLand` month 1 has 33519 valid cells in the baseline.

| Method | Variables passing (of 7) | `cLand` valid cells only in method / only in baseline | Max diff / sd, full-grid \| land | Comment |
|---|---|---|---|---|
| `pycdo` | 7/7 | 0 / 0 | 0 \| 0 | exact (the benchmark itself; identical after the env relock) |
| `cdo_weights` final (per-variable mask, numpy or xesmf apply) | 7/7 | 0 / 0 | 0 \| 0 | bit-identical |
| `numpy` final (sliver rule `remap_min_overlap`) | 7/7 | 0 / 0 | 6e-11..5e-10 \| 8.4e-6 | max relative difference on common cells 3.6e-6 `cLand`, 1.5e-5 `nbp`/`netAtmosLandCO2Flux` |
| `xcdat` | 3/7 (`fco2nat` fails) | 0 / 1102 | `fco2antt` 5.4e-4, `fco2nat` 2.7e-3, `treeFrac` 2.7e-4, `vegFrac` 1.5e-4 \| land variables | masks differ |
| `xesmf` | 0/7 | 1234 / 262 | `fco2antt` 1.0e-2, `fco2nat` 1.5e-2, `treeFrac` 4.2e-3, `vegFrac` 8.8e-3 \| land variables | masks differ (mean rel up to 2.1e-5) |

History: the first `cdo_weights` (weights from an all-valid field) left 4 `cLand` coastal cells valid only in the
baseline, and the first `numpy` 40 and 4 cells: cdo drops sliver links (latitude overlap below about
5.7e-8 deg = 1e-9 rad) and builds its weights per source mask; the final versions reproduce both. The remaining
`numpy` difference (<= 1.5e-5 relative) comes from sliver link weights (suspected: cdo clips great-circle
edges; not tested).

Weights and fields against cdo's own weights (local, N128 -> F128, `compare_remap_methods.py`):

| Method | Result |
|---|---|
| `cdo_weights`, `numpy` | same link set as cdo (200192 links), max weight difference 5e-12, field differences 1e-11 or smaller, identical valid cells |
| `xcdat` | field differences 1e-4..7e-4, valid-cell counts identical in the synthetic masks |
| `xesmf` | 528952 links (gauss edges) / 536344 (midpoint edges) against 200192, row sums 0.976-1.017 against cdo's exact 1, max weight difference 1.9e-2..2.4e-2, field differences 1e-2..8e-1 |

### Performance

Measured on the MN5 login node, one worker with 4 threads; runs were sequential at different times of day, so
differences of a few seconds are noise. No peak-memory measurement exists. Wall time per case in seconds (first
to last log timestamp):

| Method | `lpjg_carbon` (5 variables, 12 months) | `lpjg_yearly` (2 variables) |
|---|---|---|
| `pycdo` | 21-28 (new env 21) | 15-16 (new env 15) |
| `xesmf` | 26-33 | 19-20 |
| `xcdat` | 116 | 16 |
| `numpy` | 25 (first version 17) | 13 (first version 12) |
| `cdo_weights` | 19 (first version 17) | 14 (first version 15) |
| `cdo_weights` with `remap_apply: xesmf` | 36 | 13 |

Local micro-benchmarks (N128 -> F128):

| Item | Time |
|---|---|
| numpy weights build (one set) | 0.10 s |
| cdo `gencon` | about 1.0 s first call, 1 ms cached |
| numpy apply | under 10 ms per slice |
| xesmf apply | 0.06 s per slice |
| xesmf ESMF mesh build | 0.54 s (about 120 s with the earlier shapely code) |
| pycdo | about 1.0 s per field |
| xcdat | about 2 s per time step, about 1 GB peak memory (measured on 2 steps) |

The xcdat figure matches its 116 s for 5 variables x 12 months, so the xcdat time is the method, not load. The
remap step itself is not timed in the logs (only `save_dataset ... done in 0s`).

Weight sets: `lpjg_carbon` computes 2 sets with `cdo_weights` (1 masked land set shared by `cLand`, `nbp`,
`netAtmosLandCO2Flux`; 1 unmasked set shared by `fco2antt`, `fco2nat`); `lpjg_yearly` 1 unmasked set (separate
process, no sharing).

**Bounds**: the raw OIFS XIOS files carry `bounds_lat`/`bounds_lon` (float32) that agree with
`_reduced_gaussian_bounds` to float32 rounding. The regular-grid output `lat_bnds`/`lon_bnds` are midpoint
edges, equal to cdo's within float32.

## 6. Environment for the remap methods (MN5)

- pycdo and cdo (pixi global, `env_mn5.sh install`) for the default; scipy for numpy and cdo_weights;
  xesmf, esmf (nompi) and esmpy for xesmf. `pyproject.toml` carries these.
- xcdat 0.11.5 is conda-forge only and needs `cftime <1.6.6` (a conda cftime 1.6.6 py311 build broke the
  imports); `python-dateutil <3` is pinned because the solve picked 4.0.0, which conflicts with prefect.
- The MN5 `pixi.lock` was relocked on MN5 only; the committed/local `pixi.lock` is stale and unchanged.
  Backups on MN5: `pixi.lock.before_xesmf`, `before_xcdat`, `before_cftimepin`.

## 7. Tools

- `ecearth4/check_remapcon.py <baseline_dir> <new_dir>`: matches `*.nc` by variable_id and period; per
  variable prints max and rms difference over the field sd and the relative area-weighted global mean
  difference; exit 1 on failure or an unmatched baseline file.
- `ecearth4/compare_remap_methods.py`: local script comparing the weights and fields of the five methods with
  cdo's weights (needs the `cdo gencon` weights file and the N128 grid npz, see its header).
- `bash ecearth4/submit_lpjg.sh <exp> <out_dir> <log_dir>`: runs `lpjg_carbon` and `lpjg_yearly` (with
  `REMAP_METHOD`) into a separate output dir, to compare with an earlier run. Plain bash command.
