#!/usr/bin/env python3
"""Give the published HR ocean products on g131/g132 their cell_measures back (pycmor 47f282c1).

DKRZ's QA of 1pctCO2 (2026-12-10) found no cell_measures on tauuo, tauvo,
difmxylo, hfx and hfy:

- g132 (FESOM elements): repair_hr_review.py removed it on 2026-12-01, as no
  cell measure was published on that grid. 69385b3e adds one, the fx rule
  areacello_elem (in cap7_ocean since 47f282c1), so these files point at it again ("area: areacello"; there
  is no volcello on g132).
- g131 (0.5 degree): b77ab92e also stripped it from the regridded twins of
  those rules, so everything written from 1 Dec on (1pctCO2 1980-1999) lost
  "area: areacello" (difmxylo "area: areacello volume: volcello"), although
  both measures are published on g131.

The script sets the variable's cell_measures and the global
external_variables in place, as repair_hr_review.py did; no data is read or
written. A changed file gets a new tracking_id and creation_date and a
history line naming this script. Files that are right already are left
alone, so the script can run any number of times, also while campaigns with
the fixed code write more years.

A grid is only repaired once its measures are in the member, so no file
points at a file that does not exist: for g132 publish areacello_elem first
(``rules: [areacello_elem]``, one year). Until then its files are listed as
waiting and the script exits with 2.

Usage::

    repair_cell_measures.py <member dir> [--jobs 4] [--apply]

<member dir> is ``.../<source_id>/<experiment_id>/<variant_label>`` of the DRS
tree. Without ``--apply`` it only lists what it would do.
"""

import argparse
import datetime
import sys
import uuid
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import netCDF4 as nc

TAG = "repair_cell_measures"
CODE = "47f282c1"
# cell_measures of the Data Request for each product (frequency, variable,
# branding), as pycmor writes them before restricting them to the grid.
WANTED = {
    ("mon", "tauuo", "tavg-u-hxy-sea"): "area: areacello",
    ("mon", "tauvo", "tavg-u-hxy-sea"): "area: areacello",
    ("dec", "tauuo", "tavg-u-hxy-sea"): "area: areacello",
    ("dec", "tauvo", "tavg-u-hxy-sea"): "area: areacello",
    ("mon", "hfx", "tavg-u-hxy-sea"): "area: areacello",
    ("mon", "hfy", "tavg-u-hxy-sea"): "area: areacello",
    ("mon", "hfx", "tavg-ol-hxy-sea"): "area: areacello volume: volcello",
    ("mon", "hfy", "tavg-ol-hxy-sea"): "area: areacello volume: volcello",
    ("yr", "difmxylo", "tavg-ol-hxy-sea"): "area: areacello volume: volcello",
}
# Measures published on each grid (grid_cell_measures in the tier yamls).
MEASURES = {
    "g131": {"area": "areacello", "volume": "volcello"},
    "g132": {"area": "areacello"},
}
FX_BRANDING = {"areacello": "ti-u-hxy-u", "volcello": "ti-ol-hxy-sea"}


def restrict(cell_measures, available):
    """pycmor.std_lib.variable_attributes.restrict_cell_measures, without importing pycmor."""
    tokens = cell_measures.split()
    pairs = [(tokens[i][:-1], tokens[i + 1]) for i in range(len(tokens) - 1) if tokens[i].endswith(":")]
    return " ".join(f"{measure}: {available[measure]}" for measure, _ in pairs if measure in available)


def wanted(member, path):
    """(cell_measures, external_variables) the file should carry, or None if not ours."""
    region, frequency, variable, branding, grid = path.relative_to(member).parts[:5]
    base = WANTED.get((frequency, variable, branding))
    if base is None or grid not in MEASURES:
        return None
    cell_measures = restrict(base, MEASURES[grid])
    return cell_measures, " ".join(sorted(t for t in cell_measures.split() if not t.endswith(":")))


def missing_fx(member, grid):
    """The measures of ``grid`` that are not published in ``member`` yet."""
    return [
        name
        for name in sorted(MEASURES[grid].values())
        if not any(member.glob(f"glb/fx/{name}/{FX_BRANDING[name]}/{grid}/v*/{name}_*.nc"))
    ]


def repair_file(args):
    path, member, apply = args
    path, member = Path(path), Path(member)
    try:
        cell_measures, external = wanted(member, path)
        with nc.Dataset(path) as ds:
            v = ds[ds.variable_id]
            now = (getattr(v, "cell_measures", None), getattr(ds, "external_variables", None))
        if now == (cell_measures, external):
            return f"skip   {path.name}"
        what = f"cell_measures {now[0]!r} -> {cell_measures!r}, external_variables {now[1]!r} -> {external!r}"
        if not apply:
            return f"would  {path} ({what})"
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with nc.Dataset(path, "r+") as ds:
            ds[ds.variable_id].setncattr("cell_measures", cell_measures)
            ds.external_variables = external
            ds.tracking_id = f"hdl:21.14107/{uuid.uuid4()}"
            ds.creation_date = stamp
            history = getattr(ds, "history", "")
            line = f"{stamp}: {TAG}.py (pycmor {CODE}): cell_measures, external_variables"
            ds.history = line + ("\n" + history if history else "")
        with nc.Dataset(path) as ds:
            if (ds[ds.variable_id].cell_measures, ds.external_variables) != (cell_measures, external):
                raise RuntimeError("attributes did not stick")
        return f"done   {path.name} ({what})"
    except Exception as exc:
        return f"FAILED {path}: {type(exc).__name__}: {exc}"


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("member", type=Path, help=".../<source_id>/<experiment_id>/<variant_label> of a DRS tree")
    p.add_argument("--jobs", type=int, default=4)
    p.add_argument("--apply", action="store_true", help="change files; without it, only list what would change")
    args = p.parse_args(argv)

    member = args.member.resolve()
    if not member.is_dir():
        print(f"# {member}: not there (nothing published yet), skipped")
        return 0
    files, waiting = [], {}
    for frequency, variable, branding in WANTED:
        for grid in MEASURES:
            found = sorted(member.glob(f"glb/{frequency}/{variable}/{branding}/{grid}/v*/*.nc"))
            if not found:
                continue
            absent = missing_fx(member, grid)
            if absent:
                waiting.setdefault((grid, tuple(absent)), []).extend(found)
            else:
                files.extend(found)

    work = [(str(f), str(member), args.apply) for f in files]
    failed = done = 0
    with ProcessPoolExecutor(max(1, args.jobs)) as pool:
        for line in pool.map(repair_file, work, chunksize=8):
            if not line.startswith("skip"):
                print(line, flush=True)
            failed += line.startswith("FAILED")
            done += line.startswith(("done", "would"))
    for (grid, absent), found in sorted(waiting.items()):
        print(f"# {grid}: {', '.join(absent)} not published in {member} yet; {len(found)} file(s) wait for it")
    verb = "repaired" if args.apply else "to repair"
    n_wait = sum(len(f) for f in waiting.values())
    print(f"# {done} {verb}, {len(files) - done - failed} already right, {failed} failed, {n_wait} waiting")
    return 1 if failed else 2 if waiting else 0


if __name__ == "__main__":
    sys.exit(main())
