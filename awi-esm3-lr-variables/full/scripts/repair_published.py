#!/usr/bin/env python3
"""Repair LR files in a MIP-DRS7 tree in place, for what DKRZ's QA finds on them.

DKRZ's checks (esgf-qa 0.7.0, cc-plugin-wcrp 2.4.0 and their consistency
config), run on esm-piControl 3150-3179 on 2026-12-11, found the following
in files written before the fixes in the LR workflow. This script repairs
them in files that are already written, so they need not be converted again:

1. ``history`` on a variable. CF (Appendix A) allows it only as a global
   attribute. The first-year files of dcw, dslw and dsn (no storage change on
   the first day) and of sistressave and sistressmax (stress from the branch
   restart) carry such a note. It becomes a line of the global history: the
   variable comment cannot take it, as DKRZ requires a variable's attributes
   to be the same in every file of a dataset, and history is exempt.
2. A comment written twice ("X X"), as the o3 near-surface products have it
   (set_variable and apply_variable_attributes both added the rule's
   comment), is written once.
3. The 30S-90S mean of sos (one cell) moves from g010, the registered single
   global cell, to g015, the registered single 30S-90S cell. grid_label, the
   file name and the grid directory change.
4. areacello for g238 (CORE3 elements) and g150 (regular 1x1 degree), which
   had none, so the products on these grids had no cell_measures (ATTR001):
   the fx files are written next to the published g236 one, with its
   attributes, the coordinates of a product on the same grid, and as values
   ``elem_area`` of FESOM's fesom.mesh.diag.nc (g238, --mesh-diag) or the
   spherical cell areas (g150). The products on these grids then get the
   cell_measures of the Data Request, restricted to what the grid publishes
   ("area: areacello"; there is no volcello on g238 or g150), and the global
   external_variables. The new fx files are repacked with cmip7repack, as
   the workflow does, for consolidated internal metadata (FILE004a).
5. The global ``experiment`` takes the description the esgvoc database has
   for the file's experiment_id (ATTR004, ATTR007b). pycmor prefers the
   experiment json in the workflow's cv_dir, and the CMIP7-CVs copy of
   esm-hist.json still had the old "DECK: Earth System Model historical
   simulation" text. Checked only with --esgvoc.

Not repaired: depthl (standard_name depth) without ``positive``. CF 4.3 asks
for it on a vertical coordinate, CF Appendix A forbids it on a data
variable, and the checker applies both, so either way is one finding.

A changed file gets a new tracking_id and creation_date and a history line
naming this script and what changed. Files that are right already are left
alone, so the script can run again on every new decade. No data values of
existing files are read or written.

Usage::

    repair_published.py <member dir> --dreq <metadata.json>
                        [--mesh-diag <fesom.mesh.diag.nc>] [--repack cmip7repack]
                        [--esgvoc <esgvoc home>] [--jobs 8] [--apply]

<member dir> is ``.../MIP-DRS7/CMIP7/<activity>/<institution>/<source_id>/
<experiment_id>/<variant_label>``. --dreq is the Data Request metadata the
workflow was configured with (``metadata`` in its config json). --mesh-diag
is the fesom.mesh.diag.nc of the CORE3 mesh the model ran on; without it the
g238 areacello is not written and its products wait. --repack names the
cmip7repack program (the workflow environment has it). --esgvoc is the
esgvoc home the checkers read (``qc_esgvoc_home`` of the config, else
``esgvoc_home``); its newest dbs/cmip7/*.db gives the experiment text, and
every file of the member is then opened. Without --apply the script only
lists what it would do.

Exit status: 0 all done, 1 a file failed, 2 files wait for a measure.
"""

import argparse
import contextlib
import datetime
import json
import multiprocessing
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import uuid
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import netCDF4 as nc
import numpy as np

TAG = "repair_published.py"
EARTH_RADIUS = 6371000.0  # m, as pycmor.std_lib.cell_measures.compute_areacella
# Variables whose first-year file can carry a variable history note, and
# variables whose rule comment was written twice.
HISTORY_VARIABLES = ("dcw", "dslw", "dsn", "sistressave", "sistressmax")
DOUBLED_COMMENT_VARIABLES = ("o3",)
# (region, grid_label) -> registered grid_label of that region.
RELABEL = {("30S-90S", "g010"): "g015"}
# Measures each grid publishes, beyond what the products already carried.
MEASURES = {"g238": {"area": "areacello"}, "g150": {"area": "areacello"}}
FX_TEMPLATE_GRID = "g236"
FX_BRANDING = "ti-u-hxy-u"


def code_version():
    """The commit of the checkout this script runs from, for the history line."""
    try:
        out = subprocess.run(
            ["git", "-C", str(Path(__file__).resolve().parent), "rev-parse", "--short=8", "HEAD"],
            capture_output=True,
            text=True,
            timeout=20,
        )
        return out.stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def now():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_tracking_id(old):
    prefix = old.rsplit("/", 1)[0] if isinstance(old, str) and "/" in old else "hdl:21.14107"
    return f"{prefix}/{uuid.uuid4()}"


def restrict(cell_measures, available):
    """pycmor.std_lib.variable_attributes.restrict_cell_measures, without importing pycmor."""
    tokens = cell_measures.split()
    pairs = [(tokens[i][:-1], tokens[i + 1]) for i in range(len(tokens) - 1) if tokens[i].endswith(":")]
    return " ".join(f"{measure}: {available[measure]}" for measure, _ in pairs if measure in available)


def external_of(cell_measures):
    return " ".join(sorted(t for t in cell_measures.split() if not t.endswith(":")))


def undoubled(comment):
    """``X`` for a comment that is ``X X``, else None."""
    if not isinstance(comment, str) or len(comment) < 3 or len(comment) % 2 == 0:
        return None
    half = len(comment) // 2
    if comment[half] == " " and comment[:half] == comment[half + 1 :]:
        return comment[:half]
    return None


def experiment_descriptions(esgvoc):
    """experiment_id (lower case) -> description, from the newest cmip7 database of an esgvoc home."""
    path = Path(esgvoc)
    if path.is_dir():
        dbs = sorted((path / "dbs" / "cmip7").glob("*.db"),
                     key=lambda db: tuple(int(x) if x.isdigit() else -1 for x in db.stem.split(".")))
        if not dbs:
            raise ValueError(f"no dbs/cmip7/*.db in {path}")
        path = dbs[-1]
    with contextlib.closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as con:
        rows = con.execute(
            "SELECT p.id, p.specs FROM pterms p JOIN pcollections c ON p.collection_pk = c.pk"
            " WHERE c.data_descriptor_id = 'experiment'"
        ).fetchall()
    return {term.lower(): json.loads(specs).get("description") for term, specs in rows}


def dreq_cell_measures(path):
    """(branded_variable, frequency, region) -> cell_measures of the Data Request."""
    compounds = json.loads(Path(path).read_text())["Compound Name"]
    index = {}
    for info in compounds.values():
        key = (info["branded_variable_name"], info["frequency"], info["region"])
        index.setdefault(key, set()).add(info.get("cell_measures") or "")
    return {key: values.pop() for key, values in index.items() if len(values) == 1}


# --------------------------------------------------------------------------
# areacello on g238 and g150


def fx_files(member, grid):
    return sorted(member.glob(f"glb/fx/areacello/{FX_BRANDING}/{grid}/v*/areacello_*.nc"))


def products_on(member, grid):
    return sorted(p for p in member.glob(f"glb/*/*/*/{grid}/v*/*.nc") if p.parts[-6] != "fx")


def horizontal_coordinates(ds):
    """Names of the horizontal coordinate variables (and bounds) of a product."""
    lat = next(n for n in ("latitude", "lat") if n in ds.variables)
    lon = next(n for n in ("longitude", "lon") if n in ds.variables)
    hdims = set(ds[lat].dimensions) | set(ds[lon].dimensions)
    extra = {"vertices", "bnds", "nv", "nvertex"}
    names = [
        name
        for name, var in ds.variables.items()
        if set(var.dimensions) & hdims and set(var.dimensions) <= hdims | extra and name != ds.variable_id
    ]
    return lat, lon, names


def element_areas(mesh_diag, n_cells):
    with nc.Dataset(mesh_diag) as diag:
        if "elem_area" not in diag.variables:
            raise ValueError(f"{mesh_diag} has no elem_area")
        area = np.asarray(diag["elem_area"][:], dtype=np.float64).reshape(-1)
    if area.size != n_cells:
        raise ValueError(f"{mesh_diag}: {area.size} element areas, the products have {n_cells} elements")
    if not np.isfinite(area).all() or (area <= 0).any():
        raise ValueError(f"{mesh_diag}: elem_area not finite and positive")
    return area


def regular_areas(ds, lat, lon):
    """Spherical cell areas of a regular latitude-longitude grid from its bounds."""
    lat_b = np.radians(np.asarray(ds[ds[lat].bounds][:], dtype=np.float64))
    lon_b = np.asarray(ds[ds[lon].bounds][:], dtype=np.float64)
    width = np.radians(np.abs(lon_b[:, 1] - lon_b[:, 0]))
    band = np.abs(np.sin(lat_b[:, 1]) - np.sin(lat_b[:, 0]))
    return EARTH_RADIUS**2 * band[:, None] * width[None, :]


def write_fx(member, grid, template, sibling, mesh_diag, code, stamp, repack):
    """Write areacello on ``grid``: attributes of ``template``, coordinates of ``sibling``."""
    target = member.joinpath("glb", "fx", "areacello", FX_BRANDING, grid, template.parent.name)
    name = template.name.replace(f"_{FX_TEMPLATE_GRID}_", f"_{grid}_")
    if name == template.name:
        raise ValueError(f"template name {template.name} does not hold _{FX_TEMPLATE_GRID}_")
    with nc.Dataset(template) as tpl, nc.Dataset(sibling) as sib:
        lat, lon, coords = horizontal_coordinates(sib)
        if sib[lat].dimensions == sib[lon].dimensions:
            dims = sib[lat].dimensions
            if mesh_diag is None:
                raise ValueError("needs --mesh-diag (elem_area) for the element areas")
            values = element_areas(mesh_diag, len(sib.dimensions[dims[0]]))
            source = f"elem_area of {Path(mesh_diag).resolve()}"
        else:
            dims = sib[lat].dimensions + sib[lon].dimensions
            values = regular_areas(sib, lat, lon)
            source = f"spherical cell areas, R = {EARTH_RADIUS:.0f} m"
        t_var = tpl["areacello"]
        target.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=target, prefix=".areacello_", suffix=".nc")
        os.close(fd)
        try:
            with nc.Dataset(tmp, "w", format=tpl.data_model) as out:
                attrs = {k: tpl.getncattr(k) for k in tpl.ncattrs()}
                attrs.update(
                    grid_label=grid,
                    nominal_resolution=sib.getncattr("nominal_resolution"),
                    tracking_id=new_tracking_id(tpl.getncattr("tracking_id")),
                    creation_date=stamp,
                    history=f"{stamp}: {TAG} (pycmor {code}): areacello on {grid}, coordinates of "
                    f"{sibling.name}, values {source}; attributes of {template.name}",
                )
                out.setncatts(attrs)
                for dim in sorted({d for n in coords for d in sib[n].dimensions}, key=list(sib.dimensions).index):
                    out.createDimension(dim, len(sib.dimensions[dim]))
                for name_ in coords:
                    var = sib[name_]
                    copy = out.createVariable(name_, var.datatype, var.dimensions, zlib=True, complevel=1)
                    copy.setncatts({k: var.getncattr(k) for k in var.ncattrs() if k != "_FillValue"})
                    copy[:] = var[:]
                fill = t_var.getncattr("_FillValue") if "_FillValue" in t_var.ncattrs() else None
                area = out.createVariable(
                    "areacello", t_var.datatype, dims, zlib=True, shuffle=True, complevel=1, fill_value=fill
                )
                v_attrs = {k: t_var.getncattr(k) for k in t_var.ncattrs() if k not in ("_FillValue", "coordinates")}
                if len(dims) == 1:
                    v_attrs["coordinates"] = f"{lat} {lon}"
                area.setncatts(v_attrs)
                area[:] = values.astype(t_var.datatype)
            # Consolidated internal metadata, as the workflow's QC step leaves it.
            proc = subprocess.run([repack, "-o", tmp], capture_output=True, text=True)
            if proc.returncode != 0:
                raise RuntimeError(f"cmip7repack rc={proc.returncode}: {(proc.stderr or proc.stdout).strip()[-300:]}")
            os.chmod(tmp, os.stat(template).st_mode & 0o777)
            os.replace(tmp, target / name)
        except BaseException:
            for leftover in (tmp, tmp + "_cmip7repack"):
                if os.path.exists(leftover):
                    os.unlink(leftover)
            raise
    return target / name, float(values.sum())


# --------------------------------------------------------------------------
# attribute repairs of existing files


def candidates(member, experiments=None):
    """The files that may need a repair; everything else is not opened."""
    if experiments:
        return sorted(member.glob("*/*/*/*/*/v*/*.nc"))
    found = set()
    for variable in HISTORY_VARIABLES + DOUBLED_COMMENT_VARIABLES:
        found.update(member.glob(f"*/*/{variable}/*/*/v*/*.nc"))
    for grid in MEASURES:
        found.update(products_on(member, grid))
    for region, grid in RELABEL:
        found.update(member.glob(f"{region}/*/*/*/{grid}/v*/*.nc"))
    return sorted(found)


def plan_file(path, measures, dreq, experiments=None):
    """What to change in ``path``: (global history notes, variable attrs, global attrs, delete, relabel)."""
    notes, var_attrs, glob_attrs, delete = [], {}, {}, []
    with nc.Dataset(path) as ds:
        name = ds.variable_id
        if experiments:
            wanted = experiments.get(ds.getncattr("experiment_id").lower())
            if not wanted:
                raise ValueError(f"no esgvoc description for experiment_id {ds.getncattr('experiment_id')}")
            if "experiment" not in ds.ncattrs() or ds.getncattr("experiment") != wanted:
                glob_attrs["experiment"] = wanted
        var = ds[name]
        attrs = {k: var.getncattr(k) for k in var.ncattrs()}
        if "history" in attrs:
            notes.append(f"{name}:history moved here: {attrs['history']}")
            delete.append("history")
        single = undoubled(attrs.get("comment"))
        if single is not None:
            var_attrs["comment"] = single
        grid, region = ds.getncattr("grid_label"), ds.getncattr("region")
        waiting = None
        if grid in MEASURES:
            key = (ds.getncattr("branded_variable"), ds.getncattr("frequency"), region)
            if key not in dreq:
                raise ValueError(f"no unique Data Request cell_measures for {key}")
            wanted = restrict(dreq[key], measures.get(grid, {}))
            if not measures.get(grid) and restrict(dreq[key], MEASURES[grid]):
                waiting = grid
            elif wanted and attrs.get("cell_measures") != wanted:
                var_attrs["cell_measures"] = wanted
            current = ds.getncattr("external_variables") if "external_variables" in ds.ncattrs() else None
            if wanted and current != external_of(wanted):
                glob_attrs["external_variables"] = external_of(wanted)
        relabel = RELABEL.get((region, grid))
        if relabel:
            glob_attrs["grid_label"] = relabel
    return notes, var_attrs, glob_attrs, delete, relabel, waiting


def relabelled_path(member, path, old, new):
    parts = list(path.relative_to(member).parts)
    region = parts[0]
    if parts[4] != old or f"_{region}_{old}_" not in parts[-1]:
        raise ValueError(f"unexpected DRS path for {old} -> {new}: {path}")
    parts[4] = new
    parts[-1] = parts[-1].replace(f"_{region}_{old}_", f"_{region}_{new}_")
    return member.joinpath(*parts)


def repair_file(args):
    path, member, measures, dreq, apply, code, experiments = args
    path, member = Path(path), Path(member)
    try:
        notes, var_attrs, glob_attrs, delete, relabel, waiting = plan_file(path, measures, dreq, experiments)
        if waiting:
            return f"wait   {waiting} {path}"
        what = [f"{k} -> {v!r}" for k, v in var_attrs.items()] + [f"global {k} -> {v!r}" for k, v in glob_attrs.items()]
        what += [f"{name} deleted" for name in delete] + notes
        if not what:
            return f"skip   {path.name}"
        target = relabelled_path(member, path, path.parts[-3], relabel) if relabel else path
        if relabel:
            what.append(f"moved to {target.relative_to(member)}")
        if not apply:
            return f"would  {path} ({'; '.join(what)})"
        stamp = now()
        with nc.Dataset(path, "r+") as ds:
            var = ds[ds.variable_id]
            for name in delete:
                var.delncattr(name)
            for key, value in var_attrs.items():
                var.setncattr(key, value)
            for key, value in glob_attrs.items():
                ds.setncattr(key, value)
            ds.tracking_id = new_tracking_id(ds.tracking_id)
            ds.creation_date = stamp
            lines = [f"{stamp}: {TAG} (pycmor {code}): {'; '.join(what)}"]
            history = ds.getncattr("history") if "history" in ds.ncattrs() else ""
            ds.history = "\n".join(lines + ([history] if history else []))
        with nc.Dataset(path) as ds:
            var = ds[ds.variable_id]
            if any(var.getncattr(k) != v for k, v in var_attrs.items()) or any(n in var.ncattrs() for n in delete):
                raise RuntimeError("variable attributes did not stick")
            if any(ds.getncattr(k) != v for k, v in glob_attrs.items()):
                raise RuntimeError("global attributes did not stick")
        if relabel:
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists():
                raise FileExistsError(target)
            os.rename(path, target)
        return f"done   {path.name} ({'; '.join(what)})"
    except Exception as exc:
        return f"FAILED {path}: {type(exc).__name__}: {exc}"


def remove_empty_dirs(member):
    """Drop the grid directories the relabelled files left empty."""
    for region, grid in RELABEL:
        for version in sorted(member.glob(f"{region}/*/*/*/{grid}/v*")):
            for directory in (version, version.parent):
                try:
                    directory.rmdir()
                except OSError:
                    break


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("member", type=Path, help=".../<source_id>/<experiment_id>/<variant_label> of a MIP-DRS7 tree")
    p.add_argument("--dreq", required=True, type=Path, help="Data Request metadata.json of the workflow config")
    p.add_argument("--mesh-diag", type=Path, help="fesom.mesh.diag.nc of the CORE3 mesh, for areacello on g238")
    p.add_argument("--repack", default="cmip7repack", help="cmip7repack program, for the new fx files")
    p.add_argument("--esgvoc", type=Path, help="esgvoc home (or cmip7 .db) the checkers read, for the experiment text")
    p.add_argument("--jobs", type=int, default=8)
    p.add_argument("--apply", action="store_true", help="change files; without it, only list what would change")
    args = p.parse_args(argv)

    member = args.member.resolve()
    if not member.is_dir():
        print(f"# {member}: not there, nothing to do")
        return 0
    code = code_version()
    dreq = dreq_cell_measures(args.dreq)
    failed = 0
    experiments = None
    if args.esgvoc:
        # One experiment per member: hand the workers only its text.
        experiment = member.parent.name.lower()
        wanted = experiment_descriptions(args.esgvoc).get(experiment)
        if not wanted:
            print(f"# {args.esgvoc}: no description for experiment {member.parent.name}")
            return 1
        experiments = {experiment: wanted}
    else:
        print("# experiment not checked (pass --esgvoc)")

    # areacello first, so the products can point at it in the same run.
    measures = {}
    for grid, available in MEASURES.items():
        if fx_files(member, grid):
            measures[grid] = available
            continue
        products = products_on(member, grid)
        if not products:
            continue
        templates = fx_files(member, FX_TEMPLATE_GRID)
        if not templates:
            print(f"# {grid}: no areacello on {FX_TEMPLATE_GRID} in {member} to take the attributes from")
            continue
        if grid == "g238" and args.mesh_diag is None:
            print(f"# {grid}: areacello needs --mesh-diag (elem_area of fesom.mesh.diag.nc)")
            continue
        repack = shutil.which(args.repack)
        if repack is None:
            print(f"# {grid}: areacello needs cmip7repack (--repack), not found: {args.repack}")
            continue
        sibling = products[0]
        if not args.apply:
            print(f"would  write areacello on {grid} (coordinates of {sibling.name})")
            measures[grid] = available  # as it will be with --apply
            continue
        try:
            path, total = write_fx(member, grid, templates[-1], sibling, args.mesh_diag, code, now(), repack)
            print(f"done   {path.relative_to(member)} (total {total:.6e} m2)", flush=True)
            measures[grid] = available
        except Exception as exc:
            print(f"FAILED areacello on {grid}: {type(exc).__name__}: {exc}", flush=True)
            failed += 1

    work = [(str(f), str(member), measures, dreq, args.apply, code, experiments)
            for f in candidates(member, experiments)]
    done, waiting = 0, {}
    # spawn, not fork: a parent with loguru (pycmor) loaded can deadlock in a
    # forked child when Python warns about fork() with threads.
    pool = ProcessPoolExecutor(args.jobs, mp_context=multiprocessing.get_context("spawn")) if args.jobs > 1 else None
    with pool or contextlib.nullcontext():
        for line in pool.map(repair_file, work, chunksize=8) if pool else map(repair_file, work):
            if line.startswith("wait"):
                grid = line.split()[1]
                waiting[grid] = waiting.get(grid, 0) + 1
            elif not line.startswith("skip"):
                print(line, flush=True)
            failed += line.startswith("FAILED")
            done += line.startswith(("done", "would"))
    if args.apply:
        remove_empty_dirs(member)
    for grid, count in sorted(waiting.items()):
        print(f"# {grid}: {count} file(s) wait for areacello on {grid}")
    waiting = sum(waiting.values())
    verb = "repaired" if args.apply else "to repair"
    print(f"# {len(work)} files looked at: {done} {verb}, {failed} failed, {waiting} waiting for a measure")
    return 1 if failed else 2 if waiting else 0


if __name__ == "__main__":
    sys.exit(main())
