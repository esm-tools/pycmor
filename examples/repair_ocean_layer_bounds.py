#!/usr/bin/env python3
"""Set lev_bnds of published ocean-level products to the layers of the FESOM mesh.

add_vertical_bounds puts the bounds halfway between the lev values, but the
layers of the mesh end elsewhere (DARS2: 5 to 10 m around lev 7.5, published
as 5 to 11.25 m). lev and the data are right; only the bounds variable changes:

- lev on the layer centres (thetao, so, uo, thkcello, ...): the interfaces;
- lev on the interfaces (difvho, difmxylo, obvfsq, wmo, msftm, ...): still the
  midpoints, but from 0 m instead of -2.5 m and to the lowest interface.

A file is changed only where lev is one of these two axes and its bounds are
the midpoints pycmor wrote before. Right files are skipped, anything else fails.

The files are large, so they are changed in place: the bounds variable, the
tracking_id, the creation_date and a history line naming this script. Do not
run it while a campaign publishes the same years.

Usage::

    repair_ocean_layer_bounds.py <member dir> --mesh <fesom.mesh.diag.nc> [--years 1850-1859] [--jobs 16] [--apply]

Without ``--apply`` it only lists what it would do.
"""

import argparse
import datetime
import sys
import uuid
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import netCDF4 as nc
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from repair_fesom_constants import _in_years  # noqa: E402

TAG = "repair_ocean_layer_bounds"
WHAT = "lev_bnds set to the layer interfaces of the FESOM mesh (were midpoints between the lev values)"


def interfaces(mesh):
    with nc.Dataset(mesh) as ds:
        edges = np.abs(np.asarray(ds["nz"][:], dtype="f8"))
    if edges.ndim != 1 or edges[0] != 0 or not np.all(np.diff(edges) > 0):
        raise ValueError(f"unexpected layer interfaces in {mesh}")
    return edges


def published_midpoints(lev):
    """The two forms pycmor wrote: extrapolated at both ends, or the first bound cut at 0 m."""
    inner = (lev[:-1] + lev[1:]) / 2
    first, last = lev[0] - (inner[0] - lev[0]), lev[-1] + (lev[-1] - inner[-1])
    return [np.column_stack((np.r_[top, inner], np.r_[inner, last])) for top in (first, max(0.0, first))]


def wanted(lev, edges):
    centres = (edges[:-1] + edges[1:]) / 2
    if lev.shape == centres.shape and np.allclose(lev, centres, rtol=0, atol=1e-3):
        return np.column_stack((edges[:-1], edges[1:]))
    if lev.shape == edges.shape and np.allclose(lev, edges, rtol=0, atol=1e-3):
        return np.column_stack((np.r_[edges[0], centres], np.r_[centres, edges[-1]]))
    raise ValueError(
        f"lev is neither the layer centres nor the interfaces ({lev.size} values, {lev[0]:g} to {lev[-1]:g})"
    )


def repair_file(args):
    path, edges, apply = args
    path = Path(path)
    try:
        with nc.Dataset(path) as ds:
            lev = np.asarray(ds["lev"][:], dtype="f8")
            name = ds["lev"].getncattr("bounds")
            have = np.asarray(ds[name][:], dtype="f8")
            old_id, history = ds.tracking_id, getattr(ds, "history", "")
        want = wanted(lev, edges)
        if np.allclose(have, want, rtol=0, atol=1e-6):
            return f"skip   {path.name}"
        if not any(np.allclose(have, b, rtol=0, atol=1e-6) for b in published_midpoints(lev)):
            raise ValueError(f"{name} is neither the mesh layers nor the midpoints of lev")
        note = f"{int((np.abs(have - want).max(1) > 1e-6).sum())} of {lev.size} layers"
        if not apply:
            return f"would  {path.name} ({note})"
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with nc.Dataset(path, "r+") as ds:
            ds[name][:] = want
            ds.tracking_id = f"{old_id.rsplit('/', 1)[0]}/{uuid.uuid4()}"
            ds.creation_date = stamp
            ds.history = f"{stamp}: {TAG}.py: {WHAT}" + (f"\n{history}" if history else "")
        with nc.Dataset(path) as ds:
            if not np.allclose(ds[name][:], want, rtol=0, atol=1e-6) or ds.tracking_id == old_id:
                raise RuntimeError("bounds or tracking_id not written")
        return f"done   {path.name} ({note})"
    except Exception as exc:  # noqa: BLE001
        return f"FAILED {path}: {type(exc).__name__}: {exc}"


def collect(member, years):
    files = []
    for branding in sorted((member / "glb").glob("*/*/*-ol-*")):
        files += [str(f) for f in sorted(branding.glob("*/v*/*.nc")) if _in_years(f, years, years is None)]
    return files


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("member", type=Path)
    p.add_argument("--mesh", required=True, type=Path)
    p.add_argument("--years", help="first-last (default: every file, fx included)")
    p.add_argument("--jobs", type=int, default=16)
    p.add_argument("--apply", action="store_true")
    args = p.parse_args(argv)
    member = args.member.resolve()
    if not member.is_dir():
        print(f"# {member}: not there (nothing published yet), skipped")
        return 0
    edges = interfaces(args.mesh)
    files = collect(member, tuple(int(y) for y in args.years.split("-")) if args.years else None)
    print(f"# {member}: {len(files)} file(s)", flush=True)
    bad = done = skipped = 0
    with ProcessPoolExecutor(max(1, args.jobs)) as pool:
        for line in pool.map(repair_file, [(f, edges, args.apply) for f in files], chunksize=8):
            print(line, flush=True)
            bad += line.startswith("FAILED")
            done += line.startswith(("done", "would"))
            skipped += line.startswith("skip")
    print(f"# {done} {'repaired' if args.apply else 'to repair'}, {skipped} already right, {bad} failed")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
