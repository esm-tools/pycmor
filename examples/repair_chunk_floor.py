#!/usr/bin/env python3
"""Bring published HR files up to the 4 MiB chunk floor of pycmor 448259e4.

The writer's 4 MiB chunk floor (wcrp FILE004d) only grew the last dim of a
chunk. When that one was already whole the chunk stayed as dask had blocked
it: HR 1pctCO2 absscint, phcint and scint g131 came out as (12, 1, 26, 720),
0.9 MB, in 1968-1999, which cc-plugin-wcrp 2.4.0 reports as FILE004d HIGH.
cmip7repack does not repair it, because it only raises the leading dim, and
that already held all 12 months.

For a file whose data variable is chunked below 4 MiB (and is not a single
chunk), the script rewrites it next to the original with nccopy, growing the
chunk from the right as the fixed writer does, repacks it with cmip7repack,
checks that every value and attribute is unchanged, and renames it over the
original. The file gets a new tracking_id and creation_date and a history
line naming this script. Files that are right already are left alone, so the
script can run any number of times.

By default only the products known to be affected are opened, so a run does
not walk every file of the tree; ``--all`` checks every file.

Usage::

    repair_chunk_floor.py <member dir> [--jobs 4] [--apply] [--all]

<member dir> is ``.../<source_id>/<experiment_id>/<variant_label>`` of the DRS
tree. Without ``--apply`` it only lists what it would do.
"""

import argparse
import datetime
import os
import shutil
import subprocess
import sys
import uuid
from concurrent.futures import ProcessPoolExecutor
from math import prod
from pathlib import Path

import netCDF4 as nc
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from repair_fesom_constants import _repack, _strip_underscore_attrs  # noqa: E402

TAG = "repair_chunk_floor"
CODE = "448259e4"
FLOOR = 4 * 1024 * 1024
# region/frequency/variable/branding/grid of the products HR wrote below the
# floor (cc-plugin-wcrp 2.4.0 over all of HR 1pctCO2, 2026-12-07).
KNOWN = {("glb", "mon", v, "tavg-op4-hxy-sea", "g131") for v in ("absscint", "phcint", "scint")}


def grow(chunks, sizes, wordsize, floor=FLOOR):
    """pycmor.std_lib.files._grow_to_chunk_floor, kept here so the script runs without pycmor."""
    chunks = list(chunks)
    for i in range(len(chunks) - 1, -1, -1):
        if prod(chunks) * wordsize >= floor:
            break
        others = prod(chunks[:i] + chunks[i + 1 :]) * wordsize
        chunks[i] = max(chunks[i], min(sizes[i], -(-floor // max(1, others))))
    return tuple(chunks)


def target_chunks(ds):
    """(dims, new chunks) when the data variable fails FILE004d, else None.

    Same rule as cc-plugin-wcrp's check_internal_packing: a chunk passes when
    it plus one more step along its leading dim reaches 4 MiB, or when the
    variable is a single chunk. Files that pass are not touched, though the
    fixed writer would now grow, for example, (8, 1, 180, 720) a little.
    """
    v = ds[ds.variable_id]
    chunks = v.chunking()
    if chunks in (None, "contiguous"):
        return None
    sizes = [len(ds.dimensions[d]) for d in v.dimensions]
    word = v.dtype.itemsize
    lee_way = prod(chunks[1:]) * word if len(chunks) > 1 else 0
    if prod(chunks) * word + lee_way >= FLOOR or all(c >= s for c, s in zip(chunks, sizes)):
        return None
    return v.dimensions, grow(chunks, sizes, word)


def nccopy_binary(override=None):
    if override:
        return override
    for plugins in filter(None, os.environ.get("HDF5_PLUGIN_PATH", "").split(":")):
        candidate = Path(plugins).parent / "bin" / "nccopy"
        if candidate.is_file():
            return str(candidate)
    return shutil.which("nccopy")


def _identity(ds, stamp, what):
    ds.tracking_id = f"hdl:21.14107/{uuid.uuid4()}"
    ds.creation_date = stamp
    history = getattr(ds, "history", "")
    line = f"{stamp}: {TAG}.py (pycmor {CODE}): {what}"
    ds.history = line + ("\n" + history if history else "")


def _check(src, dst):
    """Every value and attribute as before, apart from the identity; chunk at the floor."""
    identity = {"tracking_id", "creation_date", "history"}
    with nc.Dataset(src) as S, nc.Dataset(dst) as D:
        S.set_auto_maskandscale(False)
        D.set_auto_maskandscale(False)
        if set(S.variables) != set(D.variables):
            raise RuntimeError("variables changed")
        if {k: S.getncattr(k) for k in S.ncattrs() if k not in identity} != {
            k: D.getncattr(k) for k in D.ncattrs() if k not in identity
        }:
            raise RuntimeError("global attributes changed")
        for name, v in S.variables.items():
            w = D[name]
            if v.shape != w.shape or v.dtype != w.dtype or v.dimensions != w.dimensions:
                raise RuntimeError(f"{name}: shape, type or dims changed")
            if str({k: v.getncattr(k) for k in v.ncattrs()}) != str({k: w.getncattr(k) for k in w.ncattrs()}):
                raise RuntimeError(f"{name}: attributes changed")
            a, b = v[...], w[...]
            if not np.array_equal(a, b, equal_nan=a.dtype.kind == "f"):
                raise RuntimeError(f"{name}: values changed")
        if target_chunks(D) is not None:
            raise RuntimeError(f"still below the floor: {D[D.variable_id].chunking()}")


def repair_file(args):
    path, nccopy, repack, apply = args
    path = Path(path)
    try:
        with nc.Dataset(path) as ds:
            found = target_chunks(ds)
            old = ds[ds.variable_id].chunking() if found else None
        if found is None:
            return f"skip   {path.name}"
        dims, new = found
        what = f"data variable chunks {tuple(old)} -> {new} (4 MiB floor)"
        if not apply:
            return f"would  {path} ({what})"
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        tmp = path.with_name(path.name + f".{TAG}.{os.getpid()}.tmp")
        tmp.unlink(missing_ok=True)
        try:
            spec = ",".join(f"{d}/{n}" for d, n in zip(dims, new))
            proc = subprocess.run([nccopy, "-c", spec, str(path), str(tmp)], capture_output=True, text=True)
            if proc.returncode != 0:
                raise RuntimeError(f"nccopy rc={proc.returncode}: {(proc.stderr or proc.stdout).strip()}")
            with nc.Dataset(tmp, "r+") as ds:
                _identity(ds, stamp, what)
            _strip_underscore_attrs(tmp)
            _repack(tmp, repack)
            _check(path, tmp)
            shutil.copymode(path, tmp)
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)
        return f"done   {path.name} ({what})"
    except Exception as exc:
        return f"FAILED {path}: {type(exc).__name__}: {exc}"


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("member", type=Path, help=".../<source_id>/<experiment_id>/<variant_label> of a DRS tree")
    p.add_argument("--jobs", type=int, default=4)
    p.add_argument("--apply", action="store_true", help="change files; without it, only list what would change")
    p.add_argument("--all", action="store_true", help="check every file, not only the products known to be affected")
    p.add_argument("--cmip7repack", default=shutil.which("cmip7repack"), help="binary (default: from PATH)")
    p.add_argument("--nccopy", default=None, help="binary (default: next to $HDF5_PLUGIN_PATH, else PATH)")
    p.add_argument("--no-repack", action="store_true", help="skip cmip7repack (tests only)")
    args = p.parse_args(argv)

    member = args.member.resolve()
    if not member.is_dir():
        print(f"# {member}: not there (nothing published yet), skipped")
        return 0
    repack = None if args.no_repack else args.cmip7repack
    nccopy = nccopy_binary(args.nccopy)
    if args.apply and (nccopy is None or (not args.no_repack and not repack)):
        p.error("nccopy or cmip7repack not found; activate the production env or pass --nccopy/--cmip7repack")

    if args.all:
        files = sorted(member.rglob("*.nc"))
    else:
        files = sorted(f for product in KNOWN for f in member.joinpath(*product).glob("v*/*.nc"))
    work = [(str(f), nccopy, repack, args.apply) for f in files]
    failed = done = 0
    with ProcessPoolExecutor(max(1, args.jobs)) as pool:
        for line in pool.map(repair_file, work):
            if not line.startswith("skip"):
                print(line, flush=True)
            failed += line.startswith("FAILED")
            done += line.startswith(("done", "would"))
    verb = "repaired" if args.apply else "to repair"
    print(f"# {done} {verb}, {len(files) - done - failed} already right, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
