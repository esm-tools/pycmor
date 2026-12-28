#!/usr/bin/env python3
"""Take the coarse woody debris out of published HR litter pools (pycmor ca46b966).

CMIPoutput.cpp adds the coarse woody debris to cLitter, cLitterSurf and
cLitterCwd alike, and to nLitter, nLitterSurf and nLitterCwd for nitrogen,
but CMIP7 litter "is distinct from coarse wood debris". ca46b966 subtracts the
Cwd table when cmorizing. This does the same to monthly files already
written: new = max(table - Cwd table, 0) from the LPJ-GUESS output of the same
period, BitGroom with the file's quantization_nsd, fill values left alone.

Each file is checked against the raw tables first. It is repaired only where
the published values equal the litter table (within the table rounding and
BitGroom) at every LPJ-GUESS cell and are missing everywhere else; a file
that equals the table minus the debris already is left alone; anything else
fails. After the change Litter = LitterSurf + LitterSubSurf must hold to the
table rounding.

The change is made in a copy, checked with check_cmip7_packing (repacked with
cmip7repack if that fails), compared bit for bit with the intended values and
renamed over the original. The file gets a new tracking_id and creation_date
and a history line naming this script.

Usage::

    repair_litter_cwd.py <member dir> --run-root <run> [--years 1850-1859] [--jobs 4] [--apply]

Without ``--apply`` it only lists what it would do.
"""

import argparse
import datetime
import os
import re
import shutil
import subprocess
import sys
import uuid
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import netCDF4 as nc
import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

sys.path.insert(0, str(Path(__file__).resolve().parent))
from repair_fesom_constants import _in_years, _repack, years_of  # noqa: E402

TAG = "repair_litter_cwd"
CODE = "ca46b966"
POOLS = {
    "cLitter": ("cLitterCwd", "cLitterSubSurf", "cLitterSurf"),
    "cLitterSurf": ("cLitterCwd", None, None),
    "nLitter": ("nLitterCwd", "nLitterSubSurf", "nLitterSurf"),
    "nLitterSurf": ("nLitterCwd", None, None),
}
ROUND = {"c": 1.5e-4, "n": 1.5e-6}  # the tables carry 4 (carbon) and 6 (nitrogen) decimals
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
WHAT = (
    "coarse woody debris (the Cwd table) taken out of the litter pool; CMIP7 litter is distinct from coarse wood debris"
)


def product(member, path):
    return path.relative_to(member).parts[:5]


def leg_dir(run_root, year):
    for d in sorted((Path(run_root) / "outdata" / "lpj_guess").glob("*-*")):
        m = re.fullmatch(r"(\d{4,})0101-(\d{4,})1231", d.name)
        if m and int(m[1]) <= year <= int(m[2]):
            return d / "run1"
    raise FileNotFoundError(f"no LPJ-GUESS period directory for {year} in {run_root}")


def table(leg, name, year):
    t = pd.read_csv(leg / f"{name}_monthly.out", sep=r"\s+")
    t = t[t["Year"] == year]
    if t.duplicated(["Lon", "Lat"]).any() or t.empty:
        raise ValueError(f"{name}: {len(t)} rows for {year}, or duplicate cells")
    return t.set_index(["Lon", "Lat"])[MONTHS]


def unit(lon, lat):
    lo, la = np.radians(np.asarray(lon, "f8")), np.radians(np.asarray(lat, "f8"))
    return np.column_stack([np.cos(la) * np.cos(lo), np.cos(la) * np.sin(lo), np.sin(la)])


def bitgroom(x, nsd, valid):
    """netCDF-C BitGroom for float32; values where ``valid`` is False stay as they are."""
    keep = int(np.ceil(nsd * np.log2(10.0))) + 1
    low = np.uint32((1 << (23 - keep)) - 1)
    u = np.ascontiguousarray(x, dtype="f4").copy().view("u4").ravel()
    ok = valid.ravel() & np.isfinite(u.view("f4"))
    idx = np.arange(u.size)
    u[ok & (idx % 2 == 0)] &= ~low
    u[ok & (idx % 2 == 1)] |= low
    return u.view("f4").reshape(np.shape(x))


def file_year(path):
    span = years_of(path)
    if span is None or span[0] != span[1]:
        raise ValueError(f"not a one-year file: {path.name}")
    return span[0]


def new_values(path, run_root, variable):
    """(old, new float32 array, valid mask, state, note)."""
    year = file_year(path)
    leg = leg_dir(run_root, year)
    cwd_name, sub_name, surf_name = POOLS[variable]
    raw = table(leg, variable, year)
    cwd = table(leg, cwd_name, year).reindex(raw.index)
    if cwd.isna().any().any():
        raise ValueError(f"{cwd_name} lacks cells of {variable}")
    r, c = raw.to_numpy().T, cwd.to_numpy().T  # (12, cell)
    tol_round = ROUND[variable[0]]
    want = r - c
    if want.min() < -tol_round:
        raise ValueError(f"{variable} minus {cwd_name} down to {want.min():.4g}")
    want = np.maximum(want, 0.0)
    if sub_name:
        surf = table(leg, surf_name, year).reindex(raw.index).to_numpy().T
        sub = table(leg, sub_name, year).reindex(raw.index).to_numpy().T
        err = np.abs(want - (np.maximum(surf - c, 0.0) + sub)).max()
        if err > 2 * tol_round:
            raise ValueError(f"{variable} - {cwd_name} != {surf_name} - {cwd_name} + {sub_name} (max {err:.2g})")
    with nc.Dataset(path) as ds:
        v = ds[variable]
        v.set_auto_maskandscale(False)
        old = v[:]
        fill = v.getncattr("_FillValue")
        nsd = int(v.getncattr("quantization_nsd"))
        plon, plat = np.mod(ds["longitude"][:], 360.0), ds["latitude"][:]
    rlon = np.mod(raw.index.get_level_values("Lon").to_numpy(), 360.0)
    rlat = raw.index.get_level_values("Lat").to_numpy()
    dist, idx = cKDTree(unit(plon, plat)).query(unit(rlon, rlat))
    if len(set(idx)) != len(idx) or np.degrees(dist.max()) > 1e-3:
        raise ValueError("LPJ-GUESS cells do not map onto distinct published cells")
    land = np.zeros(old.shape[-1], bool)
    land[idx] = True
    if not (old[:, ~land] == fill).all():
        raise ValueError("published values outside the LPJ-GUESS cells")
    pub = old[:, idx].astype("f8")
    # clip_small_negatives zeroes |x| <= 1e-10, BitGroom keeps nsd digits
    tol = tol_round * 1e-3 + 2.0 * 10.0 ** (1 - nsd) * np.abs(r)
    if np.all(np.abs(pub - want) <= tol_round * 1e-3 + 2.0 * 10.0 ** (1 - nsd) * np.abs(want)):
        return old, None, None, "right", ""
    if not np.all(np.abs(pub - r) <= tol):
        worst = float(np.abs(pub - r).max())
        raise ValueError(f"published values are neither the table nor the table minus {cwd_name} (max {worst:.3g})")
    new = old.copy()
    new[:, idx] = want.astype("f4")
    valid = np.zeros(old.shape, bool)
    valid[:, idx] = True
    new = bitgroom(new, nsd, valid)
    share = float(c.sum() / max(r.sum(), 1e-30))
    return old, new, valid, "repair", f"{cwd_name} share {share:.3f}"


def _replace(path, variable, new, checker, binary):
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    tmp = path.with_name(path.name + f".{TAG}.{os.getpid()}.tmp")
    tmp.unlink(missing_ok=True)
    try:
        shutil.copyfile(path, tmp)
        with nc.Dataset(tmp, "r+") as ds:
            v = ds[variable]
            v.set_auto_maskandscale(False)
            v[:] = new
            old_id = ds.tracking_id
            ds.tracking_id = f"hdl:21.14107/{uuid.uuid4()}"
            ds.creation_date = stamp
            history = getattr(ds, "history", "")
            line = f"{stamp}: {TAG}.py (pycmor {CODE}): {WHAT}"
            ds.history = line + ("\n" + history if history else "")
        if checker and subprocess.run([checker, str(tmp)], capture_output=True).returncode != 0:
            _repack(tmp, binary)
            if subprocess.run([checker, str(tmp)], capture_output=True).returncode != 0:
                raise RuntimeError("check_cmip7_packing fails after cmip7repack")
        with nc.Dataset(path) as S, nc.Dataset(tmp) as D:
            S.set_auto_maskandscale(False)
            D.set_auto_maskandscale(False)
            if D.tracking_id == old_id:
                raise RuntimeError("tracking_id unchanged")
            if not np.array_equal(D[variable][:].view("u4"), new.view("u4")):
                raise RuntimeError("written values are not the intended ones")
            for name, a in S.variables.items():
                if name != variable and not np.array_equal(a[...], D[name][...], equal_nan=a.dtype.kind == "f"):
                    raise RuntimeError(f"{name}: values changed")
        shutil.copymode(path, tmp)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def repair_file(args):
    path, member, run_root, apply, checker, binary = args
    path = Path(path)
    variable = product(Path(member), path)[2]
    try:
        with nc.Dataset(path) as ds:
            if f"{TAG}.py" in str(getattr(ds, "history", "")):
                return f"skip   {path.name} (already repaired)"
        old, new, valid, state, note = new_values(path, run_root, variable)
        if state == "right":
            return f"skip   {path.name} (no coarse woody debris in it)"
        if not apply:
            return f"would  {path} ({note})"
        _replace(path, variable, new, checker, binary)
        return f"done   {path.name} ({note})"
    except Exception as exc:  # noqa: BLE001
        return f"FAILED {path}: {type(exc).__name__}: {exc}"


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("member", type=Path)
    p.add_argument("--run-root", required=True, type=Path)
    p.add_argument("--years", help="first-last (default: every file)")
    p.add_argument("--jobs", type=int, default=4)
    p.add_argument("--apply", action="store_true")
    p.add_argument("--only", type=Path, help="one published file under the member")
    p.add_argument("--cmip7repack", default=shutil.which("cmip7repack"))
    p.add_argument("--check-cmip7-packing", default=shutil.which("check_cmip7_packing"))
    p.add_argument("--no-repack", action="store_true", help="skip packing check and cmip7repack (tests only)")
    args = p.parse_args(argv)
    member = args.member.resolve()
    if not member.is_dir():
        print(f"# {member}: not there (nothing published yet), skipped")
        return 0
    checker, binary = (None, None) if args.no_repack else (args.check_cmip7_packing, args.cmip7repack)
    if args.apply and not args.no_repack and not (checker and binary):
        p.error("cmip7repack or check_cmip7_packing not found; activate the production env")
    years = tuple(int(y) for y in args.years.split("-")) if args.years else None
    files = []
    for variable in POOLS:
        for f in sorted((member / "glb" / "mon" / variable / "tavg-u-hxy-lnd").glob("*/v*/*.nc")):
            if _in_years(f, years, False) and (args.only is None or f.resolve() == args.only.resolve()):
                files.append(str(f))
    print(f"# {member}: {len(files)} file(s)", flush=True)
    bad = done = skipped = 0
    work = [(f, str(member), str(args.run_root), args.apply, checker, binary) for f in files]
    with ProcessPoolExecutor(max(1, args.jobs)) as pool:
        for line in pool.map(repair_file, work):
            print(line, flush=True)
            bad += line.startswith("FAILED")
            done += line.startswith(("done", "would"))
            skipped += line.startswith("skip")
    print(f"# {done} {'repaired' if args.apply else 'to repair'}, {skipped} already right, {bad} failed")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
