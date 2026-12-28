#!/usr/bin/env python3
"""Bring published HR files up to the two shared fixes taken from LR (pycmor e5cb3819, edf9c594).

What changed in the code, and what this script does to a file written before:

- Integer flag variables (basin) get the table's int_missing_value -999 as
  _FillValue and missing_value instead of the netCDF default -2147483647.
  cc-plugin-wcrp 2.4.0 ATTR004 fails the old value. HDF5 fixes a variable's
  fill value when it is created, so the file is rewritten next to the
  original with the same chunking and filters. Cells that held the old fill
  become -999, every other value stays bit-identical (checked). The copy is
  repacked with cmip7repack and renamed over the original.
- Monthly climatologies (tclm, pfull) stamp each month in the middle of that
  month of the window's middle year instead of at the midpoint of its
  climatology bounds, which put January of 1850-1984 in July 1917.
  cc-plugin-wcrp 2.4.0 TIME001 wants every value inside its own month. Only
  the time values change, in place: bounds, data and the cmip7repack packing
  stay (checked with check_cmip7_packing when it is on PATH).

A changed file gets a new tracking_id and creation_date and a history line
naming this script. Every check looks at the file itself, so files that are
right already are left alone and the script can run any number of times, also
while campaigns with the fixed code write more years.

Usage::

    repair_flag_fill_tclm.py <member dir> [--jobs 4] [--apply]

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
from pathlib import Path

import cftime
import netCDF4 as nc
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from repair_fesom_constants import _repack, _strip_underscore_attrs  # noqa: E402

TAG = "repair_flag_fill_tclm"
CODE = "edf9c594"
INT_MISSING = -999  # int_missing_value of the CMIP7 table headers


def product(member, path):
    """(region, frequency, variable, branding, grid) of a file in the DRS tree."""
    return path.relative_to(member).parts[:5]


def flag_fill_wrong(ds):
    """Whether the data variable is an integer flag variable whose fill is not -999."""
    v = ds[ds.variable_id]
    if v.dtype.kind not in "iu" or not ({"flag_values", "flag_meanings"} & set(v.ncattrs())):
        return False
    return any(a not in v.ncattrs() or int(v.getncattr(a)) != INT_MISSING for a in ("_FillValue", "missing_value"))


def tclm_stamps(ds):
    """The time values the fixed code writes, or None when the file has them already.

    pycmor.std_lib.files._ensure_climatology_bounds: month m of the window
    first..last has bounds first-m-01 .. last-(m+1)-01 and is stamped halfway
    through month m of the year first + (last - first) // 2.
    """
    if "time" not in ds.variables or "climatology" not in ds["time"].ncattrs():
        return None
    t = ds["time"]
    calendar = getattr(t, "calendar", "standard")
    bnds = cftime.num2date(ds[t.climatology][:], t.units, calendar)
    new = []
    for start, end in bnds:
        m, first = start.month, start.year
        last = end.year - 1 if m == 12 else end.year
        mid = first + (last - first) // 2
        a = cftime.datetime(mid, m, 1, calendar=calendar)
        b = (
            cftime.datetime(mid + 1, 1, 1, calendar=calendar)
            if m == 12
            else cftime.datetime(mid, m + 1, 1, calendar=calendar)
        )
        lo, hi = cftime.date2num([a, b], t.units, calendar)
        new.append(lo + (hi - lo) / 2)
    new = np.asarray(new, dtype=t.dtype)
    old = np.asarray(t[:], dtype=t.dtype)
    return None if np.allclose(old, new, rtol=0, atol=1e-6) else new


def _identity(ds, stamp, what):
    ds.tracking_id = f"hdl:21.14107/{uuid.uuid4()}"
    ds.creation_date = stamp
    history = getattr(ds, "history", "")
    line = f"{stamp}: {TAG}.py (pycmor {CODE}): {what}"
    ds.history = line + ("\n" + history if history else "")


def _copy_refilled(src, dst):
    """src -> dst with the flag variable's fill and missing_value set to -999.

    Values are copied as stored; cells holding the old fill become -999.
    Chunking and filters stay those of the original.
    """
    with nc.Dataset(src) as S, nc.Dataset(dst, "w", format=S.data_model) as D:
        S.set_auto_maskandscale(False)
        target = S.variable_id
        D.setncatts({k: S.getncattr(k) for k in S.ncattrs()})
        for name, dim in S.dimensions.items():
            D.createDimension(name, None if dim.isunlimited() else len(dim))
        for name, v in S.variables.items():
            filt = v.filters() or {}
            kw = {
                "endian": v.endian(),
                "shuffle": bool(filt.get("shuffle")),
                "fletcher32": bool(filt.get("fletcher32")),
            }
            chunking = v.chunking()
            if chunking == "contiguous":
                kw["contiguous"] = True
            elif chunking is not None:
                kw["chunksizes"] = chunking
            if filt.get("zlib"):
                kw.update(zlib=True, complevel=filt.get("complevel") or 4)
            old_fill = v.getncattr("_FillValue") if "_FillValue" in v.ncattrs() else None
            fill = INT_MISSING if name == target else (False if old_fill is None else old_fill)
            out = D.createVariable(name, v.datatype, v.dimensions, fill_value=fill, **kw)
            out.set_auto_maskandscale(False)
            out.setncatts({k: v.getncattr(k) for k in v.ncattrs() if not k.startswith("_")})
            data = v[...]
            if name == target:
                out.missing_value = np.asarray(INT_MISSING, v.dtype)
                if old_fill is not None:
                    data = np.where(data == old_fill, np.asarray(INT_MISSING, v.dtype), data)
            out[...] = data


def _check_refilled(src, dst, skip=()):
    """Every value as before except old fills, which are -999; attributes -999."""
    with nc.Dataset(src) as S, nc.Dataset(dst) as D:
        S.set_auto_maskandscale(False)
        D.set_auto_maskandscale(False)
        for name, v in S.variables.items():
            w = D[name]
            if v.shape != w.shape or v.dtype != w.dtype:
                raise RuntimeError(f"{name}: shape or type changed")
            if name in skip:
                continue
            a, b = v[...], w[...]
            if name == S.variable_id:
                if int(w.getncattr("_FillValue")) != INT_MISSING or int(w.missing_value) != INT_MISSING:
                    raise RuntimeError(f"{name}: fill is not {INT_MISSING}")
                old = v.getncattr("_FillValue") if "_FillValue" in v.ncattrs() else None
                was_fill = (a == old) if old is not None else np.zeros(a.shape, bool)
                if not np.array_equal(a[~was_fill], b[~was_fill]) or not np.all(b[was_fill] == INT_MISSING):
                    raise RuntimeError(f"{name}: values changed")
            elif not np.array_equal(a, b, equal_nan=a.dtype.kind == "f"):
                raise RuntimeError(f"{name}: values changed")


def _packed(path, checker):
    if checker is None:
        return True
    return subprocess.run([checker, str(path)], capture_output=True).returncode == 0


def repair_file(args):
    path, member, repack, checker, apply = args
    path, member = Path(path), Path(member)
    try:
        with nc.Dataset(path) as ds:
            refill = flag_fill_wrong(ds)
            stamps = tclm_stamps(ds) if "tclm" in product(member, path)[3] else None
        if not refill and stamps is None:
            return f"skip   {path.name}"
        what = []
        if refill:
            what.append(f"flag fill -2147483647 -> {INT_MISSING}")
        if stamps is not None:
            what.append("climatology months stamped mid-month in the window's middle year")
        what = "; ".join(what)
        if not apply:
            return f"would  {path} ({what})"
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if stamps is not None and not refill:
            packed_before = _packed(path, checker)
            with nc.Dataset(path, "r+") as ds:
                ds["time"][:] = stamps
                _identity(ds, stamp, what)
            with nc.Dataset(path) as ds:
                if tclm_stamps(ds) is not None:
                    raise RuntimeError("time values did not take")
            if packed_before and not _packed(path, checker):
                raise RuntimeError("check_cmip7_packing fails after the edit; run cmip7repack -o on it")
            return f"done   {path.name} ({what})"
        tmp = path.with_name(path.name + f".{TAG}.{os.getpid()}.tmp")
        tmp.unlink(missing_ok=True)
        try:
            _copy_refilled(path, tmp)
            with nc.Dataset(tmp, "r+") as ds:
                if stamps is not None:
                    ds["time"][:] = stamps
                _identity(ds, stamp, what)
            _strip_underscore_attrs(tmp)
            _repack(tmp, repack)
            _check_refilled(path, tmp, skip=() if stamps is None else ("time",))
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
    p.add_argument("--cmip7repack", default=shutil.which("cmip7repack"), help="binary (default: from PATH)")
    p.add_argument("--check-packing", default=shutil.which("check_cmip7_packing"), help="binary (default: from PATH)")
    p.add_argument("--no-repack", action="store_true", help="skip cmip7repack (tests only)")
    args = p.parse_args(argv)

    member = args.member.resolve()
    if not member.is_dir():
        print(f"# {member}: not there (nothing published yet), skipped")
        return 0
    repack = None if args.no_repack else args.cmip7repack
    if args.apply and not args.no_repack and not repack:
        p.error("cmip7repack not found; activate the production env or pass --cmip7repack")

    # Only these products can need it: fx (the flag variables) and the tclm climatologies.
    files = [
        str(f)
        for f in sorted(member.rglob("*.nc"))
        if product(member, f)[1] == "fx" or product(member, f)[3].startswith("tclm")
    ]
    work = [(f, str(member), repack, args.check_packing, args.apply) for f in files]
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
