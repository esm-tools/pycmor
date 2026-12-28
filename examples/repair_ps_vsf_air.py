#!/usr/bin/env python3
"""Bring published HR files up to e2aac135, 08c1b6bc and 79d3c79d (ps, vsf, "where air").

What changed in the code, and what this script does to a file written before:

- ps on model levels (mon ta, hus, hur, cl, cli, clw and day cl, pfull at
  tavg-al-hxy-u): it held the 6-hourly instant nearest to each time stamp
  instead of the interval mean, because set_time_bounds cannot keep time_bnds
  on a DataArray. It is now the mean of every hourly record of
  atmos_1h_sfc_sp in the interval. Only ps changes, in place.
- vsf: FESOM virtsalt is m s-1 psu; the mass flux needs density_0 * 1e-3 =
  1.030. The published values are multiplied by 1.030 (BitGroom as before).
- Pressure-level products with the -air branding (tavg-p19, tpt-p3, tpt-p7h,
  and the single levels tavg-700hPa, tavg-500hPa) say "where air" in their
  cell_methods, but OpenIFS extrapolates below the ground. Levels below the
  surface become the fill value: snapshots with the instantaneous sp of the
  same stamp, means where the level lies below the interval-mean sp (the
  remapped daily/monthly sp on g129, the hourly sp on g122). Every other value
  stays bit-identical (checked), and nothing at or above 400 hPa is masked.

Each check looks at the file itself where it can. ps is repaired only where
it equals the nearest 6-hourly instant and is left alone where it is the
hourly mean already; anything else fails. A where-air file is masked only if
it has values below the ground. vsf cannot be told apart from its values on
the regridded g131, so it goes by ``--written-before`` (the time the campaign
was repinned to the fixed code) as in repair_fesom_constants.py; on g130 the
values are compared with the raw virtsalt as well.

A changed file is copied next to the original, changed in the copy, checked
with check_cmip7_packing (repacked with cmip7repack if that fails), compared
with the original and renamed over it. It gets a new tracking_id and
creation_date and a history line naming this script.

Usage::

    repair_ps_vsf_air.py <member dir> --run-root <run> --written-before 2026-12-29T10:00 \
        [--years 1850-1859] [--jobs 4] [--apply]

<member dir> is ``.../<source_id>/<experiment_id>/<variant_label>`` of the DRS
tree, <run> the model run the campaign reads (``run_root`` in campaign.yaml).
Without ``--apply`` it only lists what it would do.
"""

import argparse
import calendar
import datetime
import os
import re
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
from repair_fesom_constants import _check, _copy, _in_years, _repack, _strip_underscore_attrs, years_of  # noqa: E402

TAG = "repair_ps_vsf_air"
CODE = "79d3c79d"
PS = {("mon", v, "tavg-al-hxy-u", "g122") for v in ("ta", "hus", "hur", "cl", "cli", "clw")} | {
    ("day", v, "tavg-al-hxy-u", "g122") for v in ("cl", "pfull")
}
VSF = {("mon", "vsf", "tavg-u-hxy-sea", g) for g in ("g130", "g131")}
VSF_FACTOR = 1.030  # FESOM density_0 * 1e-3
AIR = re.compile(r"^(tavg|tpt)-(p\d+[a-z]*|\d+hPa)-hxy-air$")
POINT = {"3hr": "atmos_3h_pt_sp", "6hr": "atmos_6h_pt_sp"}
REGULAR = {"day": "atm_remapped_1d_sp", "mon": "atm_remapped_1m_sp"}
EPOCH = "seconds since 1850-01-01 00:00:00"
WHAT = {
    "ps": "ps recomputed as the mean of the hourly atmos_1h_sfc_sp over the time bounds; it held the nearest 6-hourly instant",
    "vsf": "vsf multiplied by density_0 * 1e-3 = 1.030; FESOM virtsalt is m s-1 psu",
    "air": "pressure levels below the surface set to missing (cell_methods 'where air'); OpenIFS extrapolates below the ground",
}


def product(member, path):
    """(region, frequency, variable, branding, grid) of a file in the DRS tree."""
    return path.relative_to(member).parts[:5]


def kind_of(key):
    _, frequency, variable, branding, grid = key
    if (frequency, variable, branding, grid) in PS:
        return "ps"
    if (frequency, variable, branding, grid) in VSF:
        return "vsf"
    if AIR.match(branding):
        return "air"
    return None


def seconds(var, values=None):
    """Seconds since 1850 (proleptic Gregorian, which equals gregorian after 1582)."""
    v = np.asarray(var[:] if values is None else values)
    cal = getattr(var, "calendar", "standard")
    dates = cftime.num2date(v, var.units, cal)
    cal = "proleptic_gregorian" if cal in ("standard", "gregorian") else cal
    return np.asarray(cftime.date2num(dates, EPOCH, cal), dtype="f8")


def year_start(year):
    return float(cftime.date2num(cftime.DatetimeProlepticGregorian(year, 1, 1), EPOCH, "proleptic_gregorian"))


def month_starts(year):
    t = [cftime.DatetimeProlepticGregorian(year, m, 1) for m in range(1, 13)]
    t.append(cftime.DatetimeProlepticGregorian(year + 1, 1, 1))
    return np.asarray(cftime.date2num(t, EPOCH, "proleptic_gregorian"), dtype="f8")


def file_year(path):
    span = years_of(path)
    if span is None:
        raise ValueError(f"no year in {path.name}")
    if span[0] == span[1]:
        return span[0]
    # snapshot files run to 1 January 00:00 of the next year
    if span[1] == span[0] + 1 and path.name.rsplit("-", 1)[1].startswith(f"{span[1]}01010000"):
        return span[0]
    raise ValueError(f"not a one-year file: {path.name}")


class Raw:
    """Surface pressure of one model year, read lazily and once per process."""

    def __init__(self, run_root, year):
        self.oifs = Path(run_root) / "outdata" / "oifs"
        self.fesom = Path(run_root) / "outdata" / "fesom"
        self.year = year
        self._hourly = None
        self._streams = {}

    def path(self, stream):
        p = self.oifs / f"{stream}_{self.year}-{self.year}.nc"
        if not p.exists():
            raise FileNotFoundError(p)
        return p

    def hourly(self):
        """(daily means (ndays, cell), monthly means (12, cell), lat, lon) of atmos_1h_sfc_sp."""
        if self._hourly is None:
            ndays = 366 if calendar.isleap(self.year) else 365
            with nc.Dataset(self.path("atmos_1h_sfc_sp")) as d:
                b = seconds(d["time_centered"], d["time_centered_bounds"][:])
                start = b[:, 0] - year_start(self.year)
                if not np.allclose(b[:, 1] - b[:, 0], 3600.0) or not np.allclose(start, np.arange(len(start)) * 3600.0):
                    raise ValueError("atmos_1h_sfc_sp is not every hour of the year from 1 January 00:00")
                if len(start) != 24 * ndays:
                    raise ValueError(f"atmos_1h_sfc_sp has {len(start)} hours, the year {24 * ndays}")
                sp = d["sp"]
                sums = np.zeros((ndays, sp.shape[1]), "f8")
                for day0 in range(0, ndays, 10):
                    day1 = min(ndays, day0 + 10)
                    block = np.ma.filled(sp[24 * day0 : 24 * day1], np.nan).astype("f8")
                    sums[day0:day1] = block.reshape(day1 - day0, 24, -1).sum(1)
                lat, lon = d["lat"][:], np.mod(d["lon"][:], 360.0)
            edges = ((month_starts(self.year) - year_start(self.year)) / 86400.0).round().astype(int)
            mon = np.stack([sums[a:b].sum(0) / (24.0 * (b - a)) for a, b in zip(edges[:-1], edges[1:])])
            self._hourly = (sums / 24.0, mon, lat, lon)
        return self._hourly

    def stream(self, stream):
        """(times in seconds, sp variable reader, lat, lon, regular) of a stream; data read on demand."""
        if stream not in self._streams:
            with nc.Dataset(self.path(stream)) as d:
                t = seconds(d["time_counter"])
                regular = d["sp"].dimensions[1:] == ("lat", "lon")
                lat, lon = d["lat"][:], np.mod(d["lon"][:], 360.0)
            self._streams[stream] = (t, regular, lat, lon)
        return self._streams[stream]

    def records(self, stream, index):
        with nc.Dataset(self.path(stream)) as d:
            return np.ma.filled(d["sp"][index], np.nan).astype("f8")


def interval_index(lo, hi, year, frequency):
    """Day of year or month index of a [lo, hi) interval; raises if it is not one."""
    if frequency == "day":
        i = (lo - year_start(year)) / 86400.0
        if abs(hi - lo - 86400.0) > 1 or abs(i - round(i)) > 1e-6:
            raise ValueError("time bounds are not whole days")
        return int(round(i))
    edges = month_starts(year)
    i = int(np.argmin(np.abs(edges[:-1] - lo)))
    if abs(edges[i] - lo) > 1 or abs(edges[i + 1] - hi) > 1:
        raise ValueError("time bounds are not calendar months")
    return i


def regular_index(plat, plon, rlat, rlon):
    ilat = np.array([int(np.argmin(np.abs(rlat - x))) for x in plat])
    ilon = np.array([int(np.argmin(np.abs(rlon - x))) for x in np.mod(plon, 360.0)])
    if np.abs(rlat[ilat] - plat).max() > 1e-3 or np.abs(rlon[ilon] - np.mod(plon, 360.0)).max() > 1e-3:
        raise ValueError("regular grid does not match the raw surface pressure")
    return ilat, ilon


def same_cells(plat, plon, rlat, rlon):
    if np.shape(plat) != np.shape(rlat):
        raise ValueError(f"{np.size(plat)} published cells, {np.size(rlat)} raw cells")
    dlon = np.abs(np.mod(np.mod(plon, 360.0) - rlon + 180.0, 360.0) - 180.0)
    if np.abs(plat - rlat).max() > 1e-3 or dlon.max() > 1e-3:
        raise ValueError("native cells are not in the raw order")


def _stamp():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _identity(ds, stamp, what):
    ds.tracking_id = f"hdl:21.14107/{uuid.uuid4()}"
    ds.creation_date = stamp
    history = getattr(ds, "history", "")
    line = f"{stamp}: {TAG}.py (pycmor {CODE}): {what}"
    ds.history = line + ("\n" + history if history else "")


def _packed(tmp, checker, binary):
    """check_cmip7_packing on the changed copy; cmip7repack it if that fails."""
    if checker is None:
        return
    if subprocess.run([checker, str(tmp)], capture_output=True, text=True).returncode == 0:
        return
    _repack(tmp, binary)
    proc = subprocess.run([checker, str(tmp)], capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"check_cmip7_packing fails after cmip7repack: {(proc.stdout or proc.stderr).strip()}")


def _horizontal(pub, var):
    la, lo = ("lat", "lon") if "lat" in pub.dimensions else ("latitude", "longitude")
    return pub[la][:], pub[lo][:], la in var.dimensions


# ---------------------------------------------------------------- ps


def ps_new(path, raw, frequency):
    """(old ps, new ps, 'repair'|'right')."""
    with nc.Dataset(path) as pub:
        p = pub["ps"]
        p.set_auto_maskandscale(False)
        old = p[:].astype("f8")
        tb = seconds(pub["time"], pub["time_bnds"][:])
        tt = seconds(pub["time"])
        plat, plon = pub["latitude"][:], pub["longitude"][:]
    day, mon, rlat, rlon = raw.hourly()
    same_cells(plat, plon, rlat, rlon)
    means = day if frequency == "day" else mon
    new = np.stack([means[interval_index(lo, hi, raw.year, frequency)] for lo, hi in tb])
    if np.abs(old - new).max() <= 1.0:
        return old, new, "right"
    t6 = raw.stream("atmos_6h_pt_sp")[0]
    near = np.abs(t6[None, :] - tt[:, None]).argmin(1)
    if np.abs(t6[near] - tt).max() > 3 * 3600 + 1:
        raise ValueError("no 6-hourly instant near the time stamps")
    inst = raw.records("atmos_6h_pt_sp", sorted(set(near.tolist())))
    inst = inst[np.searchsorted(sorted(set(near.tolist())), near)]
    dif = np.abs(old - inst).max()
    if dif > 0.5:
        raise ValueError(f"ps is neither the hourly mean nor the nearest 6-hourly instant (max diff {dif:.1f} Pa)")
    return old, new, "repair"


def repair_ps(path, raw, frequency, apply, tools):
    old, new, state = ps_new(path, raw, frequency)
    if state == "right":
        return f"skip   {path.name} (ps is the hourly mean)"
    note = f"ps rms change {np.sqrt(np.mean((new - old) ** 2)):.0f} Pa, max {np.abs(new - old).max():.0f} Pa"
    if not apply:
        return f"would  {path} ({note})"
    new = new.astype("f4")

    def change(ds):
        ds["ps"].set_auto_maskandscale(False)
        ds["ps"][:] = new

    def check(S, D):
        D["ps"].set_auto_maskandscale(False)
        if not np.array_equal(D["ps"][:], new):
            raise RuntimeError("ps: written values are not the intended ones")
        _same_except(S, D, "ps")

    _replace(path, change, check, WHAT["ps"], tools)
    return f"done   {path.name} ({note})"


# ---------------------------------------------------------------- air


def air_setup(pub, var, raw, branding, frequency, grid):
    """(pressure per level in Pa, scalar level?, function i, j -> surface pressure of records i:j)."""
    level = next((d for d in var.dimensions if d.startswith("plev")), None)
    if level is None:
        if var.dimensions[0] != "time" or "plev" not in pub.variables or pub["plev"].ndim != 0:
            raise ValueError(f"unexpected dimensions {var.dimensions} without a scalar plev")
        level = "plev"
    elif var.dimensions[:2] != ("time", level):
        raise ValueError(f"unexpected dimensions {var.dimensions}")
    scale = {"Pa": 1.0, "hPa": 100.0}[pub[level].units.strip()]
    p = np.atleast_1d(pub[level][...]).astype("f8") * scale
    scalar = pub[level].ndim == 0
    plat, plon, regular = _horizontal(pub, var)
    tt = seconds(pub["time"])
    if branding.startswith("tpt"):
        stream = POINT[frequency]
        t, sregular, rlat, rlon = raw.stream(stream)
        index = {round(x): i for i, x in enumerate(t)}
        missing = [x for x in tt if round(x) not in index]
        if missing:
            raise ValueError(f"{len(missing)} stamps without instantaneous surface pressure in {stream}")
        rec = np.array([index[round(x)] for x in tt])

        def get(i, j):
            return raw.records(stream, rec[i:j].tolist())

    elif grid == "g129":
        stream = REGULAR[frequency]
        t, sregular, rlat, rlon = raw.stream(stream)
        tb = seconds(pub["time"], pub["time_bnds"][:])
        rec = []
        for lo, hi in tb:
            inside = np.flatnonzero((t >= lo) & (t < hi))
            if len(inside) != 1:
                raise ValueError(f"{len(inside)} {stream} records in an interval, expected 1")
            rec.append(int(inside[0]))
        rec = np.array(rec)

        def get(i, j):
            return raw.records(stream, rec[i:j].tolist())

    else:
        day, mon, rlat, rlon = raw.hourly()
        sregular = False
        tb = seconds(pub["time"], pub["time_bnds"][:])
        means = day if frequency == "day" else mon
        rec = np.array([interval_index(lo, hi, raw.year, frequency) for lo, hi in tb])

        def get(i, j):
            return means[rec[i:j]]

    if regular != sregular:
        raise ValueError("published and raw surface pressure grids differ in kind")
    if regular:
        ilat, ilon = regular_index(plat, plon, rlat, rlon)
        identity = np.array_equal(ilat, np.arange(len(rlat))) and np.array_equal(ilon, np.arange(len(rlon)))

        def ps_of(i, j):
            x = get(i, j)
            return x if identity else x[:, ilat][:, :, ilon]

    else:
        same_cells(plat, plon, rlat, rlon)
        ps_of = get
    if (p <= 40000.0).all():
        raise ValueError("every level is at or above 400 hPa; nothing to mask")
    return p, scalar, ps_of


def _below(p, scalar, ps, shape):
    """Boolean of the data block's shape: level below the surface."""
    if scalar:
        return np.broadcast_to(p[0] > ps, shape)
    return p.reshape((1, -1) + (1,) * (len(shape) - 2)) > ps[:, None]


def _time_blocks(n, per_record):
    step = max(1, int(5e7 // max(1, per_record)))
    return [(i, min(n, i + step)) for i in range(0, n, step)]


def repair_air(path, raw, key, apply, tools):
    _, frequency, variable, branding, grid = key
    with nc.Dataset(path) as pub:
        var = pub[variable]
        var.set_auto_maskandscale(False)
        fill = np.asarray(var.getncattr("_FillValue"), var.dtype)
        p, scalar, ps_of = air_setup(pub, var, raw, branding, frequency, grid)
        guard = p <= 40000.0
        shape = var.shape
        blocks = _time_blocks(shape[0], int(np.prod(shape[1:])))
        count, per_level = 0, np.zeros(len(p), "i8")
        for i, j in blocks:
            data = var[i:j]
            below = _below(p, scalar, ps_of(i, j), data.shape)
            if not scalar and below[:, guard].any():
                raise ValueError("a level at or above 400 hPa would be masked")
            hit = below & (data != fill)
            count += int(hit.sum())
            per_level += hit.sum(axis=tuple(k for k in range(hit.ndim) if k != 1)) if not scalar else [hit.sum()]
    if count == 0:
        return f"skip   {path.name} (nothing below the ground)"
    total = shape[0] * int(np.prod(shape[2:] if not scalar else shape[1:]))
    levels = ", ".join(f"{q / 100:.0f} hPa {100 * n / total:.1f}%" for q, n in zip(p, per_level) if n)
    note = f"{count} values below ground ({levels})"
    if not apply:
        return f"would  {path} ({note})"

    def change(ds):
        v = ds[variable]
        v.set_auto_maskandscale(False)
        for i, j in blocks:
            data = v[i:j]
            below = _below(p, scalar, ps_of(i, j), data.shape)
            if (below & (data != fill)).any():
                v[i:j] = np.where(below, fill, data)

    def check(S, D):
        a, b = S[variable], D[variable]
        a.set_auto_maskandscale(False)
        b.set_auto_maskandscale(False)
        for i, j in blocks:
            x, y = a[i:j], b[i:j]
            below = _below(p, scalar, ps_of(i, j), x.shape)
            if not np.array_equal(x[~below], y[~below]):
                raise RuntimeError(f"{variable}: a value above the ground changed")
            if not np.all(y[below] == fill):
                raise RuntimeError(f"{variable}: a value below the ground is not the fill value")
        _same_except(S, D, variable)

    _replace(path, change, check, WHAT["air"], tools)
    return f"done   {path.name} ({note})"


# ---------------------------------------------------------------- vsf


def vsf_state(path, raw, grid):
    """'repair' or 'right' for a g130 file (compared with the raw virtsalt); None on g131."""
    if grid != "g130":
        return None
    with nc.Dataset(path) as pub, nc.Dataset(raw.fesom / f"virtsalt.fesom.{raw.year}.nc") as r:
        v = pub["vsf"]
        v.set_auto_maskandscale(False)
        old = v[:].astype("f8")
        fill = v.getncattr("_FillValue")
        ref = np.ma.filled(r["virtsalt"][:], np.nan).astype("f8")
    if ref.shape != old.shape:
        raise ValueError(f"vsf {old.shape} vs raw virtsalt {ref.shape}")
    ok = (old != fill) & np.isfinite(ref) & (np.abs(ref) > 1e-12)
    ratio = np.median(old[ok] / ref[ok])
    if abs(ratio - 1.0) < 1e-4:
        return "repair"
    if abs(ratio - VSF_FACTOR) < 1e-4:
        return "right"
    raise ValueError(f"vsf / raw virtsalt is {ratio:.5f}, neither 1 nor {VSF_FACTOR}")


def repair_vsf(path, raw, grid, apply, tools, cutoff):
    state = vsf_state(path, raw, grid)
    if state == "right":
        return f"skip   {path.name} (vsf is 1.030 virtsalt)"
    if state is None and cutoff is not None and path.stat().st_mtime >= cutoff:
        return f"skip   {path.name} (written after --written-before)"
    if not apply:
        return f"would  {path} (x {VSF_FACTOR})"
    repair = dict(variable="vsf", factor=VSF_FACTOR, offset=0.0, notes=(), comment=None, why=WHAT["vsf"])
    tmp = path.with_name(path.name + f".{TAG}.{os.getpid()}.tmp")
    tmp.unlink(missing_ok=True)
    try:
        _copy(path, tmp, repair, _stamp())
        with nc.Dataset(tmp, "r+") as ds:
            # _copy names repair_fesom_constants in the history line; name this script instead
            lines = ds.history.split("\n")
            lines[0] = lines[0].replace("repair_fesom_constants.py (pycmor 8600581a)", f"{TAG}.py (pycmor {CODE})")
            ds.history = "\n".join(lines)
        _strip_underscore_attrs(tmp)
        _repack(tmp, tools["repack"])
        _check(path, tmp, repair)
        shutil.copymode(path, tmp)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
    return f"done   {path.name} (x {VSF_FACTOR})"


# ---------------------------------------------------------------- shared


def _same_except(S, D, changed):
    S.set_auto_maskandscale(False)
    D.set_auto_maskandscale(False)
    if set(S.variables) != set(D.variables):
        raise RuntimeError("variables changed")
    for name, v in S.variables.items():
        if name == changed:
            continue
        w = D[name]
        if v.shape != w.shape or v.dtype != w.dtype:
            raise RuntimeError(f"{name}: shape or type changed")
        for i, j in _time_blocks(v.shape[0], int(np.prod(v.shape[1:]))) if v.ndim else [(None, None)]:
            a = v[...] if i is None else v[i:j]
            b = w[...] if i is None else w[i:j]
            if not np.array_equal(a, b, equal_nan=a.dtype.kind == "f"):
                raise RuntimeError(f"{name}: values changed")


def _replace(path, change, check, what, tools):
    tmp = path.with_name(path.name + f".{TAG}.{os.getpid()}.tmp")
    tmp.unlink(missing_ok=True)
    try:
        shutil.copyfile(path, tmp)
        with nc.Dataset(tmp, "r+") as ds:
            change(ds)
            _identity(ds, _stamp(), what)
        _packed(tmp, tools["check"], tools["repack"])
        with nc.Dataset(path) as S, nc.Dataset(tmp) as D:
            check(S, D)
            if D.tracking_id == S.tracking_id:
                raise RuntimeError("tracking_id unchanged")
        shutil.copymode(path, tmp)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def run_year(args):
    year, items, run_root, apply, tools, cutoff = args
    raw = Raw(run_root, year)
    lines = []
    for path, key in items:
        path = Path(path)
        try:
            kind = kind_of(key)
            with nc.Dataset(path) as ds:
                hist = str(getattr(ds, "history", ""))
            if f"{TAG}.py" in hist and WHAT[kind][:30] in hist:
                lines.append(f"skip   {path.name} (already repaired)")
                continue
            if kind == "ps":
                lines.append(repair_ps(path, raw, key[1], apply, tools))
            elif kind == "air":
                lines.append(repair_air(path, raw, key, apply, tools))
            else:
                lines.append(repair_vsf(path, raw, key[4], apply, tools, cutoff))
        except Exception as exc:  # noqa: BLE001
            lines.append(f"FAILED {path}: {type(exc).__name__}: {exc}")
    return lines


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("member", type=Path, help=".../<source_id>/<experiment_id>/<variant_label> of a DRS tree")
    p.add_argument("--run-root", required=True, type=Path, help="the model run (run_root of the campaign)")
    p.add_argument(
        "--written-before",
        help="YYYY-MM-DD[THH:MM]: vsf on g131 written after this (the repin to the fixed code) is left alone; "
        "required with --apply",
    )
    p.add_argument("--years", help="first-last, e.g. 1850-1859 (default: every file)")
    p.add_argument("--jobs", type=int, default=4, help="years in parallel")
    p.add_argument("--apply", action="store_true", help="change files; without it, only list what would change")
    p.add_argument("--cmip7repack", default=shutil.which("cmip7repack"))
    p.add_argument("--check-cmip7-packing", default=shutil.which("check_cmip7_packing"))
    p.add_argument("--no-repack", action="store_true", help="skip packing check and cmip7repack (tests only)")
    args = p.parse_args(argv)

    member = args.member.resolve()
    if not member.is_dir():
        print(f"# {member}: not there (nothing published yet), skipped")
        return 0
    if not (args.run_root / "outdata" / "oifs").is_dir():
        p.error(f"{args.run_root} has no outdata/oifs")
    if args.apply and not args.written_before:
        p.error("--apply needs --written-before (when the campaign was repinned to the fixed code)")
    tools = {"repack": None, "check": None}
    if not args.no_repack:
        tools = {"repack": args.cmip7repack, "check": args.check_cmip7_packing}
        if args.apply and not (tools["repack"] and tools["check"]):
            p.error("cmip7repack or check_cmip7_packing not found; activate the production env")
    cutoff = datetime.datetime.fromisoformat(args.written_before).timestamp() if args.written_before else None
    years = tuple(int(y) for y in args.years.split("-")) if args.years else None

    if args.apply:
        # a task killed in the time limit leaves its copy next to the original; only this task's years,
        # array tasks over other years of the same member may be writing theirs right now
        for t in sorted(member.rglob(f"*.nc.{TAG}.*.tmp")):
            original = t.with_name(t.name.split(f".{TAG}.")[0])
            if re.fullmatch(rf".+\.nc\.{TAG}\.\d+\.tmp", t.name) and _in_years(original, years, False):
                print(f"# removing leftover {t}", flush=True)
                t.unlink()
    units, bad = {}, 0
    for f in sorted(member.rglob("*.nc")):
        key = product(member, f)
        if len(key) < 5 or kind_of(key) is None or not _in_years(f, years, False):
            continue
        try:
            units.setdefault(file_year(f), []).append((str(f), key))
        except ValueError as exc:
            print(f"FAILED {f}: {exc}", flush=True)
            bad += 1
    work = [(y, items, str(args.run_root), args.apply, tools, cutoff) for y, items in sorted(units.items())]
    print(f"# {member}: {sum(len(w[1]) for w in work)} file(s) in {len(work)} year(s)", flush=True)
    done = skipped = 0
    with ProcessPoolExecutor(max(1, args.jobs)) as pool:
        for lines in pool.map(run_year, work):
            for line in lines:
                print(line, flush=True)
                bad += line.startswith("FAILED")
                done += line.startswith(("done", "would"))
                skipped += line.startswith("skip")
    verb = "repaired" if args.apply else "to repair"
    print(f"# {done} {verb}, {skipped} already right, {bad} failed")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
