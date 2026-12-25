#!/usr/bin/env python3
"""Apply the HR fixes after the LR review (pycmor 362c6675) to files already published.

What changed in the code, and what this script does to a file written before:

- nominal_resolution by grid (CMIP algorithm): g122, g129, g131 50 km; g130,
  g132 25 km; area means (g010, g011, g012, g239) the value of the grid they
  are computed on, 25 km for ocean and sea ice, 50 km otherwise. In place.
- cell_measures and external_variables name only measures published on the
  file's grid: areacella on g122/g129, areacello/volcello on g130/g131,
  nothing on g132. In place.
- The products from OpenIFS land streams are missing outside OpenIFS land
  (soil type > 0 on g122, remapped lsm > 0.5 on g129). tsn and ts on land are
  also missing on days without snow (daily mean sd <= 1e-8 m). These change values:
  the file is rewritten next to the original with the cells set to the fill
  value, repacked with cmip7repack, checked (every other value bit-identical)
  and renamed over the original.
- sftgif is not delivered any more: its files are removed.
- sitempbot is now a mean over ice-covered days. That cannot be made from the
  published monthly means, so the script only lists its years; run the rule
  again (``rules: [sitempbot]``).

A changed file gets a new tracking_id and creation_date and a history line
naming this script. Every check looks at the file itself, not at when it was
written, so files that are right already are left alone and the script can
run any number of times, also while campaigns with the fixed code write more
years. Masks come from the model run (``--run-root``): the static soil type
and remapped lsm, and the daily sd of each year.

Usage::

    repair_hr_review.py <member dir> --run-root <run> [--years 1850-1859] [--with-fx] [--jobs 8] [--apply]

<member dir> is ``.../<source_id>/<experiment_id>/<variant_label>`` of the DRS
tree, <run> the model run the campaign reads (``run_root`` in campaign.yaml).
Without ``--apply`` it only lists what it would do.
"""

import argparse
import datetime
import os
import shutil
import sys
import uuid
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import cftime
import netCDF4 as nc
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
from repair_fesom_constants import _in_years, _repack, _strip_underscore_attrs  # noqa: E402

TAG = "repair_hr_review"
CODE = "362c6675"
OCEAN_REALMS = {"ocean", "seaIce", "ocnBgchem"}
RESOLUTION = {"g122": "50 km", "g129": "50 km", "g131": "50 km", "g130": "25 km", "g132": "25 km"}
MEAN_GRIDS = {"g010", "g011", "g012", "g239"}
MEASURES = {
    "g122": {"area": "areacella"},
    "g129": {"area": "areacella"},
    "g130": {"area": "areacello", "volume": "volcello"},
    "g131": {"area": "areacello", "volume": "volcello"},
    "g132": {},
}
# (frequency, variable, branding, grid) written from OpenIFS land streams, which
# 362c6675 masks to OpenIFS land; the snow ones also to days with snow.
LAND = {
    ("3hr", "mrro", "tavg-u-hxy-lnd", "g122"),
    ("3hr", "mrros", "tavg-u-hxy-lnd", "g122"),
    ("3hr", "hfdsl", "tavg-u-hxy-lnd", "g122"),
    ("day", "dcw", "tavg-u-hxy-lnd", "g122"),
    ("day", "dgw", "tavg-u-hxy-lnd", "g122"),
    ("day", "dslw", "tavg-u-hxy-lnd", "g122"),
    ("day", "dsn", "tavg-u-hxy-lnd", "g122"),
    ("day", "esn", "tavg-u-hxy-lnd", "g122"),
    ("day", "evspsbl", "tavg-u-hxy-lnd", "g122"),
    ("day", "mrro", "tavg-u-hxy-lnd", "g122"),
    ("day", "mrrob", "tavg-u-hxy-lnd", "g122"),
    ("day", "mrso", "tavg-u-hxy-lnd", "g122"),
    ("day", "mrsow", "tavg-u-hxy-lnd", "g122"),
    ("day", "mrtws", "tavg-u-hxy-lnd", "g122"),
    ("day", "snc", "tavg-u-hxy-lnd", "g122"),
    ("day", "snd", "tavg-u-hxy-lnd", "g122"),
    ("day", "snm", "tavg-u-hxy-lnd", "g122"),
    ("day", "snmsl", "tavg-u-hxy-lnd", "g122"),
    ("day", "snw", "tavg-u-hxy-lnd", "g122"),
    ("day", "ts", "tavg-u-hxy-lnd", "g122"),
    ("day", "tsn", "tavg-u-hxy-lnd", "g122"),
    ("mon", "mrro", "tavg-u-hxy-lnd", "g122"),
    ("mon", "mrros", "tavg-u-hxy-lnd", "g122"),
    ("mon", "mrso", "tavg-u-hxy-lnd", "g122"),
    ("mon", "mrsol", "tavg-d10cm-hxy-lnd", "g122"),
    ("mon", "sbl", "tavg-u-hxy-lnd", "g122"),
    ("mon", "snw", "tavg-u-hxy-lnd", "g122"),
    ("mon", "snc", "tavg-u-hxy-lnd", "g129"),
    ("mon", "snd", "tavg-u-hxy-lnd", "g129"),
    ("fx", "slthick", "ti-sl-hxy-lnd", "g122"),
    ("fx", "mrsofc", "ti-u-hxy-lnd", "g122"),
    ("fx", "rootd", "ti-u-hxy-lnd", "g122"),
}
SNOW_THRESHOLD = 1.0e-8  # m; as snow_mask_threshold in the tier yamls
SNOW = {("day", "ts", "tavg-u-hxy-lnd", "g122"), ("day", "tsn", "tavg-u-hxy-lnd", "g122")}
WITHDRAWN = [("fx", "sftgif", "ti-u-hxy-u")]
RERUN = [("mon", "sitempbot", "tavg-u-hxy-si")]


def product(member, path):
    """(region, frequency, variable, branding, grid) of a file in the DRS tree."""
    return path.relative_to(member).parts[:5]


def restrict(cell_measures, available):
    """pycmor.std_lib.variable_attributes.restrict_cell_measures, without importing pycmor."""
    tokens = cell_measures.split()
    pairs = [(tokens[i][:-1], tokens[i + 1]) for i in range(len(tokens) - 1) if tokens[i].endswith(":")]
    return " ".join(f"{measure}: {available[measure]}" for measure, _ in pairs if measure in available)


def metadata_changes(ds, grid):
    """{('global'|variable, attribute): new value or None to delete} for the grid metadata."""
    out = {}
    realm = str(getattr(ds, "realm", "")).split()
    want = RESOLUTION.get(grid)
    if want is None and grid in MEAN_GRIDS:
        want = "25 km" if realm and realm[0] in OCEAN_REALMS else "50 km"
    if want and getattr(ds, "nominal_resolution", None) != want:
        out[("global", "nominal_resolution")] = want
    if grid in MEASURES:
        variable = ds.variables.get(getattr(ds, "variable_id", ""))
        old = getattr(variable, "cell_measures", None) if variable is not None else None
        if old is not None:
            new = restrict(old, MEASURES[grid])
            if new != old:
                out[(variable.name, "cell_measures")] = new or None
            names = sorted({t for t in new.split() if not t.endswith(":") and t not in ds.variables})
            external = " ".join(names) or None
            if getattr(ds, "external_variables", None) != external:
                out[("global", "external_variables")] = external
    return out


class Masks:
    """Land and daily snow masks of one model run, read once per process."""

    def __init__(self, run_root):
        self.oifs = Path(run_root) / "outdata" / "oifs"
        self._land = {}

    def _any_year(self, stream):
        files = sorted(self.oifs.glob(f"{stream}_*.nc"))
        if not files:
            raise FileNotFoundError(f"no {stream}_*.nc in {self.oifs}")
        return files[0]

    def land(self, grid):
        if grid not in self._land:
            if grid == "g129":
                path, name, test = self._any_year("atm_remapped_1m_lsm"), "lsm", lambda a: a > 0.5
            else:
                path, name, test = self._any_year("atmos_mon_land_static_slt"), "slt", lambda a: a > 0
            with nc.Dataset(path) as ds:
                field = np.ma.filled(ds[name][0].astype("f8"), 0.0)
            self._land[grid] = test(field)
        return self._land[grid]

    def snow(self, year, times, units, calendar):
        """Boolean (time, cell): days whose mean OpenIFS sd is positive, matched by date."""
        path = self.oifs / f"atmos_day_land_sd_{year}-{year}.nc"
        with nc.Dataset(path) as ds:
            t = ds["time_counter"]
            have = [
                (d.year, d.month, d.day) for d in cftime.num2date(t[:], t.units, getattr(t, "calendar", "standard"))
            ]
            sd = np.ma.filled(ds["sd"][:].astype("f8"), 0.0)
        want = [(d.year, d.month, d.day) for d in cftime.num2date(times, units, calendar)]
        index = {d: i for i, d in enumerate(have)}
        missing = [d for d in want if d not in index]
        if missing:
            raise ValueError(f"{path.name} has no sd for {missing[0]} ({len(missing)} days)")
        return sd[[index[d] for d in want]] > SNOW_THRESHOLD


def _keep(masks, key, ds):
    """Function (first time index, block) -> boolean keep mask of the block's shape."""
    _, variable, _, grid = key
    land = masks.land(grid)
    v = ds[ds.variable_id]
    if key in SNOW:
        t = ds["time"]
        year = int(cftime.num2date(t[0], t.units, getattr(t, "calendar", "standard")).year)
        snow = masks.snow(year, t[:], t.units, getattr(t, "calendar", "standard"))
        return lambda i, block: np.broadcast_to(land & snow[i : i + block.shape[0]], block.shape)
    if land.shape != v.shape[-land.ndim :]:
        raise ValueError(f"land mask {land.shape} does not fit {ds.variable_id} {v.shape}")
    return lambda i, block: np.broadcast_to(land, block.shape)


def under_ice_only(path):
    """Whether a sitempbot file is the mean over ice-covered days (362c6675 on).

    Before, every node had a value. Under ice only, most nodes are missing in
    every month, so the first month tells the two apart.
    """
    with nc.Dataset(path) as ds:
        first = ds[ds.variable_id][0]
        return bool(np.ma.count_masked(first) > 0.2 * first.size)


def needs_mask(path, masks, key):
    """Whether any value outside the mask is not missing, looking at the first record."""
    with nc.Dataset(path) as ds:
        ds.set_auto_maskandscale(False)
        v = ds[ds.variable_id]
        fill = v.getncattr("_FillValue") if "_FillValue" in v.ncattrs() else None
        block = v[0:1] if "time" in v.dimensions else v[...]
        keep = _keep(masks, key, ds)(0, block)
        filled = np.isfinite(block) & ((block != fill) if fill is not None else True)
        return bool(np.any(filled & ~keep))


def _stamp():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _identity(ds, stamp, what):
    ds.tracking_id = f"hdl:21.14107/{uuid.uuid4()}"
    ds.creation_date = stamp
    history = getattr(ds, "history", "")
    line = f"{stamp}: {TAG}.py (pycmor {CODE}): {what}"
    ds.history = line + ("\n" + history if history else "")


def _apply_metadata(ds, changes):
    for (owner, attr), value in changes.items():
        target = ds if owner == "global" else ds[owner]
        if value is None:
            if attr in target.ncattrs():
                target.delncattr(attr)
        else:
            target.setncattr(attr, value)


def _copy_masked(src, dst, keep_of):
    """src -> dst with the data variable's cells outside the mask set to its fill value.

    Values are copied as stored, without quantizing again, so the cells kept are
    bit-identical; chunking and filters stay those of the original.
    """
    with nc.Dataset(src) as S, nc.Dataset(dst, "w", format=S.data_model) as D:
        S.set_auto_maskandscale(False)
        target = S.variable_id
        D.setncatts({k: S.getncattr(k) for k in S.ncattrs()})
        for name, dim in S.dimensions.items():
            D.createDimension(name, None if dim.isunlimited() else len(dim))
        keep = keep_of(S)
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
            fill = v.getncattr("_FillValue") if "_FillValue" in v.ncattrs() else False
            out = D.createVariable(name, v.datatype, v.dimensions, fill_value=fill, **kw)
            out.set_auto_maskandscale(False)
            out.setncatts({k: v.getncattr(k) for k in v.ncattrs() if not k.startswith("_")})
            if not v.dimensions:
                out[...] = v[...]
                continue
            if name == target and fill is False:
                raise ValueError(f"{target} has no _FillValue to mask with")
            timed = name == target and "time" in v.dimensions
            if name == target and not timed:
                block = v[...]
                out[...] = np.where(keep(0, block), block, np.asarray(fill, v.dtype))
                continue
            step = max(1, int(5e7 // max(1, int(np.prod(v.shape[1:])))))
            for i in range(0, v.shape[0], step):
                block = v[i : i + step]
                if timed:
                    block = np.where(keep(i, block), block, np.asarray(fill, v.dtype))
                out[i : i + block.shape[0]] = block


def _blocks(v):
    """(first index, block) over the first dimension, or the whole variable at once."""
    if not v.dimensions:
        yield 0, v[...]
        return
    step = max(1, int(5e7 // max(1, int(np.prod(v.shape[1:])))))
    for i in range(0, v.shape[0], step):
        yield i, v[i : i + step]


def _check_masked(src, dst, keep_of):
    """Kept cells bit-identical, masked cells the fill value, every other variable unchanged."""
    with nc.Dataset(src) as S, nc.Dataset(dst) as D:
        S.set_auto_maskandscale(False)
        D.set_auto_maskandscale(False)
        keep = keep_of(S)
        for name, v in S.variables.items():
            w = D[name]
            if v.shape != w.shape or v.dtype != w.dtype:
                raise RuntimeError(f"{name}: shape or type changed")
            fill = v.getncattr("_FillValue") if "_FillValue" in v.ncattrs() else None
            whole = name == S.variable_id and "time" not in v.dimensions
            pairs = (
                [(0, v[...], w[...])]
                if whole
                else [(i, a, w[i : i + a.shape[0]] if v.dimensions else w[...]) for i, a in _blocks(v)]
            )
            for i, a, b in pairs:
                if name != S.variable_id:
                    if not np.array_equal(a, b, equal_nan=a.dtype.kind == "f"):
                        raise RuntimeError(f"{name}: values changed")
                    continue
                k = keep(i, a)
                if not np.array_equal(a[k], b[k], equal_nan=True):
                    raise RuntimeError(f"{name}: a kept value changed")
                if not np.all(b[~k] == fill):
                    raise RuntimeError(f"{name}: a masked cell is not the fill value")


def repair_file(args):
    path, member, run_root, binary, apply = args
    path, member = Path(path), Path(member)
    region, frequency, variable, branding, grid = product(member, path)
    key = (frequency, variable, branding, grid)
    try:
        masks = Masks(run_root)
        with nc.Dataset(path) as ds:
            changes = metadata_changes(ds, grid)
        mask = key in LAND and needs_mask(path, masks, key)
        if not changes and not mask:
            return f"skip   {path.name}"
        stamp = _stamp()
        what = []
        if changes:
            what.append(", ".join(sorted(a for _, a in changes)))
        if mask:
            what.append("missing outside OpenIFS land" + (" and on snow-free days" if key in SNOW else ""))
        if not apply:
            return f"would  {path} ({'; '.join(what)})"
        if not mask:
            with nc.Dataset(path, "r+") as ds:
                _apply_metadata(ds, changes)
                _identity(ds, stamp, "; ".join(what))
            return f"done   {path.name} ({'; '.join(what)})"
        tmp = path.with_name(path.name + f".{TAG}.{os.getpid()}.tmp")
        tmp.unlink(missing_ok=True)
        try:

            def keep_of(ds):
                return _keep(masks, key, ds)

            _copy_masked(path, tmp, keep_of)
            with nc.Dataset(tmp, "r+") as ds:
                _apply_metadata(ds, changes)
                _identity(ds, stamp, "; ".join(what))
            _strip_underscore_attrs(tmp)
            _repack(tmp, binary)
            _check_masked(path, tmp, keep_of)
            shutil.copymode(path, tmp)
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)
        return f"done   {path.name} ({'; '.join(what)})"
    except Exception as exc:
        return f"FAILED {path}: {type(exc).__name__}: {exc}"


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("member", type=Path, help=".../<source_id>/<experiment_id>/<variant_label> of a DRS tree")
    p.add_argument("--run-root", required=True, type=Path, help="the model run (run_root of the campaign)")
    p.add_argument("--years", help="first-last, e.g. 1850-1859 (default: every file)")
    p.add_argument("--with-fx", action="store_true", help="with --years, also take fx files (no year in the name)")
    p.add_argument("--jobs", type=int, default=8)
    p.add_argument("--apply", action="store_true", help="change files; without it, only list what would change")
    p.add_argument("--cmip7repack", default=shutil.which("cmip7repack"), help="binary (default: from PATH)")
    p.add_argument("--no-repack", action="store_true", help="skip cmip7repack (tests only)")
    args = p.parse_args(argv)

    member = args.member.resolve()
    if not member.is_dir():
        print(f"# {member}: not there (nothing published yet), skipped")
        return 0
    if not (args.run_root / "outdata" / "oifs").is_dir():
        p.error(f"{args.run_root} has no outdata/oifs")
    years = tuple(int(y) for y in args.years.split("-")) if args.years else None
    binary = None if args.no_repack else args.cmip7repack
    if args.apply and not args.no_repack and not binary:
        p.error("cmip7repack not found; activate the production env or pass --cmip7repack")

    files, gone, rerun = [], [], set()
    for f in sorted(member.rglob("*.nc")):
        if not _in_years(f, years, args.with_fx):
            continue
        region, frequency, variable, branding, grid = product(member, f)
        if (frequency, variable, branding) in WITHDRAWN:
            gone.append(f)
            continue
        if (frequency, variable, branding) in RERUN and not under_ice_only(f):
            rerun.add(int(f.name.rsplit("_", 1)[-1][:4]))
        files.append(str(f))

    work = [(f, str(member), str(args.run_root), binary, args.apply) for f in files]
    failed = done = 0
    with ProcessPoolExecutor(max(1, args.jobs)) as pool:
        for line in pool.map(repair_file, work, chunksize=4):
            if not line.startswith("skip"):
                print(line, flush=True)
            failed += line.startswith("FAILED")
            done += line.startswith(("done", "would"))
    for f in gone:
        if args.apply:
            f.unlink()
        print(f"{'removed' if args.apply else 'would remove'} {f}", flush=True)
    if args.apply:
        for d in {f.parent for f in gone}:
            for e in [d, *d.parents]:
                if e == member:
                    break
                try:
                    e.rmdir()
                except OSError:
                    break
    verb = "repaired" if args.apply else "to repair"
    print(f"# {done} {verb}, {len(files) - done - failed} already right, {failed} failed, {len(gone)} withdrawn")
    if rerun:
        print(f"# sitempbot: rule to run again for {len(rerun)} year(s), {min(rerun)}-{max(rerun)}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
