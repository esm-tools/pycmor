"""Compare conservative remapping outputs (xESMF) with a baseline (cdo remapcon).

Usage: python check_remapcon.py <baseline_dir> <new_dir>

Files (*.nc, searched recursively) are matched by variable_id (global attribute, else the first
token of the file name) and period (last token of the file name). Per variable: max abs
difference / field sd, rms difference / sd, relative difference of the area-weighted global
mean (cos(lat) weights, missing values ignored). Pass: max < REL_MAX of the sd and mean
< REL_MEAN. Exit 1 on failure or when a baseline file has no match.
"""

import glob
import os
import sys

import numpy as np
import xarray as xr

REL_MAX = 1e-3
REL_MEAN = 1e-6


def _index(root):
    out = {}
    for f in sorted(glob.glob(f"{root}/**/*.nc", recursive=True)):
        stem = os.path.basename(f)[:-3]
        with xr.open_dataset(f, decode_times=False) as ds:
            var = ds.attrs.get("variable_id") or stem.split("_")[0]
        out[(var, stem.split("_")[-1])] = f
    return out


def _field(f, var):
    with xr.open_dataset(f, decode_times=False) as ds:
        da = ds[var if var in ds else next(v for v in ds.data_vars if ds[v].ndim >= 2 and "bnds" not in v)]
        if da["lat"].values[0] < da["lat"].values[-1]:  # north to south
            da = da.isel(lat=slice(None, None, -1))
        return da["lat"].values, da.values.astype("f8")


def _mean(lat, v):
    w = np.broadcast_to(np.cos(np.radians(lat))[:, None], v.shape[-2:])
    ok = np.isfinite(v)
    return np.nansum(np.where(ok, v, 0) * w, axis=(-2, -1)) / np.sum(ok * w, axis=(-2, -1))


def main(base_dir, new_dir):
    base, new = _index(base_dir), _index(new_dir)
    failed = not base
    for key in sorted(base):
        if key not in new:
            print(f"{key[0]} {key[1]}: no match in {new_dir}")
            failed = True
            continue
        lat_a, a = _field(base[key], key[0])
        lat_b, b = _field(new[key], key[0])
        if a.shape != b.shape or not np.allclose(lat_a, lat_b, atol=1e-4):
            print(f"{key[0]} {key[1]}: grids differ {a.shape} vs {b.shape}")
            failed = True
            continue
        if not np.array_equal(np.isfinite(a), np.isfinite(b)):
            print(f"{key[0]} {key[1]}: missing-value masks differ")
            failed = True
            continue
        d = np.where(np.isfinite(a), b - a, 0.0)
        sd = np.nanstd(a) or 1.0
        n = np.isfinite(a).sum()
        mx, rms = np.abs(d).max() / sd, np.sqrt((d**2).sum() / n) / sd
        ma, mb = _mean(lat_a, a), _mean(lat_a, b)
        rel = float(np.nanmax(np.abs(mb - ma) / np.maximum(np.abs(ma), np.finfo("f8").tiny)))
        ok = mx < REL_MAX and rel < REL_MEAN
        failed |= not ok
        print(f"{key[0]} {key[1]}: max/sd {mx:.2e} rms/sd {rms:.2e} mean rel {rel:.2e} {'ok' if ok else 'FAIL'}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
