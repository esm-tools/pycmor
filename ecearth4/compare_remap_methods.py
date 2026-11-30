#!/usr/bin/env python
"""Compare the conservative remap methods of pycmor (pycdo, xesmf, xcdat, numpy, cdo_weights) with CDO's own weights.

Real N128 -> F128 grid. Local script, not part of the pipeline. Needs the weights of

    cdo gencon,F128 /tmp/weights_cmp/src_old_style.nc /tmp/weights_cmp/cdo_w.nc

(src_address and dst_address 1-based, source cells in the order of that file, target F128 north to south)
and the N128 cell lat/lon (npz with lat, lon in the same order).

Usage (any env with pycmor; methods whose packages are missing are skipped with a message):

    /tmp/xcdat-env/bin/python ecearth4/compare_remap_methods.py \
        [--cdo-weights /tmp/weights_cmp/cdo_w.nc] [--grid /tmp/bounds_cmp/n128.npz] [--target F128]

Prints: for the xesmf and numpy weights (and the time to build the numpy ones) nnz, row-sum range and
max |w - w_cdo| (row-normalised weights);
for every method the result on a constant field, a smooth random field, a land-box mask field and a random
50 % mask field against CDO's weights applied with the same skip-NaN rule (max abs difference, number of
valid cells only in one of the two); then the mask-aware comparison against pycdo, also on the real field
/data/work/tmp_mn5_dump/cLand.npz (values (steps, cells) with NaN, full_lat, full_lon, target) when that file exists.
"""

import argparse
import sys
import time
from pathlib import Path

import numpy as np
import scipy.sparse as sp

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "examples"))
import custom_steps as cs  # noqa: E402

REAL = "/data/work/tmp_mn5_dump/cLand.npz"


class Rule(dict):
    pass


def load_cdo(path, ny, nx, ns):
    import netCDF4 as nc

    with nc.Dataset(path) as f:
        s, t, w = f["src_address"][:] - 1, f["dst_address"][:] - 1, f["remap_matrix"][:, 0]
    m = sp.csr_matrix((w, (t, s)), shape=(ny * nx, ns))
    m.sum_duplicates()
    return m


def rownorm(m):
    rs = np.asarray(m.sum(axis=1)).ravel()
    return sp.diags(np.where(rs > 0, 1.0 / np.where(rs > 0, rs, 1.0), 0.0)) @ m, rs


def apply(m, v):
    """Mean over the valid source area, NaN where no valid area (skip-NaN rule)."""
    ok = ~np.isnan(v)
    num, den = m @ np.where(ok, v, 0.0), m @ ok.astype(float)
    return np.where(den > 1e-12, num / np.where(den > 1e-12, den, 1.0), np.nan)


def xesmf_weights(lat, lon, target, edges):
    reg = cs._remap_regridder(lat, lon, target, edges)[0]
    w = reg.weights
    w = w.data if hasattr(w, "data") and hasattr(w.data, "coords") else w
    if sp.issparse(w):
        m = w.tocsr()
    else:  # pydata sparse COO
        m = sp.csr_matrix((np.asarray(w.data), (np.asarray(w.coords[0]), np.asarray(w.coords[1]))), shape=w.shape)
    m.sum_duplicates()
    return m


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--cdo-weights", default="/tmp/weights_cmp/cdo_w.nc")
    ap.add_argument("--grid", default="/tmp/bounds_cmp/n128.npz", help="npz with lat, lon of the source cells")
    ap.add_argument("--target", default="F128")
    a = ap.parse_args()

    g = np.load(a.grid)
    lat, lon = np.asarray(g["lat"], "f8").ravel(), np.asarray(g["lon"], "f8").ravel()
    tlat, tlon, _, _ = cs._remap_target_grid(a.target)
    ny, nx, ns = tlat.size, tlon.size, lat.size
    cdo_w, _ = rownorm(load_cdo(a.cdo_weights, ny, nx, ns))

    rng = np.random.default_rng(0)
    smooth = 280 + 30 * np.cos(np.radians(lat)) ** 2 + 5 * np.sin(np.radians(lon)) * np.cos(np.radians(lat))
    smooth = smooth + rng.normal(size=ns)
    fields = {
        "constant": np.full(ns, 7.0),
        "random": smooth,
        "land-box": np.where((np.abs(lat) < 60) & (lon >= 20) & (lon <= 60), smooth, np.nan),
        "random50": np.where(rng.random(ns) < 0.5, smooth, np.nan),
    }

    for edges in ("gauss", "midpoint"):
        try:
            x = xesmf_weights(lat, lon, a.target, edges)
        except ImportError as e:
            print(f"xesmf weights ({edges}): skipped ({e})")
            continue
        xn, rs = rownorm(x)
        d = abs(xn - cdo_w).max()
        print(
            f"xesmf weights, {edges} edges: nnz {x.nnz} (cdo {cdo_w.nnz}), "
            f"row-sum range {rs.min():.6f} {rs.max():.6f}, max|w - w_cdo| {d:.3e}"
        )

    t0 = time.perf_counter()
    x, _, _ = cs._remap_numpy_weights(lat, lon, a.target, "midpoint")
    t1 = time.perf_counter()
    xn, rs = rownorm(x)
    print(
        f"numpy weights, midpoint edges: build {t1 - t0:.2f} s, nnz {x.nnz} (cdo {cdo_w.nnz}), "
        f"row-sum range {rs.min():.6e} {rs.max():.6e}, max|w - w_cdo| {abs(xn - cdo_w).max():.3e}"
    )
    t0 = time.perf_counter()
    cs._REMAP_METHODS["numpy"](fields["random"][None], lat, lon, a.target, 1.0, Rule())
    print(f"numpy apply of one field (weights cached): {time.perf_counter() - t0:.2f} s")

    # cdo_weights: gencon time (command only, cache cleared), matrix build (read + CSR), apply per slice
    cs._REMAP_CDO_WEIGHTS.clear()
    t0 = time.perf_counter()
    cs._remap_cdo_weights(lat, lon, a.target)
    print(f"cdo_weights: gencon + read + CSR build (first call, cdo on PATH): {time.perf_counter() - t0:.2f} s")
    t0 = time.perf_counter()
    cs._remap_cdo_weights(lat, lon, a.target)
    print(f"cdo_weights: cached call {time.perf_counter() - t0:.4f} s")
    w, _, _ = cs._remap_cdo_weights(lat, lon, a.target)
    xr_ = cs._remap_cdo_xesmf(w, ns, (ny, nx))
    t0 = time.perf_counter()
    xr_(fields["random"], skipna=True, na_thres=1.0)
    print(f"cdo_weights xesmf regridder build (stub, from the matrix) + 1 apply: {time.perf_counter() - t0:.2f} s")
    print(f"cdo_weights vs weights file of --cdo-weights: max|w - w_cdo| {abs(w - cdo_w).max():.3e}")

    runs = [
        ("pycdo", {}),
        ("xesmf", {"remap_target_edges": "gauss"}),
        ("xesmf", {"remap_target_edges": "midpoint"}),
        ("xcdat", {"remap_target_edges": "midpoint"}),
        ("numpy", {"remap_target_edges": "midpoint"}),
        ("cdo_weights", {}),
        ("cdo_weights", {"remap_apply": "xesmf"}),
    ]
    for method, opt in runs:
        label = method + (f" ({', '.join(opt.values())})" if opt else "")
        for name, v in fields.items():
            try:
                t0 = time.perf_counter()
                res = cs._REMAP_METHODS[method](v[None], lat, lon, a.target, 1.0, Rule(opt))[0][0].reshape(-1)
                dt = time.perf_counter() - t0
            except ImportError as e:
                print(f"{label}: skipped ({e})")
                break
            ref = apply(cdo_w, v)
            ok, ok_ref = ~np.isnan(res), ~np.isnan(ref)
            both = ok & ok_ref
            diff = np.abs(res - ref)[both].max() if both.any() else np.nan
            print(
                f"{label:18s} {name:9s} max|diff| {diff:.3e}  valid {ok.sum()} cdo {ok_ref.sum()}  "
                f"only-method {(ok & ~ok_ref).sum()} only-cdo {(~ok & ok_ref).sum()}  {dt:.2f} s"
            )

    # mask-aware: pycdo (cdo remapcon on the field with its missing values) against cdo_weights (weights per mask)
    # and numpy; valid-cell masks and values, one slice each
    print("mask-aware comparison against pycdo (cdo_weights: remap_weights_mask data and none):")
    masked = [(n, fields[n][None], lat, lon, a.target) for n in ("land-box", "random50")]
    if Path(REAL).exists():  # exact source field of a real LPJ-GUESS cLand remap: all steps, own grid
        d = np.load(REAL)
        masked.append(("cLand", d["values"], d["full_lat"], d["full_lon"], str(d["target"])))
    for name, v, lat, lon, target in masked:
        try:
            ref = cs._REMAP_METHODS["pycdo"](v, lat, lon, target, 1.0, Rule())[0].reshape(len(v), -1)
        except ImportError as e:
            print(f"  skipped ({e})")
            break
        for label, method, opt in (
            ("cdo_weights data", "cdo_weights", {}),
            ("cdo_weights none", "cdo_weights", {"remap_weights_mask": "none"}),
            ("numpy", "numpy", {}),
        ):
            res = cs._REMAP_METHODS[method](v, lat, lon, target, 1.0, Rule(opt))[0].reshape(len(v), -1)
            ok, ok_ref = ~np.isnan(res), ~np.isnan(ref)
            both = ok & ok_ref
            rel = (np.abs(res - ref)[both] / np.abs(ref[both]).clip(1e-300)).max() if both.any() else np.nan
            print(
                f"  {name:9s} {label:17s} max rel diff {rel:.3e}  valid {ok.sum()} pycdo {ok_ref.sum()}  "
                f"only-method {(ok & ~ok_ref).sum()} only-pycdo {(~ok & ok_ref).sum()}"
            )


if __name__ == "__main__":
    main()
