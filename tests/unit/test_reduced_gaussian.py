"""reduced_to_regular and daily_statistic_time (EC-Earth4 OIFS output)."""

import shutil
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "examples"))
import custom_steps as cs  # noqa: E402


class _Rule:
    def __init__(self, **kw):
        self._d = kw

    def get(self, key, default=None):
        return self._d.get(key, default)


ROWS = (4, 8, 8, 4)  # cells per row, north to south
LATS = (60.0, 20.0, -20.0, -60.0)


def _reduced(values=None, ntime=2):
    lat = np.concatenate([[la] * n for la, n in zip(LATS, ROWS)])
    lon = np.concatenate([np.arange(n) * 360.0 / n for n in ROWS])
    if values is None:
        values = np.arange(lat.size, dtype="f8")
    x = np.broadcast_to(values, (ntime, lat.size)).copy()
    return xr.DataArray(
        x,
        dims=("time", "cell"),
        coords={"lat": ("cell", lat), "lon": ("cell", lon)},
        name="tas",
        attrs={"units": "K", "coordinates": "lat lon"},
    )


def test_shape_and_coords():
    out = cs.reduced_to_regular(_reduced(), _Rule())
    assert out.dims == ("time", "lat", "lon")
    assert out.shape == (2, 4, 8)
    np.testing.assert_allclose(out["lat"], LATS)
    np.testing.assert_allclose(out["lon"], np.arange(8) * 45.0)
    assert out.name == "tas" and out.attrs["units"] == "K"
    assert "coordinates" not in out.attrs


def test_full_rows_unchanged_short_rows_linear():
    out = cs.reduced_to_regular(_reduced(), _Rule()).isel(time=0).values
    np.testing.assert_array_equal(out[1], np.arange(4, 12))
    # 4-cell row at 45 deg spacing: halfway between neighbours, wraps at 360
    np.testing.assert_allclose(out[0], [0, 0.5, 1, 1.5, 2, 2.5, 3, 1.5])


def test_nearest_takes_existing_values():
    out = cs.reduced_to_regular(_reduced(), _Rule(regrid_nearest=True)).isel(time=0).values
    assert set(np.unique(out[0])) <= {0.0, 1.0, 2.0, 3.0}


def test_constant_field_stays_constant():
    out = cs.reduced_to_regular(_reduced(np.full(24, 7.0)), _Rule())
    assert np.all(out.values == 7.0)


def test_no_cell_dim_is_noop():
    da = xr.DataArray(np.zeros((2, 3)), dims=("lat", "lon"))
    assert cs.reduced_to_regular(da, _Rule()) is da


def test_rows_south_to_north_rejected():
    da = _reduced().isel(cell=slice(None, None, -1))
    with pytest.raises(ValueError):
        cs.reduced_to_regular(da, _Rule())


def _daily(hour):
    t = pd.date_range(f"1990-01-02 {hour:02d}:00", periods=3, freq="D")
    return xr.DataArray(np.arange(3.0), dims="time", coords={"time": t})


def test_daily_statistic_moves_into_day():
    out = cs.daily_statistic_time(_daily(0), _Rule(daily_statistic=True))
    assert list(out["time"].dt.day.values) == [1, 2, 3]
    assert bool((out["time"].dt.hour == 12).all())


def test_daily_statistic_off_or_not_midnight_is_noop():
    da = _daily(0)
    assert cs.daily_statistic_time(da, _Rule()) is da
    da = _daily(12)
    assert cs.daily_statistic_time(da, _Rule(daily_statistic=True)) is da


def test_bounds_rows_and_poles():
    da = _reduced()
    lat_b, lon_b = cs._reduced_gaussian_bounds(da["lat"].values, da["lon"].values)
    assert lat_b.shape == lon_b.shape == (24, 4)
    np.testing.assert_allclose(lat_b[0], [90, 90, 40, 40])  # first row: north edge at the pole
    np.testing.assert_allclose(lat_b[4], [40, 40, 0, 0])  # midpoints between rows
    np.testing.assert_allclose(lat_b[-1], [-40, -40, -90, -90])
    np.testing.assert_allclose(lon_b[0], [-45, 45, 45, -45])  # 4-cell row: 90 deg wide
    np.testing.assert_allclose(lon_b[4], [-22.5, 22.5, 22.5, -22.5])


def _needs_xesmf():
    pytest.importorskip("xesmf")
    pytest.importorskip("esmpy")


def test_remap_constant_subset_with_fill(tmp_path):
    _needs_xesmf()
    full = _reduced(np.full(24, 7.0), ntime=1)
    full.to_dataset().to_netcdf(tmp_path / "ref.nc")
    land = full.isel(cell=[4, 5, 6, 7, 8, 9])
    out = cs.remap_conservative(
        land,
        _Rule(remap_method="xesmf", remap_source_grid=str(tmp_path / "ref.nc"), remap_fill=7.0, remap_target="r8x4"),
    )
    assert out.dims == ("time", "lat", "lon") and out.shape == (1, 4, 8)
    assert bool(np.all(out["lat"].diff("lat") < 0))
    np.testing.assert_allclose(out.values, 7.0, rtol=1e-6)


def test_remap_not_a_subset_rejected(tmp_path):
    _needs_xesmf()
    full = _reduced(ntime=1)
    full.to_dataset().to_netcdf(tmp_path / "ref.nc")
    other = full.isel(cell=[4, 5]).assign_coords(lat=("cell", [10.0, 10.0]))
    with pytest.raises(ValueError):
        cs.remap_conservative(
            other, _Rule(remap_method="xesmf", remap_source_grid=str(tmp_path / "ref.nc"), remap_target="r8x4")
        )


def test_remap_dataset_keeps_time_encoding(tmp_path):
    _needs_xesmf()
    full = _reduced(np.full(24, 3.0), ntime=2)
    full.to_dataset().to_netcdf(tmp_path / "ref.nc")
    ds = full.isel(cell=[4, 5, 6]).assign_coords(time=[0.0, 31.0]).to_dataset()
    ds["time"].encoding["units"] = "days since 1850-01-01"
    out = cs.remap_conservative(
        ds, _Rule(remap_method="xesmf", remap_source_grid=str(tmp_path / "ref.nc"), remap_fill=3.0, remap_target="r8x4")
    )
    assert isinstance(out, xr.Dataset) and out["tas"].dims == ("time", "lat", "lon")
    assert out["time"].encoding["units"] == "days since 1850-01-01"
    np.testing.assert_allclose(out["tas"].values, 3.0, rtol=1e-6)


def test_remap_default_target_same_latitudes(tmp_path):
    _needs_xesmf()
    full = _reduced(np.full(24, 2.0), ntime=1)
    full.to_dataset().to_netcdf(tmp_path / "ref.nc")
    out = cs.remap_conservative(full, _Rule(remap_method="xesmf", remap_source_grid=str(tmp_path / "ref.nc")))
    assert out.shape == (1, 4, 8)  # F2: 4 latitude rows, as the source
    np.testing.assert_allclose(out.values, 2.0, rtol=1e-6)


def test_remap_na_thres():
    _needs_xesmf()
    vals = np.where(np.arange(24) % 2 == 0, np.nan, 1.0)  # NaN on half the source cells
    da = _reduced(vals, ntime=1)
    n = {
        t: int(
            np.isfinite(
                cs.remap_conservative(da, _Rule(remap_method="xesmf", remap_target="r8x4", remap_na_thres=t)).values
            ).sum()
        )
        for t in (1.0, 0.5)
    }
    assert n[1.0] > n[0.5]
    with pytest.raises(ValueError):
        cs.remap_conservative(da, _Rule(remap_method="xesmf", remap_target="r8x4", remap_na_thres=1.5))


def test_remap_conserves_global_mean():
    _needs_xesmf()
    # two rows (3 and 5 cells) with edges at the poles and the equator only: meridians, the equator
    # and the poles are great circles, so ESMF cell areas equal the analytic ones (1 / n per cell)
    counts = (3, 5)
    lat = np.concatenate([[45.0] * 3, [-45.0] * 5])
    lon = np.concatenate([np.arange(n) * 360.0 / n for n in counts])
    vals = np.random.default_rng(0).normal(size=8) + 280.0
    da = xr.DataArray(vals[None], dims=("time", "cell"), coords={"lat": ("cell", lat), "lon": ("cell", lon)})
    out = cs.remap_conservative(da, _Rule(remap_method="xesmf", remap_target="r16x2"))  # 2 equal-area rows
    expected = (vals[:3].mean() + vals[3:].mean()) / 2.0
    np.testing.assert_allclose(out.values.mean(), expected, rtol=1e-10)


def test_esmf_mesh_pole_cells_are_triangles(monkeypatch):
    _needs_xesmf()
    from xesmf.backend import Mesh

    seen = {}
    add = Mesh.add_elements
    monkeypatch.setattr(
        Mesh,
        "add_elements",
        lambda self, n, ids, types, conn, **kw: seen.update(types=types) or add(self, n, ids, types, conn, **kw),
    )
    da = _reduced()
    lat_b, lon_b = cs._reduced_gaussian_bounds(da["lat"].values, da["lon"].values)
    mesh = cs._esmf_mesh(lon_b, lat_b)
    assert mesh.element_count == 24
    np.testing.assert_array_equal(seen["types"], [3] * 4 + [4] * 16 + [3] * 4)  # first and last row touch a pole


def test_remap_conserves_global_mean_with_pole_cells():
    _needs_xesmf()
    # 4 rows: pole cells are triangles. Parallels are not great circles, so ESMF areas differ a little
    # from the analytic ones (sin differences of the row edges): loose tolerance
    da = _reduced(np.random.default_rng(1).normal(size=24) + 280.0, ntime=1)
    out = cs.remap_conservative(da, _Rule(remap_method="xesmf", remap_target="r16x2"))
    sin = np.sin(np.radians([90, 40, 0, -40, -90]))
    w = np.repeat(-np.diff(sin) / np.array(ROWS), ROWS)
    expected = (da.values[0] * w).sum() / w.sum()
    np.testing.assert_allclose(out.values.mean(), expected, rtol=2e-2)


def test_remap_unsupported_target_rejected():
    _needs_xesmf()
    with pytest.raises(ValueError, match="remap_target"):
        cs.remap_conservative(_reduced(ntime=1), _Rule(remap_method="xesmf", remap_target="n64"))


# ---- remap_method: pycdo (default), xesmf, xcdat, numpy ----


def _needs(method):
    if method == "xesmf":
        _needs_xesmf()
    elif method == "pycdo":
        pytest.importorskip("pycdo")
        if shutil.which("cdo") is None:
            pytest.skip("cdo not on PATH")
    else:
        pytest.importorskip("scipy" if method == "numpy" else method)


METHODS = ("pycdo", "xesmf", "xcdat", "numpy")
# analytic cell areas (planar edges in lon-lat) hold for xcdat (to 1e-7); CDO and ESMF use great-circle edges
RTOL = {"pycdo": 2e-2, "xesmf": 2e-2, "xcdat": 1e-7, "numpy": 1e-12}  # xcdat regrid2 conserves to about 4e-9 here


def test_remap_default_method_is_pycdo(monkeypatch):
    seen = []
    monkeypatch.setitem(
        cs._REMAP_METHODS, "pycdo", lambda *a: seen.append(1) or (np.zeros((1, 4, 8)), np.arange(4.0), np.arange(8.0))
    )
    cs.remap_conservative(_reduced(ntime=1), _Rule(remap_target="r8x4"))
    assert seen


def test_remap_dump(tmp_path, monkeypatch):
    method = "pycdo" if shutil.which("cdo") else "numpy"
    rule = _Rule(name="tas", remap_target="r8x4", remap_method=method)
    monkeypatch.delenv("PYCMOR_REMAP_DUMP", raising=False)
    cs.remap_conservative(_reduced(ntime=1), rule)
    assert not list(tmp_path.iterdir())
    monkeypatch.setenv("PYCMOR_REMAP_DUMP", str(tmp_path / "d"))
    cs.remap_conservative(_reduced(ntime=1), rule)
    z = np.load(tmp_path / "d" / "tas.npz")
    assert set(z) == {"values", "full_lat", "full_lon", "target", "method", "remap_fill", "na_thres", "shape", "dtype"}
    assert tuple(z["shape"]) == z["values"].shape and str(z["method"]) == method


def test_remap_unknown_method_rejected():
    with pytest.raises(ValueError, match="pycdo, xesmf, xcdat, numpy"):
        cs.remap_conservative(_reduced(ntime=1), _Rule(remap_method="nope"))


@pytest.mark.parametrize("method", METHODS)
def test_remap_method_constant_field(method):
    _needs(method)
    out = cs.remap_conservative(_reduced(np.full(24, 7.0), ntime=2), _Rule(remap_method=method, remap_target="r8x4"))
    assert out.shape == (2, 4, 8) and bool(np.all(out["lat"].diff("lat") < 0))
    np.testing.assert_allclose(out.values, 7.0, rtol=1e-6)


@pytest.mark.parametrize("method", METHODS)
def test_remap_method_global_mean(method):
    _needs(method)
    da = _reduced(np.random.default_rng(1).normal(size=24) + 280.0, ntime=1)
    out = cs.remap_conservative(da, _Rule(remap_method=method, remap_target="r16x2"))
    sin = np.sin(np.radians([90, 40, 0, -40, -90]))
    w = np.repeat(-np.diff(sin) / np.array(ROWS), ROWS)
    np.testing.assert_allclose(out.values.mean(), (da.values[0] * w).sum() / w.sum(), rtol=RTOL[method])


@pytest.mark.parametrize("method", METHODS)
def test_remap_method_na_thres(method):
    _needs(method)
    da = _reduced(np.where(np.arange(24) % 2 == 0, np.nan, 1.0), ntime=1)  # valid fractions 0, .09, .5, .96, 1
    n = {
        t: int(
            np.isfinite(
                cs.remap_conservative(da, _Rule(remap_method=method, remap_target="r8x4", remap_na_thres=t)).values
            ).sum()
        )
        for t in (1.0, 0.3)
    }
    assert n == {1.0: 24, 0.3: 12} or method == "xesmf" and n[1.0] > n[0.3]


@pytest.mark.parametrize("method", METHODS)
def test_remap_method_cell_straddling_zero(method):
    _needs(method)
    # only the cells centred on lon 0 (each straddles 0/360) are 1: the result is symmetric about lon 0
    da = _reduced((_reduced(ntime=1)["lon"].values == 0).astype("f8"), ntime=1)
    out = cs.remap_conservative(da, _Rule(remap_method=method, remap_target="r8x4")).values[0]
    assert out[:, 0].min() > 0.4
    np.testing.assert_allclose(out[:, 1:], out[:, :0:-1], atol=1e-9)


def test_remap_xcdat_midpoint_equals_pycdo():
    _needs("xcdat")
    _needs("pycdo")
    da = _reduced(np.random.default_rng(2).normal(size=24) + 280.0)
    a = cs.remap_conservative(da, _Rule(remap_method="pycdo", remap_target="r8x4")).values
    b = cs.remap_conservative(da, _Rule(remap_method="xcdat", remap_target="r8x4")).values
    # not 1e-10: CDO takes parallels as great circles, xcdat as parallels (relative difference ~1e-7 here)
    np.testing.assert_allclose(b, a, rtol=1e-6)


def test_remap_xesmf_equals_pycdo():
    _needs("xesmf")
    _needs("pycdo")
    da = _reduced(np.random.default_rng(3).normal(size=24) + 280.0, ntime=1)
    a = cs.remap_conservative(da, _Rule(remap_method="pycdo", remap_target="r8x4")).values
    b = cs.remap_conservative(da, _Rule(remap_method="xesmf", remap_target="r8x4")).values
    np.testing.assert_allclose(b, a, rtol=2e-2)


def test_numpy_constant_field_exact():
    _needs("numpy")
    out = cs.remap_conservative(_reduced(np.full(24, 7.0)), _Rule(remap_method="numpy", remap_target="F2"))
    np.testing.assert_allclose(out.values, 7.0, rtol=0, atol=1e-14 * 7)


@pytest.mark.parametrize("edges", ("midpoint", "gauss"))
def test_numpy_weights_row_sums_and_global_mean(edges):
    _needs("numpy")
    da = _reduced(np.random.default_rng(4).normal(size=24) + 280.0, ntime=1)
    lat, lon = da["lat"].values, da["lon"].values
    w, tlat, tlon = cs._remap_numpy_weights(lat, lon, "r16x6", edges)  # 6 rows: pole rows covered by the 4 rows
    _, _, tlat_b, tlon_b = cs._remap_target_grid("r16x6", edges)
    area = np.repeat(-np.diff(np.sin(np.radians(tlat_b))), tlon.size) * np.tile(np.diff(tlon_b), tlat.size)
    np.testing.assert_allclose(np.asarray(w.sum(axis=1)).ravel(), area, rtol=1e-12, atol=1e-14)
    out = cs.remap_conservative(da, _Rule(remap_method="numpy", remap_target="r16x6", remap_target_edges=edges))
    sin = np.sin(np.radians([90, 40, 0, -40, -90]))
    src = (da.values[0] * np.repeat(-np.diff(sin) / np.array(ROWS), ROWS)).sum()  # area integral on the sphere / 2pi
    dst = (out.values[0].ravel() * area).sum() / 360.0  # same, area in degrees * sin
    np.testing.assert_allclose(dst, src, rtol=1e-12)


def test_numpy_missing_values_and_straddling_cell():
    _needs("numpy")
    # NaN only on the cells centred on lon 0 (they straddle 0/360)
    v = np.where(_reduced(ntime=1)["lon"].values == 0, np.nan, 1.0)
    da = _reduced(v, ntime=1)
    o = {
        t: cs.remap_conservative(da, _Rule(remap_method="numpy", remap_target="r8x4", remap_na_thres=t)).values[0]
        for t in (1.0, 0.0)
    }
    assert np.all(o[1.0][np.isfinite(o[1.0])] == 1.0)
    assert np.isnan(o[1.0][:, 0]).all() and np.isfinite(o[1.0][:, 1:]).all()  # lon 0 column: all area NaN
    assert np.isnan(o[0.0][:, :2]).all() and (o[0.0][:, 2] == 1).all()  # lon 90 column: part of its area NaN
    np.testing.assert_array_equal(np.isnan(o[0.0][:, 1:]), np.isnan(o[0.0][:, :0:-1]))
    allnan = _reduced(np.full(24, np.nan), ntime=1)
    assert np.isnan(cs.remap_conservative(allnan, _Rule(remap_method="numpy", remap_target="r8x4")).values).all()


def test_numpy_equals_pycdo_and_xcdat():
    _needs("numpy")
    _needs("pycdo")
    da = _reduced(np.random.default_rng(5).normal(size=24) + 280.0)
    b = cs.remap_conservative(da, _Rule(remap_method="numpy", remap_target="r8x4")).values
    a = cs.remap_conservative(da, _Rule(remap_method="pycdo", remap_target="r8x4")).values
    np.testing.assert_allclose(b, a, rtol=1e-6)
    pytest.importorskip("xcdat")
    c = cs.remap_conservative(da, _Rule(remap_method="xcdat", remap_target="r8x4")).values
    np.testing.assert_allclose(b, c, rtol=1e-6)  # xcdat returns float32 here


def test_remap_target_edges():
    _, _, gb, _ = cs._remap_target_grid("F4")
    lat, _, mb, _ = cs._remap_target_grid("F4", "midpoint")
    np.testing.assert_allclose(mb[1:-1], (lat[:-1] + lat[1:]) / 2)
    assert mb[0] == 90.0 and mb[-1] == -90.0 and not np.allclose(gb, mb)
    with pytest.raises(ValueError):
        cs._remap_target_grid("F4", "x")


# ---- remap_method cdo_weights: cdo gencon weights applied in numpy or xesmf ----


def _needs_cdo():
    pytest.importorskip("scipy")
    if shutil.which("cdo") is None:
        pytest.skip("cdo not on PATH")


def _cdo_rule(**kw):
    return _Rule(remap_method="cdo_weights", remap_target="r8x4", **kw)


def test_cdo_weights_constant_field_exact():
    _needs_cdo()
    out = cs.remap_conservative(_reduced(np.full(24, 7.0)), _cdo_rule())
    assert out.shape == (2, 4, 8) and bool(np.all(out["lat"].diff("lat") < 0))
    np.testing.assert_allclose(out.values, 7.0, rtol=0, atol=1e-13 * 7)


def test_cdo_weights_equal_pycdo():
    _needs_cdo()
    pytest.importorskip("pycdo")
    da = _reduced(np.random.default_rng(6).normal(size=24) + 280.0)
    a = cs.remap_conservative(da, _Rule(remap_method="pycdo", remap_target="r8x4"))
    b = cs.remap_conservative(da, _cdo_rule())
    np.testing.assert_allclose(b.values, a.values, rtol=1e-10)
    np.testing.assert_allclose(b["lat"].values, a["lat"].values)
    np.testing.assert_allclose(b["lon"].values, a["lon"].values)


def test_cdo_weights_file_roundtrip(tmp_path, monkeypatch):
    _needs_cdo()
    da = _reduced(np.random.default_rng(7).normal(size=24) + 280.0)
    f = str(tmp_path / "w.npz")
    a = cs.remap_conservative(da, _cdo_rule(remap_weights_file=f, remap_weights_mask="none"))
    assert Path(f).exists()
    cs._REMAP_CDO_WEIGHTS.clear()  # force the read of the file
    monkeypatch.setenv("PATH", str(tmp_path))  # cdo not found: the file must be enough
    b = cs.remap_conservative(da, _cdo_rule(remap_weights_file=f, remap_weights_mask="none"))
    np.testing.assert_array_equal(b.values, a.values)
    with pytest.raises(ValueError, match="holds weights"):
        cs._REMAP_CDO_WEIGHTS.clear()
        cs.remap_conservative(
            da,
            _Rule(remap_method="cdo_weights", remap_target="r16x2", remap_weights_file=f, remap_weights_mask="none"),
        )


def test_cdo_weights_na_thres():
    _needs_cdo()
    da = _reduced(np.where(np.arange(24) % 2 == 0, np.nan, 1.0), ntime=1)  # valid fractions 0, .09, .5, .96, 1
    n = {t: int(np.isfinite(cs.remap_conservative(da, _cdo_rule(remap_na_thres=t)).values).sum()) for t in (1.0, 0.3)}
    assert n == {1.0: 24, 0.3: 12}


def test_cdo_weights_bad_apply_rejected():
    _needs_cdo()
    with pytest.raises(ValueError, match="remap_apply"):
        cs.remap_conservative(_reduced(ntime=1), _cdo_rule(remap_apply="nope"))


def test_cdo_weights_xesmf_apply_equals_numpy():
    _needs_cdo()
    _needs_xesmf()
    v = np.random.default_rng(8).normal(size=24) + 280.0
    v[::3] = np.nan
    da = _reduced(v)
    for t in (1.0, 0.4):  # not exactly a valid fraction of this grid: xESMF compares at the boundary differently
        a = cs.remap_conservative(da, _cdo_rule(remap_na_thres=t))
        b = cs.remap_conservative(da, _cdo_rule(remap_na_thres=t, remap_apply="xesmf"))
        np.testing.assert_array_equal(np.isnan(a.values), np.isnan(b.values))
        np.testing.assert_allclose(b.values, a.values, rtol=1e-10)


def _masked(seed, p, ntime=2):
    rng = np.random.default_rng(seed)
    v = rng.normal(size=24) + 280.0
    return _reduced(np.where(rng.random(24) < p, v, np.nan), ntime=ntime)


def test_cdo_weights_data_mask_equals_pycdo():
    _needs_cdo()
    pytest.importorskip("pycdo")
    for target in ("r8x4", "r7x5"):  # r7x5: target cells touched by slivers of source cells
        for seed, p in ((1, 0.2), (2, 0.5), (3, 0.8), (4, 0.95)):
            da = _masked(seed, p)
            a = cs.remap_conservative(da, _Rule(remap_method="pycdo", remap_target=target))
            b = cs.remap_conservative(da, _Rule(remap_method="cdo_weights", remap_target=target))
            np.testing.assert_array_equal(np.isnan(b.values), np.isnan(a.values))
            np.testing.assert_allclose(b.values, a.values, rtol=1e-10)


def test_cdo_weights_data_mask_per_slice_mask():
    _needs_cdo()
    pytest.importorskip("pycdo")
    da = _masked(5, 0.7)
    da[1] = _masked(9, 0.5, ntime=1).values[0]  # cdo rebuilds its weights for the mask of every time step
    a = cs.remap_conservative(da, _Rule(remap_method="pycdo", remap_target="r8x4"))
    b = cs.remap_conservative(da, _cdo_rule())
    np.testing.assert_array_equal(np.isnan(b.values), np.isnan(a.values))
    np.testing.assert_allclose(b.values, a.values, rtol=1e-10)


def test_cdo_weights_mask_none_is_unmasked_weights():
    _needs_cdo()
    da = _masked(6, 0.6, ntime=1)
    a = cs.remap_conservative(da, _cdo_rule(remap_weights_mask="none"))
    w = cs._remap_cdo_weights(da["lat"].values, da["lon"].values, "r8x4")[0]
    v = da.values[0]
    ok = ~np.isnan(v)
    ref = (w @ np.where(ok, v, 0.0)) / (w @ ok.astype(float))  # the former behaviour
    np.testing.assert_allclose(a.values.reshape(-1), ref, rtol=1e-12)


def test_cdo_weights_cache_key_per_mask():
    _needs_cdo()
    cs._REMAP_CDO_WEIGHTS.clear()
    for seed in (1, 2, 1):
        cs.remap_conservative(_masked(seed, 0.5, ntime=1), _cdo_rule())
    cs.remap_conservative(_reduced(ntime=1), _cdo_rule())  # all valid: the unmasked key
    assert len(cs._REMAP_CDO_WEIGHTS) == 3 and sum(k[2] is None for k in cs._REMAP_CDO_WEIGHTS) == 1


def test_cdo_weights_file_needs_mask_none(tmp_path):
    with pytest.raises(ValueError, match="remap_weights_mask: none"):
        cs.remap_conservative(_reduced(ntime=1), _cdo_rule(remap_weights_file=str(tmp_path / "w.npz")))
    with pytest.raises(ValueError, match="remap_weights_mask"):
        cs.remap_conservative(_reduced(ntime=1), _cdo_rule(remap_weights_mask="nope"))


def test_cdo_weights_data_mask_na_thres():
    _needs_cdo()
    da = _masked(7, 0.5, ntime=1)
    n = {
        t: int(np.isfinite(cs.remap_conservative(da, _cdo_rule(remap_na_thres=t)).values).sum())
        for t in (1.0, 0.5, 0.1)
    }
    m = {
        t: int(
            np.isfinite(cs.remap_conservative(da, _cdo_rule(remap_na_thres=t, remap_weights_mask="none")).values).sum()
        )
        for t in n
    }
    assert n == m and n[1.0] > n[0.5] > n[0.1]


def test_numpy_drops_sliver_links_like_cdo():
    _needs("numpy")
    # source row 0 reaches 1e-8 degrees (< 1e-9 rad) into the target row 40..30: valid only there
    lat = np.concatenate([[la] * n for la, n in zip((60.0 - 2e-8, 20.0, -20.0, -60.0), ROWS)])
    lon = np.concatenate([np.arange(n) * 360.0 / n for n in ROWS])
    da = xr.DataArray(
        np.where(lat > 50, 1.0, np.nan)[None],
        dims=("time", "cell"),
        coords={"lat": ("cell", lat), "lon": ("cell", lon)},
        attrs={"coordinates": "lat lon"},
    )
    out = {
        m: cs.remap_conservative(da, _Rule(remap_method="numpy", remap_target="r8x18", remap_min_overlap=m)).values[0]
        for m in (0.0, 1e-9)
    }
    assert np.isfinite(out[0.0][5]).all()  # target row 40..30: the sliver is its only valid link
    assert np.isnan(out[1e-9][5]).all() and np.isfinite(out[1e-9][:4]).all()
    default = cs.remap_conservative(da, _Rule(remap_method="numpy", remap_target="r8x18")).values[0]
    np.testing.assert_array_equal(default, out[1e-9])
