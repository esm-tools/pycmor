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


def test_remap_constant_subset_with_fill(tmp_path):
    _needs("numpy")
    full = _reduced(np.full(24, 7.0), ntime=1)
    full.to_dataset().to_netcdf(tmp_path / "ref.nc")
    land = full.isel(cell=[4, 5, 6, 7, 8, 9])
    out = cs.remap_conservative(
        land,
        _Rule(remap_method="numpy", remap_source_grid=str(tmp_path / "ref.nc"), remap_fill=7.0, remap_target="r8x4"),
    )
    assert out.dims == ("time", "lat", "lon") and out.shape == (1, 4, 8)
    assert bool(np.all(out["lat"].diff("lat") < 0))
    np.testing.assert_allclose(out.values, 7.0, rtol=1e-6)


def test_remap_not_a_subset_rejected(tmp_path):
    _needs("numpy")
    full = _reduced(ntime=1)
    full.to_dataset().to_netcdf(tmp_path / "ref.nc")
    other = full.isel(cell=[4, 5]).assign_coords(lat=("cell", [10.0, 10.0]))
    with pytest.raises(ValueError):
        cs.remap_conservative(
            other, _Rule(remap_method="numpy", remap_source_grid=str(tmp_path / "ref.nc"), remap_target="r8x4")
        )


def test_remap_dataset_keeps_time_encoding(tmp_path):
    _needs("numpy")
    full = _reduced(np.full(24, 3.0), ntime=2)
    full.to_dataset().to_netcdf(tmp_path / "ref.nc")
    ds = full.isel(cell=[4, 5, 6]).assign_coords(time=[0.0, 31.0]).to_dataset()
    ds["time"].encoding["units"] = "days since 1850-01-01"
    out = cs.remap_conservative(
        ds, _Rule(remap_method="numpy", remap_source_grid=str(tmp_path / "ref.nc"), remap_fill=3.0, remap_target="r8x4")
    )
    assert isinstance(out, xr.Dataset) and out["tas"].dims == ("time", "lat", "lon")
    assert out["time"].encoding["units"] == "days since 1850-01-01"
    np.testing.assert_allclose(out["tas"].values, 3.0, rtol=1e-6)


def test_remap_default_target_same_latitudes(tmp_path):
    _needs("numpy")
    full = _reduced(np.full(24, 2.0), ntime=1)
    full.to_dataset().to_netcdf(tmp_path / "ref.nc")
    out = cs.remap_conservative(full, _Rule(remap_method="numpy", remap_source_grid=str(tmp_path / "ref.nc")))
    assert out.shape == (1, 4, 8)  # F2: 4 latitude rows, as the source
    np.testing.assert_allclose(out.values, 2.0, rtol=1e-6)


def test_remap_na_thres():
    _needs("numpy")
    vals = np.where(np.arange(24) % 2 == 0, np.nan, 1.0)  # NaN on half the source cells
    da = _reduced(vals, ntime=1)
    n = {
        t: int(
            np.isfinite(
                cs.remap_conservative(da, _Rule(remap_method="numpy", remap_target="r8x4", remap_na_thres=t)).values
            ).sum()
        )
        for t in (1.0, 0.5)
    }
    assert n[1.0] > n[0.5]
    with pytest.raises(ValueError):
        cs.remap_conservative(da, _Rule(remap_method="numpy", remap_target="r8x4", remap_na_thres=1.5))


def test_remap_conserves_global_mean():
    _needs("numpy")
    # two rows (3 and 5 cells) with edges at the poles and the equator only: meridians, the equator
    # and the poles are great circles, so ESMF cell areas equal the analytic ones (1 / n per cell)
    counts = (3, 5)
    lat = np.concatenate([[45.0] * 3, [-45.0] * 5])
    lon = np.concatenate([np.arange(n) * 360.0 / n for n in counts])
    vals = np.random.default_rng(0).normal(size=8) + 280.0
    da = xr.DataArray(vals[None], dims=("time", "cell"), coords={"lat": ("cell", lat), "lon": ("cell", lon)})
    out = cs.remap_conservative(da, _Rule(remap_method="numpy", remap_target="r16x2"))  # 2 equal-area rows
    expected = (vals[:3].mean() + vals[3:].mean()) / 2.0
    np.testing.assert_allclose(out.values.mean(), expected, rtol=1e-10)


def test_remap_conserves_global_mean_with_pole_cells():
    _needs("numpy")
    # 4 rows: pole cells are triangles; the exact overlap areas are the analytic ones (sin differences of the row edges)
    da = _reduced(np.random.default_rng(1).normal(size=24) + 280.0, ntime=1)
    out = cs.remap_conservative(da, _Rule(remap_method="numpy", remap_target="r16x2"))
    sin = np.sin(np.radians([90, 40, 0, -40, -90]))
    w = np.repeat(-np.diff(sin) / np.array(ROWS), ROWS)
    expected = (da.values[0] * w).sum() / w.sum()
    np.testing.assert_allclose(out.values.mean(), expected, rtol=1e-10)


def test_remap_unsupported_target_rejected():
    _needs("numpy")
    with pytest.raises(ValueError, match="remap_target"):
        cs.remap_conservative(_reduced(ntime=1), _Rule(remap_method="numpy", remap_target="n64"))


# ---- remap_method: pycdo (default), numpy ----


def _needs(method):
    if method == "pycdo":
        pytest.importorskip("pycdo")
        if shutil.which("cdo") is None:
            pytest.skip("cdo not on PATH")
    else:
        pytest.importorskip("scipy")


METHODS = ("pycdo", "numpy")
# analytic cell areas (planar edges in lon-lat) hold for numpy; CDO uses great-circle edges
RTOL = {"pycdo": 2e-2, "numpy": 1e-12}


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
    assert set(z) == {
        "values",
        "full_lat",
        "full_lon",
        "target",
        "method",
        "remap_fill",
        "na_thres",
        "valid",
        "shape",
        "dtype",
    }
    assert tuple(z["shape"]) == z["values"].shape and str(z["method"]) == method


def test_remap_unknown_method_rejected():
    with pytest.raises(ValueError, match="pycdo, numpy, cdo_weights"):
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
    assert n == {1.0: 24, 0.3: 12}


@pytest.mark.parametrize("method", METHODS)
def test_remap_method_cell_straddling_zero(method):
    _needs(method)
    # only the cells centred on lon 0 (each straddles 0/360) are 1: the result is symmetric about lon 0
    da = _reduced((_reduced(ntime=1)["lon"].values == 0).astype("f8"), ntime=1)
    out = cs.remap_conservative(da, _Rule(remap_method=method, remap_target="r8x4")).values[0]
    assert out[:, 0].min() > 0.4
    np.testing.assert_allclose(out[:, 1:], out[:, :0:-1], atol=1e-9)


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


def test_numpy_equals_pycdo():
    _needs("numpy")
    _needs("pycdo")
    da = _reduced(np.random.default_rng(5).normal(size=24) + 280.0)
    b = cs.remap_conservative(da, _Rule(remap_method="numpy", remap_target="r8x4")).values
    a = cs.remap_conservative(da, _Rule(remap_method="pycdo", remap_target="r8x4")).values
    np.testing.assert_allclose(b, a, rtol=1e-6)


def test_remap_target_edges():
    _, _, gb, _ = cs._remap_target_grid("F4")
    lat, _, mb, _ = cs._remap_target_grid("F4", "midpoint")
    np.testing.assert_allclose(mb[1:-1], (lat[:-1] + lat[1:]) / 2)
    assert mb[0] == 90.0 and mb[-1] == -90.0 and not np.allclose(gb, mb)
    with pytest.raises(ValueError):
        cs._remap_target_grid("F4", "x")


# ---- remap_method cdo_weights: cdo gencon weights applied in numpy ----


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


def _subset(tmp_path, seed, p, ntime=2):
    """Land-like subset (each cell kept with probability p, at least 2) of the 24-cell grid, and the rule options."""
    rng = np.random.default_rng(seed)
    full = _reduced(ntime=1)
    full.to_dataset().to_netcdf(tmp_path / "ref.nc")
    idx = np.flatnonzero(rng.random(24) < p)
    if idx.size < 2:
        idx = np.array([3, 11])
    land = full.isel(cell=idx, time=[0] * ntime).copy(data=rng.normal(size=(ntime, idx.size)) + 280.0)
    return land, {"remap_source_grid": str(tmp_path / "ref.nc")}


def test_cdo_weights_subset_equals_pycdo(tmp_path):
    _needs_cdo()
    pytest.importorskip("pycdo")
    for target in ("r8x4", "r7x5"):  # r7x5: target cells touched by slivers of source cells
        for seed, p in ((1, 0.2), (2, 0.5), (3, 0.8), (4, 0.95)):
            land, opt = _subset(tmp_path, seed, p)
            for fill in (None, 0.0):
                kw = dict(opt, remap_target=target, **({} if fill is None else {"remap_fill": fill}))
                a = cs.remap_conservative(land, _Rule(remap_method="pycdo", **kw))
                b = cs.remap_conservative(land, _Rule(remap_method="cdo_weights", **kw))
                np.testing.assert_array_equal(np.isnan(b.values), np.isnan(a.values))
                np.testing.assert_allclose(b.values, a.values, rtol=1e-10)


def test_cdo_weights_missing_inside_mask_raises(tmp_path):
    _needs_cdo()
    land, opt = _subset(tmp_path, 5, 0.7)
    land[1, 0] = np.nan  # NaN at a placed cell
    with pytest.raises(ValueError, match="remap_fill"):
        cs.remap_conservative(land, _cdo_rule(**opt))
    full = _reduced(np.where(np.arange(24) % 3 == 0, np.nan, 1.0))  # NaN on full-grid data, no remap_fill
    with pytest.raises(ValueError, match="full grid"):
        cs.remap_conservative(full, _cdo_rule())
    out = cs.remap_conservative(full, _cdo_rule(remap_fill=0.0))  # filled: works
    assert np.isfinite(out.values).all()


def test_cdo_weights_one_set_per_variable_mask(tmp_path):
    _needs_cdo()
    cs._REMAP_CDO_WEIGHTS.clear()
    land, opt = _subset(tmp_path, 1, 0.5)
    cs.remap_conservative(land, _cdo_rule(**opt))
    cs.remap_conservative(land * 2.0, _cdo_rule(**opt))  # same cells: same set
    cs.remap_conservative(land, _cdo_rule(remap_fill=0.0, **opt))  # filled variable: the unmasked set
    assert len(cs._REMAP_CDO_WEIGHTS) == 2 and sum(k[2] is None for k in cs._REMAP_CDO_WEIGHTS) == 1


def test_cdo_weights_na_thres(tmp_path):
    _needs_cdo()
    land, opt = _subset(tmp_path, 7, 0.5)

    def count(method, t):
        return int(
            np.isfinite(
                cs.remap_conservative(
                    land, _Rule(remap_method=method, remap_na_thres=t, remap_target="r8x4", **opt)
                ).values
            ).sum()
        )

    n = {t: count("cdo_weights", t) for t in (1.0, 0.5, 0.1)}
    assert n[1.0] > n[0.5] > n[0.1]  # pycdo differs at a valid fraction of exactly 0.5 (boundary): no equality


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


# ---- remap_method earthkit: MIR grid-box-average through earthkit-geo ----


@pytest.fixture(scope="module")
def _mir_cache(tmp_path_factory):
    pytest.importorskip("earthkit.geo")
    mp = pytest.MonkeyPatch()
    mp.setenv("MIR_CACHE_PATH", str(tmp_path_factory.mktemp("mir")))  # read when mir is first used
    yield
    mp.undo()


def _n16(values):
    """N16 field (ntime, 1688) on MIR's own points, as a DataArray (..., cell)."""
    import eckit.geo

    lat, lon = (np.asarray(x) for x in eckit.geo.Grid({"grid": "N16"}).to_latlons())
    return xr.DataArray(
        np.broadcast_to(values(lat, lon), (2, lat.size)).copy(),
        dims=("time", "cell"),
        coords={"lat": ("cell", lat), "lon": ("cell", lon)},
        name="tas",
    )


def _smooth(lat, lon):
    return 280 + 20 * np.cos(np.radians(lat)) + 3 * np.sin(np.radians(lon)) * np.cos(np.radians(lat))


def _both(da, **kw):
    return [
        cs.remap_conservative(da, _Rule(remap_method=m, remap_target="F16", **kw)).values for m in ("numpy", "earthkit")
    ]


def test_earthkit_equals_numpy(_mir_cache):
    a, b = _both(_n16(_smooth))
    assert a.shape == (2, 32, 64)
    np.testing.assert_allclose(b, a, rtol=1e-12)


@pytest.mark.parametrize("t", [1.0, 0.5])
def test_earthkit_missing_values_equal_numpy(_mir_cache, t):
    land = lambda lat, lon: np.where((lat > 10) & (lon > 60) & (lon < 200), _smooth(lat, lon), np.nan)  # noqa: E731
    a, b = _both(_n16(land), remap_na_thres=t)
    assert np.isnan(a).any() and (~np.isnan(a)).any()
    np.testing.assert_array_equal(np.isnan(b), np.isnan(a))
    np.testing.assert_allclose(b, a, rtol=1e-12, equal_nan=True)


def test_earthkit_changing_mask_rejected(_mir_cache):
    da = _n16(_smooth)
    da[0, 0] = np.nan  # slice 0 has a gap, slice 1 none
    with pytest.raises(ValueError, match="same missing-value cells"):
        cs.remap_conservative(da, _Rule(remap_method="earthkit", remap_target="F16"))


def test_earthkit_constant_field_exact(_mir_cache):
    b = _both(_n16(lambda lat, lon: np.full(lat.shape, 7.0)))[1]
    np.testing.assert_allclose(b, 7.0, rtol=1e-14)


def test_earthkit_unsupported_grid_rejected(_mir_cache):
    with pytest.raises(ValueError, match="earthkit"):
        cs.remap_conservative(_reduced(ntime=1), _Rule(remap_method="earthkit", remap_target="F2"))  # not an N grid
    with pytest.raises(ValueError, match="F<n>"):
        cs.remap_conservative(_n16(_smooth), _Rule(remap_method="earthkit", remap_target="r8x4"))


def test_remap_snaps_noisy_gaussian_source_to_exact_grid():
    rows = np.array([4, 8, 12, 16, 16, 12, 8, 4])  # N4, cells per row north to south
    lat_row = np.degrees(np.arcsin(np.polynomial.legendre.leggauss(rows.size)[0]))[::-1]
    lat = np.repeat(lat_row, rows)
    lon = np.concatenate([np.arange(n) * 360.0 / n for n in rows])
    vals = np.random.default_rng(7).normal(size=lat.size) + 280.0
    rng = np.random.default_rng(8)

    def run(la, lo, **opts):
        da = xr.DataArray(
            vals[None],
            dims=("time", "cell"),
            coords={"lat": ("cell", la), "lon": ("cell", lo)},
            attrs={"units": "K", "coordinates": "lat lon"},
        )
        return cs.remap_conservative(da, _Rule(remap_method="numpy", **opts)).values

    nlat, nlon = np.repeat(lat_row + rng.uniform(-5e-5, 5e-5, rows.size), rows), lon + rng.uniform(0, 5e-5, lon.size)
    np.testing.assert_allclose(run(nlat, nlon, remap_snap_source=True), run(lat, lon), rtol=1e-12)
    for off in ({}, {"remap_snap_source": False}, {"remap_snap_source": "false"}):  # default off: file coordinates
        assert not np.allclose(run(nlat, nlon, **off), run(lat, lon), rtol=1e-12, atol=0)


def _n4(row_lat, lon=None, vals=None):
    rows = np.array([4, 8, 12, 16, 16, 12, 8, 4])
    lon = np.concatenate([np.arange(n) * 360.0 / n for n in rows]) if lon is None else lon
    vals = np.random.default_rng(7).normal(size=lon.size) if vals is None else vals
    return xr.DataArray(
        vals[None],
        dims=("time", "cell"),
        coords={"lat": ("cell", np.repeat(row_lat, rows), {"units": "degrees_north"}), "lon": ("cell", lon)},
    )


_N4_EXACT = np.degrees(np.arcsin(np.polynomial.legendre.leggauss(8)[0]))[::-1]


def test_reduced_to_regular_snaps_noisy_gaussian_latitudes_only_with_option():
    noise = np.random.default_rng(8).uniform(-5e-5, 5e-5, 8)
    noisy, ref = _n4(_N4_EXACT + noise), _n4(_N4_EXACT)
    out = cs.reduced_to_regular(noisy, _Rule(remap_snap_source=True))
    np.testing.assert_allclose(out["lat"], _N4_EXACT, rtol=0, atol=1e-12)
    np.testing.assert_array_equal(out.values, cs.reduced_to_regular(ref, _Rule()).values)
    for off in ({}, {"remap_snap_source": False}, {"remap_snap_source": "false"}):  # default off: file latitudes
        out = cs.reduced_to_regular(noisy, _Rule(**off))
        np.testing.assert_allclose(out["lat"], _N4_EXACT + noise, rtol=0, atol=1e-12)
