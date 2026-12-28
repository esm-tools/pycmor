"""repair_ps_vsf_air.py: interval-mean ps and "where air" masks on published HR files."""

import datetime
import importlib.util
import sys
from pathlib import Path

import cftime
import netCDF4 as nc
import numpy as np
import pytest

REPO = Path(__file__).resolve().parents[2]
UNITS, CAL = "days since 1850-01-01", "proleptic_gregorian"
YEAR = 2001
LAT = np.array([10.0, 30.0, -80.0])
LON = np.array([20.0, 90.0, 140.0])


@pytest.fixture(scope="module")
def repair():
    spec = importlib.util.spec_from_file_location("repair_ps_vsf_air", REPO / "examples" / "repair_ps_vsf_air.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod  # the worker processes pickle run_year by module name
    spec.loader.exec_module(mod)
    return mod


def _hourly_sp(hours):
    """Cell 0 lowland with a daily cycle, cell 1 a 650 hPa plateau, cell 2 a 980 hPa ice sheet edge."""
    h = np.asarray(hours, "f8")
    return np.stack([101000.0 + 800.0 * np.cos(2 * np.pi * h / 24.0), np.full_like(h, 65000.0), 98000.0 + 0 * h], 1)


def _raw(tmp_path):
    oifs = tmp_path / "run" / "outdata" / "oifs"
    oifs.mkdir(parents=True)
    units = f"seconds since {YEAR}-01-01 00:00:00"
    nh = 8760
    with nc.Dataset(oifs / f"atmos_1h_sfc_sp_{YEAR}-{YEAR}.nc", "w") as ds:
        ds.createDimension("time_counter", None)
        ds.createDimension("axis_nbounds", 2)
        ds.createDimension("cell", 3)
        tc = ds.createVariable("time_centered", "f8", ("time_counter",))
        tc.units, tc.calendar = units, "gregorian"
        tc[:] = (np.arange(nh) + 0.5) * 3600.0
        ds.createVariable("time_centered_bounds", "f8", ("time_counter", "axis_nbounds"))[:] = np.stack(
            [np.arange(nh) * 3600.0, (np.arange(nh) + 1) * 3600.0], 1
        )
        ds.createVariable("lat", "f4", ("cell",))[:] = LAT
        ds.createVariable("lon", "f4", ("cell",))[:] = LON
        ds.createVariable("sp", "f4", ("time_counter", "cell"))[:] = _hourly_sp(np.arange(nh) + 0.5)
    with nc.Dataset(oifs / f"atmos_6h_pt_sp_{YEAR}-{YEAR}.nc", "w") as ds:
        ds.createDimension("time_counter", None)
        ds.createDimension("cell", 3)
        t = ds.createVariable("time_counter", "f8", ("time_counter",))
        t.units, t.calendar = units, "gregorian"
        hours = np.arange(6, nh + 1, 6, dtype="f8")
        t[:] = hours * 3600.0
        ds.createVariable("lat", "f4", ("cell",))[:] = LAT
        ds.createVariable("lon", "f4", ("cell",))[:] = LON
        ds.createVariable("sp", "f4", ("time_counter", "cell"))[:] = _hourly_sp(hours)
    with nc.Dataset(oifs / f"atm_remapped_1d_sp_{YEAR}-{YEAR}.nc", "w") as ds:
        ds.createDimension("time_counter", None)
        ds.createDimension("lat", 2)
        ds.createDimension("lon", 2)
        t = ds.createVariable("time_counter", "f8", ("time_counter",))
        t.units, t.calendar = units, "gregorian"
        t[:] = (np.arange(365) + 0.5) * 86400.0
        ds.createVariable("lat", "f8", ("lat",))[:] = [-45.0, 45.0]
        ds.createVariable("lon", "f8", ("lon",))[:] = [0.0, 180.0]
        sp = np.full((365, 2, 2), 101000.0)
        sp[:, 1, 0] = 60000.0  # Tibet
        sp[:10, 0, 1] = 69000.0  # below 700 hPa for ten days only
        ds.createVariable("sp", "f4", ("time_counter", "lat", "lon"))[:] = sp
    return tmp_path / "run"


def _drs(member, freq, var, branding, grid, period):
    d = member / "glb" / freq / var / branding / grid / "v20261228"
    d.mkdir(parents=True)
    return d / f"{var}_{branding}_{freq}_glb_{grid}_X_historical_r1i1p1f1_{period}.nc"


def _time(ds, lo, hi):
    ds.createDimension("time", None)
    ds.createDimension("bnds", 2)
    t = ds.createVariable("time", "f8", ("time",))
    t.units, t.calendar, t.bounds = UNITS, CAL, "time_bnds"
    a = cftime.date2num(lo, UNITS, CAL)
    b = cftime.date2num(hi, UNITS, CAL)
    t[:] = (np.asarray(a) + np.asarray(b)) / 2.0
    ds.createVariable("time_bnds", "f8", ("time", "bnds"))[:] = np.stack([a, b], 1)


def _months():
    lo = [cftime.datetime(YEAR, m, 1, calendar=CAL) for m in range(1, 13)]
    hi = lo[1:] + [cftime.datetime(YEAR + 1, 1, 1, calendar=CAL)]
    return lo, hi


def _native(ds):
    ds.createDimension("cell", 3)
    ds.createVariable("latitude", "f8", ("cell",))[:] = LAT
    ds.createVariable("longitude", "f8", ("cell",))[:] = LON


def _ml_file(member, ps_values):
    path = _drs(member, "mon", "ta", "tavg-al-hxy-u", "g122", f"{YEAR}01-{YEAR}12")
    with nc.Dataset(path, "w") as ds:
        ds.variable_id, ds.tracking_id, ds.history = "ta", "hdl:21.14107/old", "written"
        lo, hi = _months()
        _time(ds, lo, hi)
        _native(ds)
        ds.createDimension("lev", 2)
        ds.createVariable("ta", "f4", ("time", "lev", "cell"), fill_value=np.float32(1e20))[:] = 250.0
        ds.createVariable("ps", "f4", ("time", "cell"), fill_value=np.float32(1e20))[:] = ps_values
    return path


def _monthly_means():
    h = np.arange(8760) + 0.5
    sp = _hourly_sp(h)
    edges = np.cumsum([0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]) * 24
    return np.stack([sp[a:b].mean(0) for a, b in zip(edges[:-1], edges[1:])])


def _nearest_instants():
    lo, hi = _months()
    mid = (
        np.asarray(cftime.date2num(lo, "hours since 2001-01-01", CAL))
        + cftime.date2num(hi, "hours since 2001-01-01", CAL)
    ) / 2
    return _hourly_sp(np.round(mid / 6.0) * 6.0)


def _run(repair, member, run, *extra):
    return repair.main([str(member), "--run-root", str(run), "--no-repack", "--jobs", "1", *extra])


def test_ps_from_the_nearest_instant_becomes_the_hourly_mean(repair, tmp_path, capsys):
    run, member = _raw(tmp_path), tmp_path / "m"
    path = _ml_file(member, _nearest_instants())
    assert _run(repair, member, run) == 0
    assert "would" in capsys.readouterr().out
    assert _run(repair, member, run, "--apply") == 0
    with nc.Dataset(path) as ds:
        np.testing.assert_allclose(ds["ps"][:], _monthly_means(), atol=0.02)
        assert (ds["ta"][:] == 250.0).all()
        assert ds.tracking_id != "hdl:21.14107/old" and "repair_ps_vsf_air.py" in ds.history
    capsys.readouterr()
    assert _run(repair, member, run, "--apply") == 0
    assert "already repaired" in capsys.readouterr().out


def test_ps_that_is_the_hourly_mean_already_is_left_alone(repair, tmp_path, capsys):
    run, member = _raw(tmp_path), tmp_path / "m"
    path = _ml_file(member, _monthly_means())
    assert _run(repair, member, run, "--apply") == 0
    assert "ps is the hourly mean" in capsys.readouterr().out
    with nc.Dataset(path) as ds:
        assert ds.tracking_id == "hdl:21.14107/old"


def test_ps_from_elsewhere_fails(repair, tmp_path, capsys):
    run, member = _raw(tmp_path), tmp_path / "m"
    _ml_file(member, _monthly_means() + 50.0)
    assert _run(repair, member, run) == 1
    assert "neither the hourly mean nor" in capsys.readouterr().out


def test_single_level_daily_mean_masked_with_the_remapped_sp(repair, tmp_path):
    run, member = _raw(tmp_path), tmp_path / "m"
    path = _drs(member, "day", "ta", "tavg-700hPa-hxy-air", "g129", f"{YEAR}0101-{YEAR}1231")
    with nc.Dataset(path, "w") as ds:
        ds.variable_id, ds.tracking_id = "ta", "hdl:21.14107/old"
        lo = [cftime.datetime(YEAR, 1, 1, calendar=CAL) + datetime.timedelta(days=i) for i in range(365)]
        hi = [d + datetime.timedelta(days=1) for d in lo]
        _time(ds, lo, hi)
        ds.createDimension("lat", 2)
        ds.createDimension("lon", 2)
        ds.createVariable("lat", "f8", ("lat",))[:] = [-45.0, 45.0]
        ds.createVariable("lon", "f8", ("lon",))[:] = [0.0, 180.0]
        p = ds.createVariable("plev", "f8", ())
        p.units = "Pa"
        p[...] = 70000.0
        ds.createVariable("ta", "f4", ("time", "lat", "lon"), fill_value=np.float32(1e20))[:] = 270.0
    assert _run(repair, member, run, "--apply") == 0
    with nc.Dataset(path) as ds:
        v = ds["ta"][:]
    assert v.mask[:, 1, 0].all()  # Tibet every day
    assert v.mask[:10, 0, 1].all() and not v.mask[10:, 0, 1].any()  # ten days only
    assert not v.mask[:, 0, 0].any() and not v.mask[:, 1, 1].any()


def test_native_monthly_levels_masked_with_the_hourly_mean(repair, tmp_path):
    run, member = _raw(tmp_path), tmp_path / "m"
    path = _drs(member, "mon", "zg", "tavg-p19-hxy-air", "g122", f"{YEAR}01-{YEAR}12")
    with nc.Dataset(path, "w") as ds:
        ds.variable_id, ds.tracking_id = "zg", "hdl:21.14107/old"
        _time(ds, *_months())
        _native(ds)
        ds.createDimension("plev19", 3)
        p = ds.createVariable("plev19", "f8", ("plev19",))
        p.units = "Pa"
        p[:] = [100000.0, 70000.0, 30000.0]
        ds.createVariable("zg", "f4", ("time", "plev19", "cell"), fill_value=np.float32(1e20))[:] = 1000.0
    assert _run(repair, member, run, "--apply") == 0
    with nc.Dataset(path) as ds:
        v = ds["zg"][:]
    # 1000 hPa: below the 650 hPa plateau and the 980 hPa edge, above the 1010 hPa lowland mean
    assert not v.mask[:, 0, 0].any() and v.mask[:, 0, 1].all() and v.mask[:, 0, 2].all()
    assert v.mask[:, 1, 1].all() and not v.mask[:, 1, 0].any() and not v.mask[:, 1, 2].any()
    assert not v.mask[:, 2, :].any()


def test_leftover_copy_of_a_killed_task_is_removed(repair, tmp_path):
    run, member = _raw(tmp_path), tmp_path / "m"
    path = _ml_file(member, _monthly_means())
    left = path.with_name(path.name + ".repair_ps_vsf_air.12345.tmp")
    left.write_bytes(b"partial")
    other = path.with_name(path.name.replace(str(YEAR), "1999") + ".repair_ps_vsf_air.777.tmp")
    other.write_bytes(b"another task")
    assert _run(repair, member, run, "--apply", "--years", f"{YEAR}-{YEAR}") == 0
    assert not left.exists() and other.exists()


def _vsf_pair(tmp_path, member, run, factor130, factor131):
    """g130 and g131 vsf of one year next to the raw virtsalt each was made from."""
    fesom = run / "outdata" / "fesom"
    fesom.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(0)
    raw = {"g130": rng.uniform(-3e-6, 3e-6, (12, 3)), "g131": rng.uniform(-3e-6, 3e-6, (12, 2, 2))}
    raw["g131"][:, 0, 0] = np.nan  # land on the regridded file
    for grid, name, dims in (("g130", "virtsalt.fesom", ("nod2",)), ("g131", "virtsalt.fesom.gr", ("lat", "lon"))):
        with nc.Dataset(fesom / f"{name}.{YEAR}.nc", "w") as ds:
            ds.createDimension("time", None)
            for d, n in zip(dims, raw[grid].shape[1:]):
                ds.createDimension(d, n)
            ds.createVariable("virtsalt", "f4", ("time", *dims), fill_value=np.float32(np.nan))[:] = raw[grid]
    paths = {}
    for grid, factor in (("g130", factor130), ("g131", factor131)):
        path = paths[grid] = _drs(member, "mon", "vsf", "tavg-u-hxy-sea", grid, f"{YEAR}01-{YEAR}12")
        with nc.Dataset(path, "w") as ds:
            ds.variable_id, ds.tracking_id, ds.history = "vsf", "hdl:21.14107/old", "written"
            lo, hi = _months()
            _time(ds, lo, hi)
            if grid == "g130":
                _native(ds)
                dims = ("cell",)
            else:
                ds.createDimension("lat", 2)
                ds.createDimension("lon", 2)
                dims = ("lat", "lon")
            v = ds.createVariable("vsf", "f4", ("time", *dims), fill_value=np.float32(1e20))
            v[:] = np.where(np.isnan(raw[grid]), 1e20, factor * np.nan_to_num(raw[grid]))
    return paths, raw


@pytest.mark.parametrize("factor131", [1.0, 1.03])
def test_vsf_on_both_grids_goes_by_the_raw_virtsalt(repair, tmp_path, capsys, factor131):
    run = _raw(tmp_path)
    member = tmp_path / "member"
    # g130 still 1 x virtsalt; g131 either the same or written by the fixed code
    paths, raw = _vsf_pair(tmp_path, member, run, 1.0, factor131)
    assert _run(repair, member, run, "--apply") == 0
    out = capsys.readouterr().out
    assert "0 failed" in out
    for grid in ("g130", "g131"):
        with nc.Dataset(paths[grid]) as ds:
            got = ds["vsf"][:].filled(np.nan)
            repaired = ds.tracking_id != "hdl:21.14107/old"
        np.testing.assert_allclose(got, 1.03 * raw[grid], rtol=1e-6)
        assert repaired == (grid == "g130" or factor131 == 1.0)


def test_vsf_neither_old_nor_new_fails(repair, tmp_path, capsys):
    run = _raw(tmp_path)
    member = tmp_path / "member"
    _vsf_pair(tmp_path, member, run, 1.0, 1.1)
    assert _run(repair, member, run) != 0
    assert "neither 1 nor" in capsys.readouterr().out
