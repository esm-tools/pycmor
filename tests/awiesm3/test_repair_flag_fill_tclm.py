"""repair_flag_fill_tclm.py: flag fill -999 and mid-month climatology stamps on published files."""

import importlib.util
import sys
from pathlib import Path

import cftime
import netCDF4 as nc
import numpy as np
import pytest

REPO = Path(__file__).resolve().parents[2]
UNITS, CAL = "days since 1850-01-01", "proleptic_gregorian"


@pytest.fixture(scope="module")
def repair():
    spec = importlib.util.spec_from_file_location(
        "repair_flag_fill_tclm", REPO / "examples" / "repair_flag_fill_tclm.py"
    )
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod  # the worker processes pickle repair_file by module name
    spec.loader.exec_module(mod)
    return mod


def _drs(member, region, freq, var, branding, grid, name):
    d = member / region / freq / var / branding / grid / "v20261029"
    d.mkdir(parents=True)
    return d / name


def _basin(member, fill=-2147483647):
    path = _drs(
        member, "glb", "fx", "basin", "ti-u-hxy-u", "g130", "basin_ti-u-hxy-u_fx_glb_g130_X_1pctCO2_r1i1p1f1.nc"
    )
    with nc.Dataset(path, "w") as ds:
        ds.variable_id = "basin"
        ds.tracking_id = "hdl:21.14107/old"
        ds.createDimension("cell", 6)
        v = ds.createVariable("basin", "i4", ("cell",), fill_value=fill, zlib=True, chunksizes=(3,))
        v.missing_value = np.int32(fill)
        v.flag_values = np.array([0, 1, 2], "i4")
        v.flag_meanings = "global_land southern_ocean atlantic_ocean"
        v[:] = np.array([1, 2, 2, 1, 0, fill], "i4")
        ds.createVariable("lat", "f8", ("cell",))[:] = np.arange(6.0)
    return path


def _tclm(member, first, last, stamps):
    name = f"pfull_tclm-al-hxy-u_mon_glb_g122_X_1pctCO2_r1i1p1f1_{first}01-{last}12.nc"
    path = _drs(member, "glb", "mon", "pfull", "tclm-al-hxy-u", "g122", name)
    with nc.Dataset(path, "w") as ds:
        ds.variable_id = "pfull"
        ds.createDimension("time", None)
        ds.createDimension("bnds", 2)
        ds.createDimension("cell", 3)
        t = ds.createVariable("time", "f8", ("time",))
        t.units, t.calendar, t.climatology = UNITS, CAL, "climatology_bnds"
        b = ds.createVariable("climatology_bnds", "f8", ("time", "bnds"))
        lo = [cftime.datetime(first, m, 1, calendar=CAL) for m in range(1, 13)]
        hi = [
            cftime.datetime(last + 1, 1, 1, calendar=CAL) if m == 12 else cftime.datetime(last, m + 1, 1, calendar=CAL)
            for m in range(1, 13)
        ]
        b[:] = np.stack([cftime.date2num(lo, UNITS, CAL), cftime.date2num(hi, UNITS, CAL)], axis=-1)
        t[:] = stamps(lo, hi)
        ds.createVariable("pfull", "f4", ("time", "cell"), fill_value=np.float32(1e20))[:] = np.arange(
            36, dtype="f4"
        ).reshape(12, 3)
    return path


def _mean_of_years(first, last):
    """Stamps off mid-month: the mean of each month's midpoints over the years."""

    def stamps(lo, hi):
        out = []
        for m in range(1, 13):
            mids = []
            for y in range(first, last + 1):
                a = cftime.datetime(y, m, 1, calendar=CAL)
                b = (
                    cftime.datetime(y + 1, 1, 1, calendar=CAL)
                    if m == 12
                    else cftime.datetime(y, m + 1, 1, calendar=CAL)
                )
                mids.append(np.mean(cftime.date2num([a, b], UNITS, CAL)))
            out.append(np.mean(mids))
        return out

    return stamps


def test_basin_gets_fill_minus_999_values_kept(tmp_path, repair):
    member = tmp_path / "m"
    path = _basin(member)
    before = nc.Dataset(path)["basin"]
    before.set_auto_maskandscale(False)
    old = before[:].copy()
    before.group().close()
    assert repair.main([str(member), "--apply", "--no-repack", "--jobs", "1"]) == 0
    with nc.Dataset(path) as ds:
        ds.set_auto_maskandscale(False)
        v = ds["basin"]
        assert int(v.getncattr("_FillValue")) == -999 and int(v.missing_value) == -999
        assert v.chunking() == [3] and v.filters()["zlib"]
        np.testing.assert_array_equal(v[:], np.where(old == -2147483647, -999, old))
        assert ds.tracking_id != "hdl:21.14107/old"
        assert "repair_flag_fill_tclm.py" in ds.history
        np.testing.assert_array_equal(ds["lat"][:], np.arange(6.0))


@pytest.mark.parametrize("first,last,mid", [(1850, 1984, 1917), (1850, 1851, 1850), (1953, 1953, 1953)])
def test_tclm_stamped_mid_month_in_middle_year(tmp_path, repair, first, last, mid):
    member = tmp_path / "m"
    path = _tclm(member, first, last, _mean_of_years(first, last))
    with nc.Dataset(path) as ds:
        bounds_before = ds["climatology_bnds"][:].copy()
    assert repair.main([str(member), "--apply", "--no-repack", "--jobs", "1"]) == 0
    with nc.Dataset(path) as ds:
        got = cftime.num2date(ds["time"][:], UNITS, CAL)
        np.testing.assert_array_equal(ds["climatology_bnds"][:], bounds_before)
        np.testing.assert_array_equal(ds["pfull"][:], np.arange(36, dtype="f4").reshape(12, 3))
    for m, d in enumerate(got, start=1):
        a = cftime.datetime(mid, m, 1, calendar=CAL)
        b = cftime.datetime(mid + 1, 1, 1, calendar=CAL) if m == 12 else cftime.datetime(mid, m + 1, 1, calendar=CAL)
        assert d == a + (b - a) / 2


@pytest.mark.parametrize("first,last", [(1850, 1984), (1850, 1851), (1850, 1855)])
def test_matches_what_pycmor_writes(tmp_path, repair, first, last):
    """The stamps equal those pycmor.std_lib.files._ensure_climatology_bounds writes."""
    from types import SimpleNamespace

    import xarray as xr

    from pycmor.std_lib.files import _ensure_climatology_bounds

    time = [np.datetime64(f"{first}-{m:02d}-01") for m in range(1, 13)]
    snap = xr.DataArray(np.arange(12.0), dims="time", coords={"time": time}, name="pfull").to_dataset()
    rule = SimpleNamespace(
        climatology_years=(first, last), data_request_variable=SimpleNamespace(frequency="mon", dimensions=("time2",))
    )
    written = _ensure_climatology_bounds(snap, rule)["time"].values.astype("datetime64[s]")
    expect = (written - np.datetime64("1850-01-01T00:00:00")) / np.timedelta64(1, "D")
    member = tmp_path / "m"
    path = _tclm(member, first, last, _mean_of_years(first, last))
    assert repair.main([str(member), "--apply", "--no-repack", "--jobs", "1"]) == 0
    with nc.Dataset(path) as ds:
        np.testing.assert_allclose(ds["time"][:], expect, rtol=0, atol=1e-6)


def test_rerun_leaves_right_files_alone(tmp_path, repair, capsys):
    member = tmp_path / "m"
    _basin(member, fill=-999)
    path = _tclm(member, 1850, 1851, _mean_of_years(1850, 1851))
    assert repair.main([str(member), "--apply", "--no-repack", "--jobs", "1"]) == 0
    with nc.Dataset(path) as ds:
        tid = ds.tracking_id
    capsys.readouterr()
    assert repair.main([str(member), "--apply", "--no-repack", "--jobs", "1"]) == 0
    assert "# 0 repaired, 2 already right, 0 failed" in capsys.readouterr().out
    with nc.Dataset(path) as ds:
        assert ds.tracking_id == tid


def test_dry_run_changes_nothing(tmp_path, repair, capsys):
    member = tmp_path / "m"
    path = _basin(member)
    mtime = path.stat().st_mtime_ns
    assert repair.main([str(member), "--jobs", "1"]) == 0
    assert "would" in capsys.readouterr().out
    assert path.stat().st_mtime_ns == mtime
