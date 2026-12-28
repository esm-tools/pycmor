"""HR "where air" pressure-level products: levels below the surface become missing."""

import sys
from pathlib import Path

import cftime
import netCDF4 as nc
import numpy as np
import pytest
import xarray as xr
import yaml

REPO = Path(__file__).resolve().parents[2]
HR = REPO / "awi-esm3-veg-hr-variables"
sys.path.insert(0, str(REPO / "examples"))
import custom_steps as cs  # noqa: E402

YEAR = 1953


@pytest.fixture(autouse=True)
def _fresh_cache():
    cs._load_secondary_mf_clear_cache()
    yield
    cs._load_secondary_mf_clear_cache()


def _sp_stream(path, hours, values):
    """sp on two cells at the given hours since YEAR-01-01."""
    with nc.Dataset(path, "w") as ds:
        ds.createDimension("time_counter", None)
        ds.createDimension("cell", 2)
        t = ds.createVariable("time_counter", "f8", ("time_counter",))
        t.units, t.calendar = f"hours since {YEAR}-01-01", "proleptic_gregorian"
        t[:] = hours
        v = ds.createVariable("sp", "f4", ("time_counter", "cell"))
        v.units = "Pa"
        v[:] = values


def _data(times, levels_hpa=(1000.0, 850.0, 500.0)):
    return xr.DataArray(
        np.ones((len(times), len(levels_hpa), 2), dtype="f4"),
        dims=("time", "pressure_levels", "cell"),
        coords={"time": times, "pressure_levels": ("pressure_levels", list(levels_hpa), {"units": "hPa"})},
        attrs={"units": "K"},
        name="t",
    )


def _rule(d, pattern, compound, point=False):
    return {
        "surface_pressure_path": str(d),
        "surface_pressure_pattern": pattern,
        "surface_pressure_variable": "sp",
        "surface_pressure_point": point,
        "compound_name": compound,
        "year": YEAR,
    }


def test_snapshots_use_the_instantaneous_surface_pressure(tmp_path):
    hours = np.arange(0, 48, 6.0)
    sp = np.tile([[95000.0, 101000.0]], (len(hours), 1))
    sp[2, 1] = 80000.0  # one stamp where 850 hPa is below ground in cell 1
    _sp_stream(tmp_path / f"atmos_6h_pt_sp_{YEAR}-{YEAR}.nc", hours, sp)
    times = [cftime.DatetimeProlepticGregorian(YEAR, 1, 1 + int(h) // 24, int(h) % 24) for h in hours]
    out = cs.mask_below_surface(
        _data(times), _rule(tmp_path, r"atmos_6h_pt_sp_.*\.nc", "atmos.ta.tpt-p3-hxy-air.6hr.glb", point=True)
    )
    assert out.attrs["units"] == "K"
    v = out.values
    assert np.isnan(v[:, 0, 0]).all()  # 1000 hPa under 950 hPa ground
    assert not np.isnan(v[:, 1:, 0]).any()
    assert not np.isnan(np.delete(v[:, :, 1], 2, axis=0)).any()
    assert np.isnan(v[2, :2, 1]).all() and not np.isnan(v[2, 2, 1])


def test_snapshot_without_its_stamp_is_an_error(tmp_path):
    _sp_stream(tmp_path / f"atmos_6h_pt_sp_{YEAR}-{YEAR}.nc", [0.0, 6.0], [[1e5, 1e5], [1e5, 1e5]])
    times = [cftime.DatetimeProlepticGregorian(YEAR, 1, 1, 3)]
    with pytest.raises(ValueError, match="no surface pressure"):
        cs.mask_below_surface(
            _data(times), _rule(tmp_path, r"atmos_6h_pt_sp_.*\.nc", "atmos.ta.tpt-p3-hxy-air.6hr.glb", point=True)
        )


def test_monthly_mean_uses_the_hourly_mean_of_the_month(tmp_path):
    hours = np.arange(0.5, (31 + 28) * 24, 1.0)
    sp = np.full((len(hours), 2), 101000.0)
    jan = hours < 31 * 24
    sp[jan, 0] = np.where(np.arange(jan.sum()) % 2 == 0, 98000.0, 101000.0)  # January mean 99500 Pa
    sp[~jan, 0] = 101000.0
    _sp_stream(tmp_path / f"atmos_1h_sfc_sp_{YEAR}-{YEAR}.nc", hours, sp)
    times = [cftime.DatetimeProlepticGregorian(YEAR, 1, 16, 12), cftime.DatetimeProlepticGregorian(YEAR, 2, 15)]
    out = cs.mask_below_surface(
        _data(times), _rule(tmp_path, r"atmos_1h_sfc_sp_.*\.nc", "atmos.zg.tavg-p19-hxy-air.mon.glb")
    )
    v = out.values
    assert np.isnan(v[0, 0, 0]) and not np.isnan(v[1, 0, 0])
    assert not np.isnan(v[:, 1:, :]).any() and not np.isnan(v[:, 0, 1]).any()


def test_a_short_interval_is_an_error(tmp_path):
    hours = np.arange(0.5, 20, 1.0)  # 20 of 24 hours on Jan 1
    _sp_stream(tmp_path / f"atmos_1h_sfc_sp_{YEAR}-{YEAR}.nc", hours, np.full((len(hours), 2), 1e5))
    with pytest.raises(ValueError, match="20 surface pressure samples"):
        cs.mask_below_surface(
            _data([cftime.DatetimeProlepticGregorian(YEAR, 1, 1, 12)]),
            _rule(tmp_path, r"atmos_1h_sfc_sp_.*\.nc", "atmos.ta.tavg-p19-hxy-air.day.glb"),
        )


def test_remapped_daily_mean_takes_one_sample_per_day(tmp_path):
    hours = np.arange(12.0, 3 * 24, 24.0)
    _sp_stream(tmp_path / f"atm_remapped_1d_sp_{YEAR}-{YEAR}.nc", hours, [[90000.0, 1e5]] * 3)
    times = [cftime.DatetimeProlepticGregorian(YEAR, 1, d, 12) for d in (1, 2, 3)]
    out = cs.mask_below_surface(
        _data(times), _rule(tmp_path, r"atm_remapped_1d_sp_.*\.nc", "atmos.ta.tavg-p19-hxy-air.day.glb")
    )
    v = out.values
    assert np.isnan(v[:, :1, 0]).all() and not np.isnan(v[:, 1:, 0]).any() and not np.isnan(v[:, :, 1]).any()


def _hr_rules():
    for path in sorted(HR.glob("*/cmip7_*.yaml")):
        doc = yaml.safe_load(path.read_text())
        if not isinstance(doc, dict):
            continue
        pipelines = {p["name"]: p for p in doc.get("pipelines") or []}
        inherit = doc.get("inherit") or {}
        for rule in doc.get("rules") or []:
            yield path, rule, pipelines, inherit


def test_every_hr_where_air_plev_rule_masks_with_the_right_stream():
    import re

    air = re.compile(r"\.(tavg|tpt)-(p\d+[a-z]*|\d+hPa)-hxy-air\.")
    seen = 0
    for path, rule, pipelines, inherit in _hr_rules():
        compound = rule.get("compound_name", "")
        if not air.search(compound):
            continue
        seen += 1
        names = rule.get("pipelines") or []
        assert len(names) == 1, f"{rule['name']} in {path.name}"
        steps = pipelines[names[0]]["steps"]
        masks = [s for s in steps if s.endswith(":mask_below_surface")]
        assert len(masks) == 1, rule["name"]
        assert steps.index(masks[0]) == steps.index("pycmor.std_lib.attributes.set_global") - 1
        assert steps.index(masks[0]) > steps.index("pycmor.std_lib.timeaverage.timeavg")
        branding, frequency = compound.split(".")[2:4]
        grid = rule.get("grid_label", inherit.get("grid_label"))
        pattern = rule["surface_pressure_pattern"]
        if branding.startswith("tpt"):
            assert rule["surface_pressure_point"] is True
            assert pattern == {"3hr": r"atmos_3h_pt_sp_.*\.nc", "6hr": r"atmos_6h_pt_sp_.*\.nc"}[frequency]
        else:
            assert not rule.get("surface_pressure_point")
            if grid == "g129":
                assert pattern == {"day": r"atm_remapped_1d_sp_.*\.nc", "mon": r"atm_remapped_1m_sp_.*\.nc"}[frequency]
            else:
                assert pattern == r"atmos_1h_sfc_sp_.*\.nc"
    assert seen == 20


def test_single_level_dataset_with_time_bounds(tmp_path):
    # ta700/wap500: extract_single_plevel drops the level, set_time_bounds adds time_bnds
    hours = np.arange(12.0, 3 * 24, 24.0)
    _sp_stream(tmp_path / f"atm_remapped_1d_sp_{YEAR}-{YEAR}.nc", hours, [[60000.0, 1e5]] * 3)
    times = [cftime.DatetimeProlepticGregorian(YEAR, 1, d, 12) for d in (1, 2, 3)]
    ta = xr.DataArray(np.ones((3, 2)), dims=("time", "cell"), coords={"time": times}, name="ta")
    ds = xr.Dataset({"ta": ta, "time_bnds": xr.DataArray(np.zeros((3, 2)), dims=("time", "bnds"))})
    rule = _rule(tmp_path, r"atm_remapped_1d_sp_.*\.nc", "atmos.ta.tavg-700hPa-hxy-air.day.glb")
    rule["target_plevel"] = 70000
    out = cs.mask_below_surface(ds, rule)
    assert np.isnan(out["ta"].values[:, 0]).all() and not np.isnan(out["ta"].values[:, 1]).any()
    assert (out["time_bnds"].values == 0).all()
