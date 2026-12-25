"""HR fixes after the LR review of 2026-11-30: land and snow masks, grid metadata, sftgif withdrawn."""

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

import cftime
import netCDF4 as nc
import numpy as np
import pytest
import xarray as xr
import yaml

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "examples"))
import custom_steps as cs  # noqa: E402


@pytest.fixture(scope="module")
def repoint():
    spec = importlib.util.spec_from_file_location("repoint_hr_year", REPO / "examples" / "repoint_hr_year.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Rule(dict):
    def __init__(self, files, **kw):
        super().__init__(**kw)
        self.inputs = [SimpleNamespace(files=[str(f) for f in files])]


def _stream(d, name, var, values, year=1953, days=None):
    path = d / f"{name}_{year}-{year}.nc"
    values = np.asarray(values, dtype="f4")
    with nc.Dataset(path, "w") as ds:
        ds.createDimension("time_counter", None)
        dims = ["time_counter"]
        if values.ndim == 3:
            ds.createDimension("lat", values.shape[1])
            ds.createDimension("lon", values.shape[2])
            dims += ["lat", "lon"]
        else:
            ds.createDimension("cell", values.shape[1])
            dims += ["cell"]
        t = ds.createVariable("time_counter", "f8", ("time_counter",))
        t.units, t.calendar = f"days since {year}-01-01", "proleptic_gregorian"
        t[:] = np.arange(values.shape[0]) + 0.5
        ds.createVariable(var, "f4", dims)[:] = values
    return path


def _data(cells=2000, times=3, regular=None):
    time = [cftime.DatetimeProlepticGregorian(1953, 1, 1 + i, 12) for i in range(times)]
    if regular:
        return xr.DataArray(
            np.ones((times, *regular), "f4"), dims=("time", "lat", "lon"), coords={"time": time}, name="x"
        )
    return xr.DataArray(np.ones((times, cells), "f4"), dims=("time", "cell"), coords={"time": time}, name="x")


def test_land_mask_on_native_cells_uses_soil_type(tmp_path):
    slt = np.zeros((12, 2000))
    slt[:, :500] = 3  # land
    _stream(tmp_path, "atmos_mon_land_static_slt", "slt", slt)
    src = _stream(tmp_path, "atmos_mon_land_mrso", "mrso", np.ones((12, 2000)))
    rule = _Rule([src], name="mrso", compound_name="land.mrso.tavg-u-hxy-lnd.mon.glb")
    out = cs.mask_to_openifs_land(_data(), rule)
    assert np.isfinite(out.values[:, :500]).all() and np.isnan(out.values[:, 500:]).all()
    assert out.name == "x"
    np.testing.assert_array_equal(out.values[:, :500], 1.0)


def test_land_mask_on_the_regular_grid_uses_remapped_lsm(tmp_path):
    lsm = np.zeros((12, 4, 5))
    lsm[:, :2] = 0.7
    lsm[:, 2, 0] = 0.4
    _stream(tmp_path, "atm_remapped_1m_lsm", "lsm", lsm)
    src = _stream(tmp_path, "atm_remapped_1m_sd", "sd", np.ones((12, 4, 5)))
    rule = _Rule([src], name="snc", compound_name="land.snc.tavg-u-hxy-lnd.mon.glb")
    out = cs.mask_to_openifs_land(_data(regular=(4, 5)), rule)
    assert int(np.isfinite(out.values[0]).sum()) == 10


def test_other_brandings_pass_through(tmp_path):
    rule = _Rule([tmp_path / "atmos_day_x_1953-1953.nc"], name="snd", compound_name="land.snd.tavg-u-hxy-sn.day.glb")
    data = _data()
    assert cs.mask_to_openifs_land(data, rule) is data


def test_snow_mask_drops_snow_free_days(tmp_path):
    sd = np.zeros((3, 2000))
    sd[1, :10] = 0.01
    _stream(tmp_path, "atmos_day_land_sd", "sd", sd)
    src = _stream(tmp_path, "atmos_day_snow_tsns", "tsns", np.full((3, 2000), 273.16))
    rule = _Rule(
        [src], name="tsn_day", compound_name="land.tsn.tavg-u-hxy-lnd.day.glb", snow_mask_stream="atmos_day_land_sd"
    )
    out = cs.mask_where_no_snow(_data(), rule)
    assert int(np.isfinite(out.values).sum()) == 10
    assert np.isfinite(out.values[1, :10]).all()


def test_snow_mask_refuses_other_days(tmp_path):
    _stream(tmp_path, "atmos_day_land_sd", "sd", np.zeros((4, 2000)))
    src = _stream(tmp_path, "atmos_day_snow_tsns", "tsns", np.zeros((3, 2000)))
    rule = _Rule(
        [src], name="tsn_day", compound_name="land.tsn.tavg-u-hxy-lnd.day.glb", snow_mask_stream="atmos_day_land_sd"
    )
    with pytest.raises(ValueError, match="days"):
        cs.mask_where_no_snow(_data(), rule)


GRID = {
    "g122": ("50 km", {"area": "areacella"}),
    "g129": ("50 km", {"area": "areacella"}),
    "g130": ("25 km", {"area": "areacello", "volume": "volcello"}),
    "g132": ("25 km", {}),
}


def _rendered(repoint):
    for src in sorted((REPO / "awi-esm3-veg-hr-variables").glob("*/cmip7_awiesm3-veg-hr*.yaml")):
        doc = yaml.safe_load(repoint.repoint_yaml(src, "/work/run", "1953", "1pctCO2", model="hr"))
        yield src.parent.name, doc


def test_every_gridded_rule_carries_its_grid_resolution_and_measures(repoint):
    for tier, doc in _rendered(repoint):
        inherit = doc["inherit"]
        for rule in doc["rules"]:
            grid = rule.get("grid_label", inherit.get("grid_label"))
            if grid in GRID:
                got = (
                    rule.get("nominal_resolution", inherit.get("nominal_resolution")),
                    rule.get("grid_cell_measures", inherit.get("grid_cell_measures")),
                )
                assert got == GRID[grid], (tier, rule["name"])


def test_every_openifs_land_rule_is_masked_and_sftgif_is_gone(repoint):
    for tier, doc in _rendered(repoint):
        steps = {p["name"]: p.get("steps", []) for p in doc.get("pipelines") or []}
        for rule in doc["rules"]:
            assert not str(rule["compound_name"]).startswith("land.sftgif."), tier
            patterns = [i.get("pattern", "") for i in rule.get("inputs") or []]
            openifs = any(p.startswith(("atmos_", "atm_remapped_")) for p in patterns)
            if openifs and str(rule["compound_name"]).split(".")[2].endswith("-lnd"):
                used = [s for p in rule.get("pipelines") or [] for s in steps.get(p, [])]
                assert any(s.endswith(":mask_to_openifs_land") for s in used), (tier, rule["name"])
                names = [s.rsplit(".", 1)[-1].rsplit(":", 1)[-1] for s in used]
                assert names.index("mask_to_openifs_land") < names.index("set_global"), (tier, rule["name"])


def test_snow_mask_threshold_drops_residue(tmp_path):
    sd = np.full((3, 2000), 1e-9)
    sd[0, :7] = 0.02
    _stream(tmp_path, "atmos_day_land_sd", "sd", sd)
    src = _stream(tmp_path, "atmos_day_snow_tsns", "tsns", np.full((3, 2000), 273.16))
    rule = _Rule(
        [src],
        name="tsn_day",
        compound_name="land.tsn.tavg-u-hxy-lnd.day.glb",
        snow_mask_stream="atmos_day_land_sd",
        snow_mask_threshold=1.0e-8,
    )
    assert int(np.isfinite(cs.mask_where_no_snow(_data(), rule).values).sum()) == 7
