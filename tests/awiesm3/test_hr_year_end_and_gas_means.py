"""HR: end-of-year land tiles on 1 January of the next year, gas means weighted by the moles of air."""

import sys
from pathlib import Path
from types import SimpleNamespace

import cftime
import numpy as np
import pytest
import xarray as xr
import yaml

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "examples"))
import custom_steps as cs  # noqa: E402

from pycmor.std_lib.time_bounds import time_bounds  # noqa: E402

HR = REPO / "awi-esm3-veg-hr-variables"
LAND = yaml.safe_load((HR / "veg_land/cmip7_awiesm3-veg-hr_land.yaml").read_text())
GAS = yaml.safe_load((HR / "cap7_aerosol/cmip7_awiesm3-veg-hr_cap7_aerosol.yaml").read_text())
PINS = yaml.safe_load((REPO / "examples/production/awiesm3-veg-hr-cmip7-1/pins.yaml").read_text())
LUT = {"cProductLut_yr", "cSoilLut_yr", "cVegLut_yr", "fracLut_yr"}


class Rule(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self, key, default)


def load_tiles(path, **more):
    rows = "".join(f"{x} 0.0 {y} {y}.0 1 1 1\n" for y in (1989, 1990, 1991) for x in (0.0, 1.0))
    (path / "cVegLut_yearly.out").write_text("Lon Lat Year psl crp pst urb\n" + rows)
    rule = Rule(
        inputs=[SimpleNamespace(path=path, pattern_str="*.out")],
        model_variable="psl",
        source_units="kg m-2",
        year_start=1990,
        year_end=1990,
        name="cVegLut_yr",
        **more,
    )
    return cs.load_lpjguess_yearly_lut(None, rule)


def stamp(ds):
    request = SimpleNamespace(cell_methods="area: mean where sector time: point", frequency="yr", dimensions=("time1",))
    return time_bounds(ds, Rule(data_request_variable=request, approx_interval=365.0))["time"].values[0]


def test_the_state_after_december_is_stamped_on_the_next_first_of_january(tmp_path):
    ds = load_tiles(tmp_path, end_of_year_value=True)
    np.testing.assert_array_equal(ds["psl"].isel(landuse=0).values, [[1990.0, 1990.0]])
    t = stamp(ds)
    assert (t.year, t.month, t.day, t.hour) == (1991, 1, 1, 0)
    assert stamp(load_tiles(tmp_path)).year == 1990


def test_the_four_end_of_year_tiles_set_it():
    assert {r["name"] for r in LAND["rules"] if r.get("end_of_year_value")} == LUT
    assert {r["name"] for r in LAND["rules"] if ".tpt-" in r["compound_name"] and ".yr." in r["compound_name"]} == LUT


@pytest.fixture
def gas(tmp_path):
    rng = np.random.default_rng(1)
    lat, pressure = np.array([-75.0, -25.0, 25.0, 75.0]), np.array([1000.0, 10000.0, 50000.0, 98000.0])
    vmr = np.cumsum(rng.random((12, 4, 4)), axis=1) * 1e-6
    fields = {f"{g}_vmr": (("month", "level", "latitude"), vmr) for g in ("ch4", "co2")}
    fields["pressure"] = ("level", pressure)
    xr.Dataset(fields, {"month": np.arange(1, 13), "latitude": lat}).to_netcdf(tmp_path / "clim.nc")
    years = [cftime.DatetimeProlepticGregorian(y, 7, 2, 12) for y in range(1988, 1993)]
    for name, units in (("ch4", "ppb"), ("co2", "ppm")):
        record = ("time", [800.0, 810.0, 820.0, 830.0, 840.0], {"units": units})
        ds = xr.Dataset({name: record}, {"time": years})
        ds.time.encoding.update(units="days since 1850-01-01", calendar="proleptic_gregorian")
        ds.to_netcdf(tmp_path / f"{name}.nc")
    time = [cftime.DatetimeProlepticGregorian(1990, m, 15) for m in range(1, 13)]
    ps = xr.DataArray(
        70000.0 + 35000.0 * rng.random((12, 4, 2)),
        dims=("time", "lat", "lon"),
        coords={"time": time, "lat": [-60.0, -20.0, 10.0, 70.0], "lon": [0.0, 180.0]},
        name="sp",
    )
    rule = Rule(
        ghg_gas="ch4",
        ghg_climatology_file=str(tmp_path / "clim.nc"),
        ghg_forcing_file=str(tmp_path / "ch4.nc"),
        co2_forcing_file=str(tmp_path / "co2.nc"),
        forcing_year=None,
        model_variable="sp",
    )
    return ps, rule


def by_columns(ps, rule, name):
    """The same mean column by column: linear in sin(lat) as in radghg.F90, thin layers down to the surface."""
    with xr.open_dataset(rule.ghg_climatology_file) as d:
        vmr, lat, p = d[f"{name}_vmr"].values, d.latitude.values, d.pressure.values
    w, sinlat = np.cos(np.deg2rad(lat)), np.sin(np.deg2rad(lat))
    relative = vmr / ((vmr[:, -1] * w).sum() / (12 * w.sum()))
    monthly = np.einsum("oc,clj->olj", cs._ghgclim_time_weights(1990), relative)
    half = cs._ghgclim_half_levels(p)
    out = []
    for m in range(12):
        top = bottom = 0.0
        for j, y in enumerate(ps.lat.values):
            column = np.array([np.interp(np.sin(np.deg2rad(y)), sinlat, row) for row in monthly[m]])
            for surface in ps.values[m, j]:
                edges = np.linspace(0.0, surface, 20001)
                mid = 0.5 * (edges[1:] + edges[:-1])
                layer = np.clip(np.searchsorted(half, mid, side="right") - 1, 0, p.size - 1)
                top += column[layer].mean() * surface * np.cos(np.deg2rad(y))
                bottom += surface * np.cos(np.deg2rad(y))
        out.append(top / bottom)
    return np.array(out)


def test_the_gas_mean_is_weighted_by_the_moles_of_air(gas):
    ps, rule = gas
    out = cs.oifs_ghg_global_mean(ps, rule)
    with xr.open_dataset(rule.ghg_forcing_file, decode_times=xr.coders.CFDatetimeCoder(use_cftime=True)) as d:
        prescribed = [cs.oifs_ghg_mole_fraction(1990, m, d["ch4"], None) for m in range(1, 13)]
    np.testing.assert_allclose(out.values, by_columns(ps, rule, "ch4") * prescribed, rtol=2e-5)
    assert (out.dims, out.dtype, out.name, out.attrs) == (("time",), np.dtype("f8"), "sp", {"units": "ppb"})
    assert (out.values < 0.9 * np.array(prescribed)).all()
    ps[3, 1, 1] = np.nan
    with pytest.raises(ValueError, match="missing values"):
        cs.oifs_ghg_global_mean(ps, rule)


def test_co2mass_uses_the_same_mean_and_the_molar_masses_of_the_model(gas):
    ps, rule = gas
    with xr.open_dataset(rule.co2_forcing_file, decode_times=xr.coders.CFDatetimeCoder(use_cftime=True)) as d:
        ppm = np.array([cs.oifs_ghg_mole_fraction(1990, m, d["co2"], None) for m in range(1, 13)])
    air = ps.weighted(np.cos(np.deg2rad(ps.lat))).mean(("lat", "lon")).values * 4 * np.pi * 6371229.0**2 / 9.80665
    factor = cs._ghgclim_air_mean(ps, "co2", rule.ghg_climatology_file).values
    want = ppm * 1e-6 * 44.0095 / 28.9644 * air * factor
    np.testing.assert_allclose(cs.co2mass_from_prescribed_co2(ps, rule).values, want, rtol=1e-12)
    rule.ghg_climatology_file = None
    with pytest.raises(ValueError, match="ghg_climatology_file"):
        cs.co2mass_from_prescribed_co2(ps, rule)


def test_the_rules_use_it_and_the_files_are_pinned():
    rules = {r["name"]: r for r in GAS["rules"]}
    steps = {p["name"]: p["steps"] for p in GAS["pipelines"]}
    for name in ("ch4", "n2o", "cfc12"):
        rule = rules[f"{name}_mon"]
        assert (rule["ghg_gas"], rule["model_variable"]) == (name, "sp")
        assert rule["inputs"][0]["pattern"] == r"atm_remapped_1m_sp_.*\.nc"
        assert f"/{name}_input4MIPs" in rule["ghg_forcing_file"] and rule["ghg_forcing_file"] in PINS["inputs"]
        assert rule["ghg_climatology_file"] in PINS["inputs"]
        assert steps[rule["pipelines"][0]][2].endswith(":oifs_ghg_global_mean")
    assert rules["co2mass_mon"]["ghg_climatology_file"] in PINS["inputs"]
