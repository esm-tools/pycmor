"""HR: monthly sea-ice means, pond and snowfall fractions, snm sign, nitrogen totals."""

import subprocess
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

HR = REPO / "awi-esm3-veg-hr-variables"
NAN = np.nan
DREQ = SimpleNamespace(
    frequency="mon",
    cell_methods="area: time: mean where sea_ice",
    table_header=SimpleNamespace(approx_interval=30.0),
)


class Rule(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self, key, default)


def rule(**kw):
    return Rule(cmor_variable="x", data_request_variable=DREQ, **kw)


DAYS = [cftime.DatetimeGregorian(2001, 1, d, 12) for d in range(1, 32)]
DAYS += [cftime.DatetimeGregorian(2001, 2, d, 12) for d in range(1, 29)]
MONTHS = [cftime.DatetimeGregorian(2001, 1, 16, 12), cftime.DatetimeGregorian(2001, 2, 15)]


def field(values, time, name="x", dims=("time", "nod2")):
    return xr.DataArray(np.asarray(values, dtype="f4"), dims=dims, coords={"time": time}, name=name)


@pytest.fixture
def a_ice(monkeypatch):
    a = np.full((59, 3), NAN)
    a[:, 0] = 0.5  # ice every day
    a[:5, 1], a[5:10, 1] = 0.1, 0.9  # ice on the first 10 days of January only
    a = field(a, DAYS, "a_ice")
    monkeypatch.setattr(cs, "_load_secondary_mf", lambda *args: a)
    return a


@pytest.mark.parametrize("chunks", [None, {"time": 7}])
def test_ice_area_weighted_mean(a_ice, chunks):
    x = np.where(np.isfinite(a_ice.values), 1.0, NAN)
    x[:5, 1] = 3.0
    x = field(x, DAYS)
    out = cs.ice_area_weighted_time_mean(x if chunks is None else x.chunk(chunks), rule())
    # (5 * 0.1 * 3 + 5 * 0.9 * 1) / (5 * 0.1 + 5 * 0.9) = 1.2; the plain mean is 2.
    np.testing.assert_allclose(out.values, [[1, 1.2, NAN], [1, NAN, NAN]], rtol=1e-6)


def test_hourly_flux_goes_to_the_days_of_a_ice(a_ice):
    hours = [cftime.DatetimeGregorian(2001, 1, d, h, 30) for d in range(1, 32) for h in range(24)]
    hours += [cftime.DatetimeGregorian(2001, 2, d, h, 30) for d in range(1, 29) for h in range(24)]
    x = field(np.arange(len(hours))[:, None] * np.ones((1, 4)), hours, dims=("time", "cell")).chunk({"time": 50})
    out = cs.reduce_to_ice_concentration_records(x, rule())
    assert out.dims == ("time", "cell")
    np.testing.assert_allclose(out.values[:, 0], np.arange(59) * 24 + 11.5)
    assert (out.time.values == a_ice.time.values).all()
    with pytest.raises(ValueError, match="no record"):
        cs.reduce_to_ice_concentration_records(x.isel(time=slice(0, 48)), rule())


def test_period_masks(a_ice):
    zeros = field(np.zeros((2, 3)), MONTHS)
    out = cs.mask_where_no_seaice_in_period(zeros, rule())
    np.testing.assert_array_equal(out.values, [[0, 0, NAN], [0, NAN, NAN]])
    rate = field([[2, NAN, NAN]] * 2, MONTHS)
    out = cs.zero_where_no_seaice_in_period(rate, rule())
    np.testing.assert_array_equal(out.values, [[2, NAN, 0], [2, 0, 0]])


def test_period_zero_keeps_land_missing_on_the_regridded_files(monkeypatch, tmp_path):
    monkeypatch.setattr(cs, "_load_secondary_mf", lambda *a: field([[[0.5, NAN, NAN]]] * 59, DAYS, dims=dims))
    dims = ("time", "lat", "lon")
    mask = tmp_path / "gr_fx.nc"
    xr.Dataset({"sftof": (("lat", "lon"), [[100.0, 100.0, 0.0]])}).to_netcdf(mask)
    rate = field([[[NAN, NAN, NAN]]] * 2, MONTHS, dims=dims)
    out = cs.zero_where_no_seaice_in_period(rate, rule(ocean_mask_file=str(mask)))
    np.testing.assert_array_equal(out.values[0, 0], [NAN, 0, NAN])


def test_ponds_and_snowfall_use_the_whole_month_ice_area(a_ice):
    x = field([[0.1, 0.05, NAN]] * 2, MONTHS)
    pond = cs.combine_with_ice_concentration(x, rule(ice_concentration_operation="divide"))
    np.testing.assert_allclose(pond.values, [[0.2, 0.05 / (5 / 31), NAN], [0.2, NAN, NAN]], rtol=1e-6)
    snow = cs.combine_with_ice_concentration(x, rule(ice_concentration_operation="multiply"))
    np.testing.assert_allclose(snow.values, [[0.05, 0.05 * 5 / 31, NAN], [0.05, NAN, NAN]], rtol=1e-6)
    with pytest.raises(ValueError, match="multiply or divide"):
        cs.combine_with_ice_concentration(x, rule())


def test_clips():
    x = field([[-2.0, 0.0, 300.0, NAN]], MONTHS[:1])
    np.testing.assert_array_equal(cs.clip_positive_to_zero(x, rule()).values, [[-2, 0, 0, NAN]])
    np.testing.assert_array_equal(cs.clip_to_maximum(x, rule(clip_maximum=100.0)).values, [[-2, 0, 100, NAN]])


def _docs(tier):
    (path,) = (HR / tier).glob("cmip7_awiesm3-veg-hr_*.yaml")
    doc = yaml.safe_load(path.read_text())
    return path, doc, {p["name"]: p.get("steps", []) for p in doc["pipelines"]}


def _steps(tier, name):
    _, doc, pipelines = _docs(tier)
    (found,) = [r for r in doc["rules"] if r["name"] == name]
    return found, [s.rsplit(":", 1)[-1].rsplit(".", 1)[-1] for s in pipelines[found["pipelines"][0]]]


WEIGHTED = {
    "core_seaice": ["sithick", "siu", "siv", "snd", "ts_seaice"],
    "lrcs_seaice": ["sispeed", "siflcondtop", "sitempbot", "sifb", "sifllattop", "siflsenstop"]
    + [f"{v}_seaice" for v in ("rsds", "rsus", "rlds", "rlus")],
}


@pytest.mark.parametrize("tier,name", [(t, n) for t, names in WEIGHTED.items() for n in names])
def test_intensive_monthly_products_are_weighted(tier, name):
    found, steps = _steps(tier, name)
    assert ".mon." in found["compound_name"]
    assert "ice_area_weighted_time_mean" in steps and "timeavg" not in steps
    assert found["aice_path"] and found["aice_pattern"].startswith("a_ice")
    if "regrid_oifs_to_fesom" in steps:
        assert steps.index("reduce_to_ice_concentration_records") < steps.index("regrid_oifs_to_fesom")


def test_other_monthly_recipes():
    found, steps = _steps("core_seaice", "simass")
    assert found["scale_factor"] == 910.0 and "mask_where_no_seaice" not in steps
    found, steps = _steps("cap7_seaice", "snw_seaice")
    assert steps.index("nan_to_zero") < steps.index("timeavg") < steps.index("mask_where_no_seaice_in_period")
    assert "combine_with_ice_concentration" in _steps("cap7_seaice", "prsn_seaice")[1]
    for name in ("sidconcth", "sidconcdyn"):
        steps = _steps("lrcs_seaice", name)[1]
        assert "zero_where_no_seaice_in_period" in steps and "nan_to_zero" not in steps
    for name in ("simpconc", "simpeffconc"):
        found, steps = _steps("lrcs_seaice", name)
        assert found["ice_concentration_operation"] == "divide" and found["clip_maximum"] == 100.0
        assert "combine_with_ice_concentration" in steps and "clip_to_maximum" in steps
    found, steps = _steps("lrcs_seaice", "snm")
    assert found["scale_factor"] == 290.0 and "clip_positive_to_zero" in steps
    assert _steps("lrcs_seaice", "sisnhc")[0]["inputs"][0]["pattern"].startswith("m_snow")
    assert _steps("veg_seaice", "sisnhc_day")[1].count("compute_sisnhc") == 1


def test_no_monthly_rule_is_masked_with_a_single_day():
    # These FESOM fields are written once a month in HR.
    monthly = ("m_ice", "apnd", "evap", "prec", "snow", "thdgr", "dyngr")
    for tier in ("core_seaice", "cap7_seaice", "lrcs_seaice"):
        _, doc, pipelines = _docs(tier)
        for r in doc["rules"]:
            if r["inputs"][0]["pattern"].startswith(monthly) and r.get("pipelines"):
                assert not any(s.endswith(":mask_where_no_seaice") for s in pipelines[r["pipelines"][0]]), r["name"]


def test_monthly_seaice_rule_names_are_unique_across_the_tiers():
    # ``rules:`` of a campaign picks rules by name in every tier.
    names = {}
    for path in HR.glob("*/cmip7_awiesm3-veg-hr_*.yaml"):
        for r in yaml.safe_load(path.read_text()).get("rules") or []:
            names.setdefault(r["name"], []).append((path.parent.name, ".mon." in r.get("compound_name", "")))
    shared = {
        n: tiers for n, tiers in names.items() if len(tiers) > 1 and any("seaice" in t and mon for t, mon in tiers)
    }
    assert not shared


def test_every_pipeline_step_exists():
    for tier in ("core_seaice", "cap7_seaice", "lrcs_seaice", "veg_seaice", "veg_land", "cap7_land"):
        _, doc, pipelines = _docs(tier)
        for steps in pipelines.values():
            for s in steps:
                if "custom_steps.py:" in s:
                    assert hasattr(cs, s.rsplit(":", 1)[1]), s
        for r in doc["rules"]:
            for name in r.get("pipelines", []):
                assert name in pipelines, (tier, r["name"], name)


def test_regridded_rules_read_the_regridded_ice(tmp_path):
    path, _, _ = _docs("core_seaice")
    doc = yaml.safe_load(path.read_text())
    for v in ("h_ice", "a_ice"):
        (tmp_path / f"{v}.fesom.gr.1900.nc").touch()
    doc["rules"] = [r for r in doc["rules"] if r["name"] == "sithick"]
    doc["rules"][0]["inputs"][0]["path"] = str(tmp_path)
    src, out = tmp_path / "in.yaml", tmp_path / "out.yaml"
    src.write_text(yaml.safe_dump(doc))
    subprocess.run([sys.executable, str(REPO / "examples/generate_gr_yaml.py"), str(src), str(out)], check=True)
    (found,) = yaml.safe_load(out.read_text())["rules"]
    assert found["aice_pattern"] == r"a_ice\.fesom\.gr\.\d{4}\.nc"


NITROGEN = {
    "nVeg_mon": ("nLeaf", ["nRoot", "nStem", "nOther"]),
    "nLand_mon": ("nLeaf", ["nRoot", "nStem", "nOther", "nLitter", "nSoil", "nProduct", "nMineral"]),
    "fNloss_mon": ("fNgas", ["fNleach"]),
}


@pytest.mark.parametrize("name", sorted(NITROGEN))
def test_nitrogen_totals_come_from_their_parts(name):
    first, others = NITROGEN[name]
    found, steps = _steps("veg_land", name)
    assert found["inputs"][0]["pattern"] == f"*/run1/{first}_monthly.out"
    assert found["add_files"] == [f"{x}_monthly.out" for x in others]
    assert steps[:2] == ["load_lpjguess_monthly", "add_lpjguess_tables"]


def test_add_lpjguess_tables(monkeypatch):
    def table(values, lon=(1.0, 2.0)):
        coords = {"time": MONTHS, "lon": ("ncells", list(lon)), "lat": ("ncells", [5.0, 6.0])}
        return xr.Dataset({"Total": (("time", "ncells"), values, {"units": "kg m-2"})}, coords=coords)

    tables = {
        "b.out": table([[1.0, 2.0]] * 2),
        "c.out": table([[10.0, 20.0]] * 2),
        "d.out": table([[0.0, 0.0]] * 2, (1.0, 3.0)),
    }
    monkeypatch.setattr(cs, "_LpjgSibling", lambda rule, name: name)
    monkeypatch.setattr(cs, "load_lpjguess_monthly", lambda data, name: tables[name])
    out = cs.add_lpjguess_tables(
        table([[100.0, 200.0]] * 2), rule(add_files=["b.out", "c.out"], model_variable="Total")
    )
    np.testing.assert_allclose(out["Total"].values, [[111.0, 222.0]] * 2)
    assert out["Total"].attrs == {"units": "kg m-2"}
    with pytest.raises(ValueError, match="same cells"):
        cs.add_lpjguess_tables(table([[1.0, 1.0]] * 2), rule(add_files=["d.out"], model_variable="Total"))
    with pytest.raises(ValueError, match="needs add_files"):
        cs.add_lpjguess_tables(table([[1.0, 1.0]] * 2), rule(model_variable="Total"))
