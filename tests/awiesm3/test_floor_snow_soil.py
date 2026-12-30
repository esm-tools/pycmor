"""HR: sea floor depth, soil layers of slthick, and snow depth on sea ice only where there is snow."""

import sys
from pathlib import Path
from types import SimpleNamespace

import cftime
import numpy as np
import xarray as xr
import yaml

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "examples"))
import custom_steps as cs  # noqa: E402

HR = REPO / "awi-esm3-veg-hr-variables"
NAN = np.nan


class Rule(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self, key, default)


def test_deptho_is_the_lower_interface_of_the_deepest_layer():
    edges = np.array([0.0, 50.0, 100.0, 910.0, 1040.0])
    mesh = xr.Dataset(
        {"depth_lev": ("ncells", [1, 2, 3]), "depth_bnds": ("edge", edges)},
        coords={"depth": 0.5 * (edges[1:] + edges[:-1])},
    )
    out = cs.compute_deptho(mesh, Rule(model_variable="deptho"))
    assert out.values.tolist() == [100.0, 910.0, 1040.0]
    counts = cs.compute_deptho(
        mesh.assign(depth_lev=mesh.depth_lev + 1), Rule(model_variable="deptho", depth_lev_counts_levels=True)
    )
    assert counts.values.tolist() == out.values.tolist()
    # the DARS2 mesh.nc has one more value after the deepest interface, 70 m below 6250 m
    junk = mesh.drop_vars("depth_bnds").assign(depth_bnds=("edge2", np.append(edges, 70.0)))
    assert cs.compute_deptho(junk, Rule(model_variable="deptho")).values.tolist() == out.values.tolist()


def test_slthick_has_the_layers_of_the_lpj_guess_profiles():
    grid = xr.DataArray(np.ones((1, 3)), dims=("time", "cell"), name="slt")
    out = cs.compute_slthick(grid, Rule(model_variable="slt"))
    assert dict(out["slt"].sizes) == {"depth": 15, "cell": 3}
    np.testing.assert_allclose(out["slt"], 0.1, rtol=1e-6)
    assert out["depth_bnds"].values[[0, 6, 14]].tolist() == [[0, 0.1], [0.6, 0.7], [1.4, 1.5]]


def test_monthly_snow_depth_is_weighted_over_the_days_with_snow(monkeypatch):
    time = [cftime.DatetimeGregorian(2001, 1, d, 12) for d in range(1, 32)]
    snow, ice = np.full((31, 3), NAN), np.full((31, 3), NAN)
    snow[:10, 0], ice[:10, 0] = 0.4, 0.5
    snow[10:20, 0], ice[10:20, 0] = 0.1, 1.0
    snow[20:, 0], ice[20:, 0] = 0.0005, 1.0  # bare ice, less than 1 mm
    snow[:, 1], ice[:, 1] = 0.0, 1.0  # never snow

    def field(values, name):
        return xr.DataArray(values.astype("f4"), dims=("time", "nod2"), coords={"time": time}, name=name)

    monkeypatch.setattr(cs, "_load_secondary_mf", lambda *a: field(ice, "a_ice"))
    dreq = SimpleNamespace(
        frequency="mon",
        cell_methods="area: time: mean where snow (for snow on sea ice only)",
        table_header=SimpleNamespace(approx_interval=30.0),
    )
    rule = Rule(model_variable="h_snow", cmor_variable="snd", data_request_variable=dreq, snow_cover_threshold=0.001)
    daily = cs.mask_snow_free(field(snow, "h_snow"), rule)
    assert np.isfinite(daily.values).sum(0).tolist() == [20, 0, 0]
    out = cs.ice_area_weighted_time_mean(daily, rule)
    np.testing.assert_allclose(out.values[0], [(10 * 0.4 * 0.5 + 10 * 0.1) / 15, NAN, NAN], rtol=1e-6)
    assert "more than 0.001 m of snow" in out.attrs["processing_note"]


def test_snow_depth_rules_mask_bare_ice_before_the_time_mean():
    for name, mean in (
        ("core_seaice/cmip7_awiesm3-veg-hr_seaice.yaml", ":ice_area_weighted_time_mean"),
        ("cap7_seaice/cmip7_awiesm3-veg-hr_cap7_seaice.yaml", ".timeavg"),
    ):
        doc = yaml.safe_load((HR / name).read_text())
        (rule,) = [r for r in doc["rules"] if ".snd." in r["compound_name"]]
        (steps,) = [p["steps"] for p in doc["pipelines"] if p["name"] == rule["pipelines"][0]]
        mask = next(i for i, s in enumerate(steps) if s.endswith(":mask_snow_free"))
        assert steps[mask + 1].endswith(mean)
