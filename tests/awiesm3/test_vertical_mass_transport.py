"""wmo: w times FESOM's nod_area at the layer interfaces, on the 56 layers of wo and umo."""

import importlib.util
from pathlib import Path

import numpy as np
import pytest
import xarray as xr
import yaml

REPO = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("custom_steps_wmo", REPO / "examples" / "custom_steps.py")
CUSTOM = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CUSTOM)

EDGES = np.array([0.0, 5.0, 10.0, 20.0, 40.0])
AREA = np.array([[4e6, 4e6], [3e6, 4e6], [2e6, 1e6], [1e6, 0.0], [0.0, 0.0]])


class Rule(dict):
    __getattr__ = dict.get


@pytest.fixture
def rule(tmp_path):
    # Like the DARS2 mesh.nc: one junk entry at the end of depth and depth_bnds.
    centres = np.append((EDGES[:-1] + EDGES[1:]) / 2, 12.0)
    xr.Dataset({"depth": ("level", centres), "depth_bnds": ("interface", np.append(EDGES, 1.0))}).to_netcdf(
        tmp_path / "mesh.nc"
    )
    xr.Dataset({"nod_area": (("nz", "nod2"), AREA)}).to_netcdf(tmp_path / "diag.nc")
    return Rule(grid_file=str(tmp_path / "mesh.nc"), volume_area_file=str(tmp_path / "diag.nc"), reference_density=1e3)


@pytest.mark.parametrize("lazy", [False, True])
def test_area_of_every_depth(rule, lazy):
    w = np.array([[0.0, 2.0, 4.0, 6.0, 0.0], [0.0, 1.0, 1.0, np.nan, np.nan]]).T
    w = xr.DataArray(w[None], dims=("time", "nz", "nod2"), name="w")
    out = CUSTOM.compute_vertical_mass_transport(w.chunk({"nz": 2}) if lazy else w, rule)
    assert out.name == "w"
    assert out.sizes["nz1"] == 4
    np.testing.assert_allclose(out["nz1"], [2.5, 7.5, 15.0, 30.0])
    out = out.transpose("time", "nz1", "nod2").values[0]
    np.testing.assert_allclose(out[:, 0], np.array([3.0, 7.0, 7.0, 3.0]) * 1e9)
    np.testing.assert_allclose(out[:3, 1], np.array([2.0, 2.5, 0.5]) * 1e9)
    assert np.isnan(out[3, 1])


def test_wrong_mesh_or_no_area_is_refused(rule):
    w = xr.DataArray(np.ones((5, 3)), dims=("nz", "nod2"), name="w")
    with pytest.raises(ValueError, match="nod_area has shape"):
        CUSTOM.compute_vertical_mass_transport(w, rule)
    with pytest.raises(ValueError, match="volume_area_file"):
        CUSTOM.compute_vertical_mass_transport(w, Rule())


def test_rule_uses_the_new_step():
    doc = yaml.safe_load(
        (REPO / "awi-esm3-veg-hr-variables" / "core_ocean" / "cmip7_awiesm3-veg-hr_ocean.yaml").read_text()
    )
    rule = next(r for r in doc["rules"] if r["compound_name"] == "ocean.wmo.tavg-ol-hxy-sea.mon.glb")
    steps = next(p for p in doc["pipelines"] if p["name"] == rule["pipelines"][0])["steps"]
    assert any(s.endswith(":compute_vertical_mass_transport") for s in steps)
    assert not any(s.endswith((":compute_mass_transport", ":rotate_vector_to_geographic")) for s in steps)
    assert rule["volume_area_file"].endswith("dars2/fesom.mesh.diag.nc")
