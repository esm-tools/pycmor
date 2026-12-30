"""lev_bnds of the ocean model layers are the mesh interfaces, not midpoints between levels."""

from pathlib import Path

import numpy as np
import pytest
import xarray as xr
import yaml

from pycmor.std_lib.files import _ensure_ocean_layer_bounds, _ensure_vertical_bounds

HR = Path(__file__).resolve().parents[2] / "awi-esm3-veg-hr-variables"
EDGES = np.array([0.0, 5.0, 10.0, 20.0, 40.0])
CENTRES = (EDGES[:-1] + EDGES[1:]) / 2


@pytest.fixture
def rule(tmp_path):
    path = tmp_path / "mesh.nc"
    xr.Dataset({"nz": ("nz", -EDGES)}).to_netcdf(path)
    return {"layer_interfaces_file": str(path)}


def product(lev):
    return xr.Dataset({"thetao": ("lev", np.zeros(len(lev)))}, coords={"lev": ("lev", lev, {"positive": "down"})})


def test_layer_centres_get_the_interfaces(rule):
    ds = _ensure_vertical_bounds(product(CENTRES))
    assert ds.lev_bnds.values[1, 1] == 11.25  # halfway between 7.5 and 15 m
    out = _ensure_ocean_layer_bounds(ds, rule)
    np.testing.assert_array_equal(out.lev_bnds.values, np.column_stack((EDGES[:-1], EDGES[1:])))
    assert out.lev.attrs["bounds"] == "lev_bnds" and out.lev_bnds.dims == ds.lev_bnds.dims


def test_interface_values_stay_inside_the_water(rule):
    out = _ensure_ocean_layer_bounds(_ensure_vertical_bounds(product(EDGES)), rule)
    np.testing.assert_array_equal(out.lev_bnds.values, [[0, 2.5], [2.5, 7.5], [7.5, 15], [15, 30], [30, 40]])


def test_other_axes_and_rules_without_mesh_are_left_alone(rule):
    ds = _ensure_vertical_bounds(product(np.array([1.0, 2.0, 3.0, 4.0])))
    before = ds.lev_bnds.values.copy()
    np.testing.assert_array_equal(_ensure_ocean_layer_bounds(ds, rule).lev_bnds.values, before)
    np.testing.assert_array_equal(_ensure_ocean_layer_bounds(ds, {}).lev_bnds.values, before)


def test_interfaces_that_do_not_increase_are_an_error(tmp_path):
    # mesh.nc of DARS2 ends with 6000, 6250, 70 m
    path = tmp_path / "mesh.nc"
    xr.Dataset({"nz": ("n", np.r_[EDGES, 7.0])}).to_netcdf(path)
    with pytest.raises(ValueError, match="do not increase"):
        _ensure_ocean_layer_bounds(product(CENTRES), {"layer_interfaces_file": str(path)})


@pytest.mark.parametrize("tier", ["core_ocean", "cap7_ocean", "lrcs_ocean"])
def test_the_ocean_tiers_name_the_mesh(tier):
    (path,) = (HR / tier).glob("cmip7_awiesm3-veg-hr_*.yaml")
    inherit = yaml.safe_load(path.read_text())["inherit"]
    assert inherit["layer_interfaces_file"] == f"{inherit['mesh_path']}/fesom.mesh.diag.nc"
