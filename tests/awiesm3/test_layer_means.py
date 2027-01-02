"""obvfsq, difvho, difvso and wo on the 56 ocean layers, with the deepest layer, on both grids."""

import importlib.util
import sys
from pathlib import Path

import numpy as np
import pytest
import xarray as xr
import yaml

REPO = Path(__file__).resolve().parents[2]
VARIABLES = REPO / "awi-esm3-veg-hr-variables"
NAN = np.nan


def load(name):
    spec = importlib.util.spec_from_file_location(f"{name}_layers", REPO / "examples" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


CUSTOM = load("custom_steps")
EDGES = np.array([0.0, 5.0, 10.0, 20.0, 40.0])
# One deep node with all four layers and one with two, as FESOM writes them: the HR output has
# the zeros of w at the sea floor and of Kv at both ends as missing values.
W = np.array([[1.0, 2.0, 4.0, 6.0, NAN], [1.0, 3.0, NAN, NAN, NAN]]).T
KV = np.array([[NAN, 2.0, 4.0, 6.0, NAN], [NAN, 3.0, NAN, NAN, NAN]]).T
N2 = np.array([[1.0, 1.0, 3.0, 5.0, 5.0], [2.0, 2.0, 2.0, NAN, NAN]]).T


class Rule(dict):
    __getattr__ = dict.get


@pytest.fixture
def mesh(tmp_path):
    # Like the DARS2 mesh.nc: one junk entry at the end of depth.
    centres = np.append((EDGES[:-1] + EDGES[1:]) / 2, 12.0)
    xr.Dataset({"depth": ("level", centres)}).to_netcdf(tmp_path / "mesh.nc")
    return str(tmp_path / "mesh.nc")


def layers(values, rule, step="interfaces_to_layers", lazy=False, name="x"):
    data = xr.DataArray(values[None], dims=("time", "nz1", "nod2"), name=name)
    out = getattr(CUSTOM, step)(data.chunk({"nz1": 2}) if lazy else data, rule)
    np.testing.assert_allclose(out["nz1"], [2.5, 7.5, 15.0, 30.0])
    return out.transpose("time", "nz1", "nod2")


@pytest.mark.parametrize("lazy", [False, True])
def test_missing_zero_at_the_ends_keeps_every_wet_layer(mesh, lazy):
    rule = Rule(grid_file=mesh, layer_mesh_file=mesh, missing_edge_is_zero=True)
    w = layers(W, rule, "average_w_interfaces_to_midpoints", lazy).values[0]
    np.testing.assert_allclose(w, np.array([[1.5, 3.0, 5.0, 3.0], [2.0, 1.5, NAN, NAN]]).T)
    kv = layers(KV, rule, lazy=lazy).values[0]
    np.testing.assert_allclose(kv, np.array([[1.0, 3.0, 5.0, 3.0], [1.5, 1.5, NAN, NAN]]).T)


def test_output_with_written_zeros_gives_the_same_and_no_layer_below_the_floor(mesh):
    rule = Rule(layer_mesh_file=mesh, missing_edge_is_zero=True)
    written = np.array([[0.0, 2.0, 4.0, 6.0, 0.0], [0.0, 3.0, 0.0, NAN, NAN]]).T
    np.testing.assert_allclose(layers(written, rule).values, layers(KV, rule).values)


def test_stratification_has_a_value_at_the_floor(mesh):
    out = layers(N2, Rule(layer_mesh_file=mesh, layer_mean_note="on the layers"))
    np.testing.assert_allclose(out.values[0], np.array([[1.0, 2.0, 4.0, 5.0], [2.0, 2.0, NAN, NAN]]).T)
    assert out.attrs["processing_note"] == "on the layers"


def test_regular_grid(mesh):
    data = xr.DataArray(KV.reshape(1, 5, 1, 2), dims=("time", "nz1", "lat", "lon"), name="Kv")
    rule = Rule(grid_file="regular.nc", layer_mesh_file=mesh, missing_edge_is_zero=True)
    out = CUSTOM.interfaces_to_layers(data, rule).transpose("time", "nz1", "lat", "lon")
    np.testing.assert_allclose(out.values[0, :, 0, 0], [1.0, 3.0, 5.0, 3.0])


def test_mesh_is_required(mesh):
    with pytest.raises(ValueError, match="layer_mesh_file"):
        layers(KV, Rule(grid_file=mesh))


def catalogue(path):
    doc = yaml.safe_load((VARIABLES / path).read_text())
    return doc, {r["name"]: r for r in doc["rules"]}, {p["name"]: p for p in doc["pipelines"]}


def test_rules():
    doc, rules, pipelines = catalogue("lrcs_ocean/cmip7_awiesm3-veg-hr_lrcs_ocean.yaml")
    generate = load("generate_gr_yaml")
    for name in ("obvfsq", "difvho", "difvso"):
        (pipeline,) = rules[name]["pipelines"]
        steps = pipelines[pipeline]["steps"]
        assert steps[2].endswith(":interfaces_to_layers")
        # the g131 twin stays
        assert not generate.pipeline_needs_fesom_mesh(pipelines[pipeline])
        assert bool(rules[name].get("missing_edge_is_zero")) == (name != "obvfsq")
        assert rules[name]["layer_mean_note"]
        assert rules[name]["layer_mesh_file"] == doc["inherit"]["grid_file"]
    _, rules, pipelines = catalogue("core_ocean/cmip7_awiesm3-veg-hr_ocean.yaml")
    assert rules["wo"]["missing_edge_is_zero"] is True
    # both need the native mesh, a g131 twin of wmo stopped the whole shard
    for name in ("wo", "wmo"):
        (pipeline,) = rules[name]["pipelines"]
        assert generate.pipeline_needs_fesom_mesh(pipelines[pipeline])
