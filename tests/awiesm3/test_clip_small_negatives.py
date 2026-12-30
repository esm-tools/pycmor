"""clip_small_negatives clears roundoff below zero and nothing else."""

import importlib.util
from pathlib import Path

import numpy as np
import pytest
import xarray as xr
import yaml

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("custom_steps_clip", ROOT / "examples" / "custom_steps.py")
custom_steps = importlib.util.module_from_spec(spec)
spec.loader.exec_module(custom_steps)

VALUES = [np.nan, -3e-8, -5e-11, 0.0, 4e-14, 9e-11, 2e-9]


def _run(compound_name, **extra):
    data = xr.Dataset({"Total": ("ncells", np.array(VALUES), {"units": "kg m-2 s-1"})})
    return custom_steps.clip_small_negatives(data, {"compound_name": compound_name, **extra})["Total"]


def test_small_positive_values_and_missing_cells_stay():
    out = _run("land.fNdep.tavg-u-hxy-lnd.mon.glb")
    np.testing.assert_array_equal(out, [np.nan, -3e-8, 0.0, 0.0, 4e-14, 9e-11, 2e-9])
    assert out.attrs == {"units": "kg m-2 s-1"}


def test_threshold_can_be_set_by_the_rule():
    np.testing.assert_array_equal(_run("land.cVeg.tavg-u-hxy-lnd.mon.glb", clip_threshold=1e-7)[1:3], [0.0, 0.0])


@pytest.mark.parametrize("name", custom_steps._SIGNED_LAND_FLUXES)
def test_signed_fluxes_are_unchanged(name):
    np.testing.assert_array_equal(_run(f"land.{name}.tavg-u-hxy-lnd.mon.glb"), VALUES)


def test_signed_names_exist_in_the_land_rules():
    names = set()
    for tier in ("veg_land/cmip7_awiesm3-veg-hr_land", "cap7_land/cmip7_awiesm3-veg-hr_cap7_land"):
        config = yaml.safe_load((ROOT / f"awi-esm3-veg-hr-variables/{tier}.yaml").read_text())
        names |= {rule["compound_name"].split(".")[1] for rule in config["rules"]}
    assert set(custom_steps._SIGNED_LAND_FLUXES) <= names
