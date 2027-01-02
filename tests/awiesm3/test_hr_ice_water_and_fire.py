"""HR: sea-ice water fluxes use FESOM's rhowat, fire emissions use the GFED4 savanna factors."""

import sys
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import xarray as xr
import yaml

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "examples"))
import custom_steps as cs  # noqa: E402

HR = REPO / "awi-esm3-veg-hr-variables"


class Rule(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self, key, default)


def test_sea_ice_water_fluxes_use_rhowat():
    doc = yaml.safe_load((HR / "lrcs_seaice/cmip7_awiesm3-veg-hr_lrcs_seaice.yaml").read_text())
    wanted = ("fw_ice", "fw_snw")
    rules = {r["name"]: r for r in doc["rules"] if r.get("model_variable") in wanted and r.get("scale_factor")}
    assert set(rules) == {"siflfwbot", "siflfwdrain", "siflfwbot_omon"}
    for rule in rules.values():
        assert rule["scale_factor"] == cs.FESOM_RHOWAT_ICE == 1025.0


@pytest.mark.parametrize(
    "species, grams",
    [("bc", 0.37), ("ch4", 1.94), ("co", 63.0), ("dms", 0.0013), ("oa", 2.62 * 1.6), ("so2", 0.48), ("nmvoc", 3.4)],
)
def test_fire_emission_factors(species, grams):
    """One kg of dry matter holds 0.488 kg of carbon."""
    carbon = xr.Dataset({"Total": ("time", [0.488])})
    out = cs.compute_fire_emission(carbon, Rule(emission_species=species, model_variable="Total"))
    np.testing.assert_allclose(out["Total"].values, [grams / 1000.0])
    assert out["Total"].attrs["units"] == "kg m-2 s-1"
