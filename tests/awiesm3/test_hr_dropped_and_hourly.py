"""HR: products reduced from hourly fields, and products that are not delivered."""

from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
HR = REPO / "awi-esm3-veg-hr-variables"


def _rules():
    for path in sorted(HR.glob("*/cmip7_*.yaml")):
        doc = yaml.safe_load(path.read_text())
        if not isinstance(doc, dict):
            continue
        inherit = doc.get("inherit") or {}
        for rule in doc.get("rules") or []:
            yield path, inherit, rule


HOURLY = {
    "atmos.sfcWind.tavg-h10m-hxy-u.mon.glb": ("10u", "10v"),
    "atmos.sfcWind.tavg-h10m-hxy-u.day.glb": ("10u", "10v"),
    "atmos.hurs.tavg-h2m-hxy-u.mon.glb": ("2t", "2d"),
    "atmos.hurs.tavg-h2m-hxy-u.day.glb": ("2t", "2d"),
    "atmos.huss.tavg-h2m-hxy-u.mon.glb": ("2d", "sp"),
    "atmos.huss.tavg-h2m-hxy-u.day.glb": ("2d", "sp"),
}


@pytest.mark.parametrize("compound", sorted(HOURLY))
def test_nonlinear_surface_means_start_from_the_hourly_fields(compound):
    found = [(p, i, r) for p, i, r in _rules() if r.get("compound_name") == compound]
    assert len(found) == 1, compound
    _, inherit, rule = found[0]
    first, second = HOURLY[compound]
    assert rule["inputs"][0]["pattern"] == rf"atmos_1h_sfc_{first}_.*\.nc"
    assert rule["second_input_pattern"] == rf"atmos_1h_sfc_{second}_.*\.nc"
    # the hourly fields are on the native grid, not the remapped g129
    assert rule.get("grid_label", inherit.get("grid_label")) == "g122"
    assert "grid" not in rule


@pytest.mark.parametrize("compound", ["ocean.vsfsit.tavg-u-hxy-sea.mon.glb", "land.cLitterLut.tpt-u-hxy-multi.yr.glb"])
def test_not_delivered(compound):
    assert not [r["name"] for _, _, r in _rules() if r.get("compound_name") == compound]
