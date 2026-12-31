"""HR: products reduced from hourly fields, and products that are not delivered."""

import json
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


NOT_DELIVERED = [
    "ocean.vsfsit.tavg-u-hxy-sea.mon.glb",
    "land.cLitterLut.tpt-u-hxy-multi.yr.glb",
    "land.laiLut.tavg-u-hxy-multi.mon.glb",
    "landIce.tsn.tavg-u-hxy-lnd.day.glb",
    "land.fNLitterSoil.tavg-u-hxy-lnd.mon.glb",
    "land.fLitterSoil.tavg-u-hxy-lnd.mon.glb",
    "land.fLitterFire.tavg-u-hxy-lnd.mon.glb",
    "land.fVegFire.tavg-u-hxy-lnd.mon.glb",
    "land.nppLeaf.tavg-u-hxy-lnd.mon.glb",
    "land.nppRoot.tavg-u-hxy-lnd.mon.glb",
    "land.nppStem.tavg-u-hxy-lnd.mon.glb",
    "land.nppOther.tavg-u-hxy-lnd.mon.glb",
    "ocean.difmxylo.tavg-ol-hxy-sea.yr.glb",
    "seaIce.sbl.tavg-u-hxy-si.mon.glb",
    "atmos.cls.tavg-al-hxy-u.mon.glb",
    "atmos.clis.tavg-al-hxy-u.mon.glb",
    "atmos.clws.tavg-al-hxy-u.mon.glb",
]


@pytest.mark.parametrize("compound", NOT_DELIVERED)
def test_not_delivered(compound):
    assert not [r["name"] for _, _, r in _rules() if r.get("compound_name") == compound]


@pytest.mark.parametrize(
    "compound",
    [
        "atmos.cli.tavg-al-hxy-u.mon.glb",
        "atmos.clivi.tavg-u-hxy-u.mon.glb",
        "atmos.clwvi.tavg-u-hxy-u.mon.glb",
        "atmos.clivi.tavg-u-hxy-u.day.glb",
        "atmos.clwvi.tavg-u-hxy-u.day.glb",
    ],
)
def test_the_comment_says_that_the_snow_is_missing(compound):
    request = json.loads((REPO / "src/pycmor/data/cmip7/all_var_info.json").read_text())["Compound Name"]
    (rule,) = [r for _, _, r in _rules() if r.get("compound_name") == compound]
    # a rule comment replaces the request comment, so it has to repeat it
    start = request[compound]["comment"].strip() + " Falling snow is not included,"
    assert rule["variable_attributes"]["comment"].startswith(start)
