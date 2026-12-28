"""LPJ-GUESS litter pools lose the coarse woody debris that CMIPoutput.cpp adds to them."""

import sys
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "examples"))
import custom_steps as cs  # noqa: E402

MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec"


def _table(d, name, rows, decimals=4):
    lines = [f"Lon Lat Year {MONTHS}"] + [
        f"{lon} {lat} 1900 " + " ".join(f"{v:.{decimals}f}" for v in vals) for lon, lat, vals in rows
    ]
    (d / f"{name}_monthly.out").write_text("\n".join(lines) + "\n")


def _rule(tmp_path, name, cwd):
    rule = SimpleNamespace(
        inputs=[SimpleNamespace(path=tmp_path, pattern_str=f"*/run1/{name}_monthly.out")],
        name=f"{name}_mon",
        model_variable="Total",
        source_units="kg m-2",
        cwd_file=f"{cwd}_monthly.out",
    )
    rule.get = lambda key, default=None: getattr(rule, key, default)
    return rule


@pytest.fixture
def run(tmp_path):
    d = tmp_path / "19000101-19001231" / "run1"
    d.mkdir(parents=True)
    _table(d, "cLitter", [(10.0, 50.0, [3.0] * 12), (20.0, 40.0, [1.0] * 12)])
    _table(d, "cLitterCwd", [(10.0, 50.0, [2.25] * 12), (20.0, 40.0, [1.0001] * 12)])
    return tmp_path


def test_litter_minus_coarse_woody_debris(run):
    rule = _rule(run, "cLitter", "cLitterCwd")
    out = cs.subtract_lpjguess_cwd(cs.load_lpjguess_monthly(None, rule), rule)
    v = out["Total"]
    # cells come out north to south
    np.testing.assert_allclose(v.values[:, 0], 0.75)
    assert (v.values[:, 1] == 0.0).all()  # table rounding below zero becomes zero
    assert v.attrs["units"] == "kg m-2"


def test_more_debris_than_litter_is_an_error(run):
    d = run / "19000101-19001231" / "run1"
    _table(d, "cLitterCwd", [(10.0, 50.0, [3.5] * 12), (20.0, 40.0, [0.0] * 12)])
    rule = _rule(run, "cLitter", "cLitterCwd")
    with pytest.raises(ValueError, match="down to"):
        cs.subtract_lpjguess_cwd(cs.load_lpjguess_monthly(None, rule), rule)


def test_nitrogen_allows_only_its_own_rounding(run):
    d = run / "19000101-19001231" / "run1"
    _table(d, "nLitter", [(10.0, 50.0, [0.01] * 12), (20.0, 40.0, [0.01] * 12)], decimals=6)
    _table(d, "nLitterCwd", [(10.0, 50.0, [0.009] * 12), (20.0, 40.0, [0.010001] * 12)], decimals=6)
    rule = _rule(run, "nLitter", "nLitterCwd")
    out = cs.subtract_lpjguess_cwd(cs.load_lpjguess_monthly(None, rule), rule)
    assert (out["Total"].values[:, 1] == 0.0).all()
    # 2e-6 below zero is within the carbon rounding but not the nitrogen one
    _table(d, "nLitterCwd", [(10.0, 50.0, [0.009] * 12), (20.0, 40.0, [0.010002] * 12)], decimals=6)
    with pytest.raises(ValueError, match="down to"):
        cs.subtract_lpjguess_cwd(cs.load_lpjguess_monthly(None, rule), rule)


def test_every_hr_litter_pool_subtracts_its_debris():
    want = {
        "land.cLitter.tavg-u-hxy-lnd.mon.glb": "cLitterCwd_monthly.out",
        "land.cLitterSurf.tavg-u-hxy-lnd.mon.glb": "cLitterCwd_monthly.out",
        "land.nLitter.tavg-u-hxy-lnd.mon.glb": "nLitterCwd_monthly.out",
        "land.nLitterSurf.tavg-u-hxy-lnd.mon.glb": "nLitterCwd_monthly.out",
    }
    seen = {}
    for path in sorted((REPO / "awi-esm3-veg-hr-variables").glob("*/cmip7_*.yaml")):
        doc = yaml.safe_load(path.read_text())
        if not isinstance(doc, dict):
            continue
        pipelines = {p["name"]: p for p in doc.get("pipelines") or []}
        for rule in doc.get("rules") or []:
            if rule.get("compound_name") in want:
                steps = pipelines[rule["pipelines"][0]]["steps"]
                assert steps[1].endswith(":subtract_lpjguess_cwd"), rule["name"]
                seen[rule["compound_name"]] = rule["cwd_file"]
    assert seen == want
