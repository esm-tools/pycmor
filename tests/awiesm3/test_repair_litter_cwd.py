"""repair_litter_cwd.py: published litter pools lose the coarse woody debris."""

import importlib.util
import sys
from pathlib import Path

import netCDF4 as nc
import numpy as np
import pytest

REPO = Path(__file__).resolve().parents[2]
MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec"
CELLS = [(10.0, 50.0), (20.0, 40.0)]  # LPJ-GUESS cells; the published grid has a third, ocean cell


@pytest.fixture(scope="module")
def repair():
    spec = importlib.util.spec_from_file_location("repair_litter_cwd", REPO / "examples" / "repair_litter_cwd.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _tables(run, values):
    d = run / "outdata" / "lpj_guess" / "19000101-19001231" / "run1"
    d.mkdir(parents=True)
    for name, per_cell in values.items():
        rows = [f"{lon} {lat} 1900 " + " ".join(f"{v:.4f}" for v in [x] * 12) for (lon, lat), x in zip(CELLS, per_cell)]
        (d / f"{name}_monthly.out").write_text(f"Lon Lat Year {MONTHS}\n" + "\n".join(rows) + "\n")


def _published(member, values):
    d = member / "glb" / "mon" / "cLitter" / "tavg-u-hxy-lnd" / "g122" / "v20261228"
    d.mkdir(parents=True)
    path = d / "cLitter_tavg-u-hxy-lnd_mon_glb_g122_X_historical_r1i1p1f1_190001-190012.nc"
    with nc.Dataset(path, "w") as ds:
        ds.tracking_id, ds.history = "hdl:21.14107/old", "written"
        ds.createDimension("time", 12)
        ds.createDimension("ncells", 3)
        ds.createVariable("longitude", "f8", ("ncells",))[:] = [10.0, 20.0, 200.0]
        ds.createVariable("latitude", "f8", ("ncells",))[:] = [50.0, 40.0, 0.0]
        v = ds.createVariable("cLitter", "f4", ("time", "ncells"), fill_value=np.float32(1e20))
        v.quantization_nsd = 5
        v[:] = np.tile(np.array(values + [1e20], "f4"), (12, 1))
    return path


def test_published_litter_becomes_litter_minus_debris(repair, tmp_path):
    run, member = tmp_path / "run", tmp_path / "m"
    _tables(
        run,
        {"cLitter": [3.0, 1.0], "cLitterCwd": [2.25, 0.5], "cLitterSurf": [2.5, 0.75], "cLitterSubSurf": [0.5, 0.25]},
    )
    path = _published(member, [3.0, 1.0])
    args = [str(member), "--run-root", str(run), "--no-repack", "--jobs", "1"]
    assert repair.main(args + ["--apply"]) == 0
    with nc.Dataset(path) as ds:
        v = ds["cLitter"][:]
        np.testing.assert_allclose(v[:, :2], [[0.75, 0.5]] * 12, rtol=1e-5)
        assert v.mask[:, 2].all() and ds.tracking_id != "hdl:21.14107/old"
    assert repair.main(args + ["--apply"]) == 0  # already repaired


def test_values_from_elsewhere_fail(repair, tmp_path):
    run, member = tmp_path / "run", tmp_path / "m"
    _tables(
        run,
        {"cLitter": [3.0, 1.0], "cLitterCwd": [2.25, 0.5], "cLitterSurf": [2.5, 0.75], "cLitterSubSurf": [0.5, 0.25]},
    )
    _published(member, [2.0, 1.0])
    assert repair.main([str(member), "--run-root", str(run), "--no-repack", "--jobs", "1"]) == 1
