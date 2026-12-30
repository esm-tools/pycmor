"""repair_ocean_layer_bounds.py: published lev_bnds become the mesh layers, in place."""

import sys
from pathlib import Path

import netCDF4 as nc
import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "examples"))
import repair_ocean_layer_bounds as repair  # noqa: E402

EDGES = np.array([0.0, 5.0, 10.0, 20.0, 40.0])
CENTRES = (EDGES[:-1] + EDGES[1:]) / 2


def published(member, variable, lev, bounds):
    d = member / "glb" / "mon" / variable / "tavg-ol-hxy-sea" / "g130" / "v20261126"
    d.mkdir(parents=True)
    path = d / f"{variable}_tavg-ol-hxy-sea_mon_glb_g130_X_historical_r1i1p1f1_190001-190012.nc"
    with nc.Dataset(path, "w") as ds:
        ds.tracking_id, ds.history = "hdl:21.14107/old", "written"
        ds.createDimension("lev", len(lev))
        ds.createDimension("bnds", 2)
        ds.createVariable("lev", "f8", ("lev",))[:] = lev
        ds["lev"].bounds = "lev_bnds"
        ds.createVariable("lev_bnds", "f8", ("lev", "bnds"))[:] = bounds
        ds.createVariable(variable, "f4", ("lev",))[:] = np.arange(len(lev))
    return path


@pytest.fixture
def mesh(tmp_path):
    path = tmp_path / "mesh.diag.nc"
    with nc.Dataset(path, "w") as ds:
        ds.createDimension("nz", len(EDGES))
        ds.createVariable("nz", "f8", ("nz",))[:] = EDGES
    return path


def read(path):
    with nc.Dataset(path) as ds:
        return ds["lev_bnds"][:].data, ds.tracking_id, ds.history, ds[path.name.split("_")[0]][:].data


@pytest.mark.parametrize("cut", [0, 1])
def test_centres_and_interfaces(mesh, tmp_path, cut):
    member = tmp_path / "m"
    thetao = published(member, "thetao", CENTRES, repair.published_midpoints(CENTRES)[cut])
    difvho = published(member, "difvho", EDGES, repair.published_midpoints(EDGES)[cut])
    args = [str(member), "--mesh", str(mesh), "--jobs", "1"]
    before = read(thetao)
    assert repair.main(args) == 0 and read(thetao)[1] == before[1]  # dry run
    assert repair.main(args + ["--apply"]) == 0
    bounds, tracking_id, history, data = read(thetao)
    np.testing.assert_array_equal(bounds, np.column_stack((EDGES[:-1], EDGES[1:])))
    assert tracking_id != before[1] and history.endswith("written") and repair.TAG in history
    np.testing.assert_array_equal(data, before[3])
    np.testing.assert_array_equal(read(difvho)[0], [[0, 2.5], [2.5, 7.5], [7.5, 15], [15, 30], [30, 40]])
    assert repair.main(args + ["--apply"]) == 0 and read(thetao)[1] == tracking_id  # second run skips


def test_unknown_axis_or_bounds_fail(mesh, tmp_path, capsys):
    member = tmp_path / "m"
    published(member, "thetao", CENTRES + 1, repair.published_midpoints(CENTRES + 1)[0])
    published(member, "so", CENTRES, repair.published_midpoints(CENTRES)[0] + 1)
    assert repair.main([str(member), "--mesh", str(mesh), "--jobs", "1", "--apply"]) == 1
    assert "2 failed" in capsys.readouterr().out
