"""repair_cell_measures.py: cell_measures back on the published g131/g132 ocean products."""

import importlib.util
import sys
from pathlib import Path

import netCDF4 as nc
import numpy as np
import pytest

REPO = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def repair():
    spec = importlib.util.spec_from_file_location("repair_cell_measures", REPO / "examples" / "repair_cell_measures.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod  # the worker processes pickle repair_file by module name
    spec.loader.exec_module(mod)
    return mod


def _file(member, freq, var, branding, grid, name, attrs=None, global_attrs=None):
    d = member / "glb" / freq / var / branding / grid / "v20261029"
    d.mkdir(parents=True, exist_ok=True)
    path = d / name
    with nc.Dataset(path, "w") as ds:
        ds.variable_id = var
        ds.tracking_id = "hdl:21.14107/old"
        ds.history = "2026-12-01T16:13:23Z: pycmor CMIP7 rewrite"
        for k, v in (global_attrs or {}).items():
            ds.setncattr(k, v)
        ds.createDimension("cell", 4)
        v = ds.createVariable(var, "f4", ("cell",))
        v[:] = np.arange(4, dtype="f4")
        for k, val in (attrs or {}).items():
            v.setncattr(k, val)
    return path


def _attrs(path):
    with nc.Dataset(path) as ds:
        v = ds[ds.variable_id]
        return getattr(v, "cell_measures", None), getattr(ds, "external_variables", None), ds.tracking_id, ds.history


def test_g131_gets_its_measures_back_and_right_files_stay(repair, tmp_path):
    member = tmp_path / "AWI-ESM3-4-2-veg-HR" / "1pctCO2" / "r1i1p1f1"
    _file(member, "fx", "areacello", "ti-u-hxy-u", "g131", "areacello_x.nc")
    _file(member, "fx", "volcello", "ti-ol-hxy-sea", "g131", "volcello_x.nc")
    tau80 = _file(member, "mon", "tauuo", "tavg-u-hxy-sea", "g131", "tauuo_x_198001-198012.nc")
    tau79 = _file(
        member,
        "mon",
        "tauuo",
        "tavg-u-hxy-sea",
        "g131",
        "tauuo_x_197901-197912.nc",
        {"cell_measures": "area: areacello"},
        {"external_variables": "areacello"},
    )
    dif = _file(member, "yr", "difmxylo", "tavg-ol-hxy-sea", "g131", "difmxylo_x_1999-1999.nc")

    assert repair.main([str(member), "--jobs", "1"]) == 0
    assert _attrs(tau80)[:2] == (None, None)  # a dry run changes nothing

    assert repair.main([str(member), "--jobs", "1", "--apply"]) == 0
    cm, ext, tid, hist = _attrs(tau80)
    assert (cm, ext) == ("area: areacello", "areacello")
    assert tid != "hdl:21.14107/old"
    first, *rest = hist.splitlines()
    assert "repair_cell_measures.py" in first and rest == ["2026-12-01T16:13:23Z: pycmor CMIP7 rewrite"]
    assert _attrs(dif)[:2] == ("area: areacello volume: volcello", "areacello volcello")
    assert _attrs(tau79)[2] == "hdl:21.14107/old"  # already right: untouched
    with nc.Dataset(tau80) as ds:
        np.testing.assert_array_equal(ds["tauuo"][:], np.arange(4))

    # a second run finds nothing to do
    before = _attrs(tau80)
    assert repair.main([str(member), "--jobs", "1", "--apply"]) == 0
    assert _attrs(tau80) == before


def test_g132_waits_for_its_areacello_and_gets_no_volume(repair, tmp_path):
    member = tmp_path / "m"
    hfx = _file(member, "mon", "hfx", "tavg-ol-hxy-sea", "g132", "hfx_x_185001-185012.nc")
    assert repair.main([str(member), "--jobs", "1", "--apply"]) == 2
    assert _attrs(hfx)[:2] == (None, None)

    _file(member, "fx", "areacello", "ti-u-hxy-u", "g132", "areacello_x.nc")
    assert repair.main([str(member), "--jobs", "1", "--apply"]) == 0
    assert _attrs(hfx)[:2] == ("area: areacello", "areacello")
