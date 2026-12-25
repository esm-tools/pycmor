"""Every written file gets its own tracking_id and the date it was written,
also when one rule writes several files."""

import netCDF4
import numpy as np
import pandas as pd
import xarray as xr

from pycmor.std_lib import files

STALE = "2026-11-25T04:32:25Z"


def _dataset(start, n):
    time = pd.date_range(start, periods=n, freq="6h")
    ds = xr.Dataset({"ta": (("time", "cell"), np.zeros((n, 4), dtype="float32"))}, coords={"time": time})
    ds.attrs.update(
        tracking_id="hdl:21.14107/a9431a3e-8ed9-42c0-afb6-130126d024c2",
        creation_date=STALE,
        history=f"{STALE}: pycmor CMIP7 rewrite",
    )
    return ds


def _globals(path):
    with netCDF4.Dataset(path) as nc:
        return nc.tracking_id, nc.creation_date, nc.history


def test_split_files_get_their_own_tracking_id_and_creation_date(tmp_path):
    # A model year of 6-hourly point samples ends at 00:00 on 1 January and
    # is written as a year file plus a one-step file.
    datasets = [_dataset("2174-01-01T06:00", 1459), _dataset("2175-01-01T00:00", 1)]
    paths = [str(tmp_path / "year.nc"), str(tmp_path / "step.nc")]
    files._save_mfdataset_worker_or_sync(datasets, paths, {}, {}, is_dask=False, scheduler="synchronous")

    (id_year, date_year, hist_year), (id_step, date_step, _) = map(_globals, paths)
    assert id_year != id_step
    for tracking_id in (id_year, id_step):
        assert tracking_id.startswith("hdl:21.14107/") and len(tracking_id) == len("hdl:21.14107/") + 36
    assert STALE not in (date_year, date_step)
    assert hist_year == f"{date_year}: pycmor CMIP7 rewrite"
    # The caller's datasets keep their attributes.
    assert datasets[0].attrs["creation_date"] == STALE


def test_single_file_gets_a_fresh_identity(tmp_path):
    ds = _dataset("2170-01-01", 4)
    path = tmp_path / "one.nc"
    files._safe_to_netcdf(ds, path)
    tracking_id, creation_date, _ = _globals(path)
    assert tracking_id != ds.attrs["tracking_id"]
    assert creation_date != STALE and creation_date.endswith("Z")


def test_files_without_tracking_id_are_left_alone():
    ds = xr.Dataset({"x": ("n", [1.0])}, attrs={"title": "grid"})
    assert files._with_own_file_identity(ds) is ds
