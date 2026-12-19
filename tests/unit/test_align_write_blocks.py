"""Dask blocks are aligned to the netCDF chunks they are written into."""

import netCDF4
import numpy as np
import pytest
import xarray as xr

from pycmor.std_lib import files


def dataset(points, steps=60, block=1):
    rng = np.random.default_rng(0)
    data = rng.standard_normal((steps, points)).astype("f4")
    ds = xr.Dataset(
        {"rlds": (("time", "ncells"), data)},
        coords={"time": np.arange(float(steps))},
    )
    return ds.chunk({"time": block}), data


def encoding(points, step_chunk=27):
    return {
        "rlds": dict(
            chunksizes=(step_chunk, points),
            zlib=True,
            complevel=1,
            shuffle=True,
            quantize_mode="BitGroom",
            significant_digits=5,
            _FillValue=1e20,
        ),
        "time": {"_FillValue": None},
    }


def test_only_the_unaligned_dimension_is_rechunked():
    ds, _ = dataset(100)
    ds = ds.chunk({"time": 1, "ncells": 50})
    (out,), aligned = files._align_dask_blocks([ds], {"rlds": dict(chunksizes=(27, 25))})
    assert aligned
    assert out["rlds"].chunks == ((27, 27, 6), (50, 50))


def test_aligned_blocks_are_left_alone():
    ds, _ = dataset(100, block=27)
    (out,), aligned = files._align_dask_blocks([ds], encoding(100))
    assert aligned and out is ds


def test_variable_encoding_is_used_and_kept():
    ds, _ = dataset(100)
    ds["rlds"].encoding = dict(chunksizes=(30, 100), zlib=True)
    (out,), _ = files._align_dask_blocks([ds], None)
    assert out["rlds"].chunks[0] == (30, 30)
    assert out["rlds"].encoding["chunksizes"] == (30, 100)


def test_switched_off_writes_blocks_as_they_come(monkeypatch):
    monkeypatch.setenv("PYCMOR_ALIGN_WRITE_BLOCKS", "off")
    ds, _ = dataset(100)
    (out,), aligned = files._align_dask_blocks([ds], encoding(100))
    assert not aligned and out is ds


@pytest.mark.parametrize("points", [400, 401])
def test_written_values_and_chunks(tmp_path, monkeypatch, points):
    ds, data = dataset(points)
    written = {}
    for mode in ("off", "on"):
        monkeypatch.setenv("PYCMOR_ALIGN_WRITE_BLOCKS", mode)
        path = tmp_path / f"{mode}.nc"
        files._safe_to_netcdf(ds, path, encoding=encoding(points), unlimited_dims=["time"])
        with netCDF4.Dataset(path) as nc:
            assert nc["rlds"].chunking() == [27, points]
            written[mode] = nc["rlds"][:].filled(np.nan)
    # BitGroom keeps 5 significant digits either way; with an even number of
    # values per step the alternation lines up and the files are identical.
    np.testing.assert_allclose(written["on"], data, rtol=1e-4)
    if points % 2 == 0:
        np.testing.assert_array_equal(written["on"], written["off"])
    else:
        np.testing.assert_allclose(written["on"], written["off"], rtol=1e-5)
