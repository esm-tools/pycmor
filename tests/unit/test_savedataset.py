"""Tests for saving dataset

General guide lines
===================

1. setgrid function returns `xr.Dataset` object if appropriate grid
   file is provided. Otherwise the data is still a `xr.DataArray`
   object.  This means saving data function should support both
   objects.

2. If data has chunks, then each chunk must be saved in a separate
   file.  When opening multiple files with `xr.mfdataset`, chunks are
   automatically created (one chunk per file)

3. If user provides a chunk size (timespan), it must be used instead.

4. When saving data to multiple files, save data function is also
   responsible for creating appropriate filenames. The time span
   (period) of each file is reflected in the filename but it is not
   the exact time span. It is snapped to the closest interval relative
   to data frequency. Tests should include checks for time span in the
   filename.

5. Avoid unnecessary data resampling when not required. Example: in a
   single time step dataset.


Table 2: Precision of time labels used in file names
|---------------+-------------------+-----------------------------------------------|
| Frequency     | Precision of time | Notes                                         |
|               | label             |                                               |
|---------------+-------------------+-----------------------------------------------|
| yr, dec,      | “yyyy”            | Label with the years recorded in the first    |
| yrPt          |                   | and last coordinate values.                   |
|---------------+-------------------+-----------------------------------------------|
| mon, monC     | “yyyyMM”          | For “mon”, label with the months recorded in  |
|               |                   | the first and last coordinate values; for     |
|               |                   | “monC” label with the first and last months   |
|               |                   | contributing to the climatology.              |
|---------------+-------------------+-----------------------------------------------|
| day           | “yyyyMMdd”        | Label with the days recorded in the first and |
|               |                   | last coordinate values.                       |
|---------------+-------------------+-----------------------------------------------|
| 6hr, 3hr,     | “yyyyMMddhhmm”    | Label 1hrCM files with the beginning of the   |
| 1hr,          |                   | first hour and the end of the last hour       |
| 1hrCM, 6hrPt, |                   | contributing to climatology (rounded to the   |
| 3hrPt,        |                   | nearest minute); for other frequencies in     |
| 1hrPt         |                   | this category, label with the first and last  |
|               |                   | time-coordinate values (rounded to the        |
|               |                   | nearest minute).                              |
|---------------+-------------------+-----------------------------------------------|
| subhrPt       | “yyyyMMddhhmmss”  | Label with the first and last time-coordinate |
|               |                   | values (rounded to the nearest second)        |
|---------------+-------------------+-----------------------------------------------|
| fx            | Omit time label   | This frequency applies to variables that are  |
|               |                   | independent of time (“fixed”).                |
|---------------+-------------------+-----------------------------------------------|

"""

from unittest.mock import Mock

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from pycmor.core.config import PycmorConfigManager
from pycmor.std_lib.coordinate_dtypes import coordinate_encoding
from pycmor.std_lib.files import _filename_time_range, save_dataset
from pycmor.std_lib.timeaverage import _get_time_method  # noqa: F401

# Tests for time-span in filename


def test_no_timespan_in_filename_when_no_time_dim_in_data():
    ncells = 100
    ds = xr.DataArray(
        np.random.rand(ncells),
        dims=[
            "ncells",
        ],
        name="notime",
    )
    rule = Mock()
    rule.data_request_variable.frequency = ""
    # rule = {"frequency_str": "", "time_method": "INSTANTANEOUS"}
    expected = ""
    result = _filename_time_range(ds, rule)
    assert expected == result, f"Must be empty string. Got: {result}"


frequency_str = (
    "yr",
    "yrPt",
    "dec",
    "mon",
    "monC",
    "monPt",
    "day",
    "6hr",
    "3hr",
    "1hr",
    "1hrCM",
    "6hrPt",
    "3hrPt",
    "1hrPt",
    "subhrPt",
    "fx",
)


@pytest.mark.parametrize("frequency", frequency_str)
def test__filename_time_range_allows_single_timestep(frequency):
    ds = xr.DataArray(
        np.random.random((1, 10)),
        coords={"time": pd.Timestamp("2020-01-02 10:10:10"), "ncells": list(range(10))},
        name="singleTS",
    )
    rule = Mock()
    rule.data_request_variable.frequency = frequency
    # rule = {
    #    "frequency_str": frequency,
    #    "time_method": _get_time_method(frequency),
    # }
    result = _filename_time_range(ds, rule)
    assert result == ""


@pytest.mark.parametrize("frequency", frequency_str)
def test__filename_time_range_multiple_timesteps(frequency):
    time = pd.date_range(
        "2020-01-01 15:12:13",
        "2021-01-01 06:15:17",
        freq="D",
    )
    ds = xr.DataArray(
        np.random.random((time.size, 2)),
        coords={
            "time": time,
            "ncells": [1, 2],
        },
        name="yeardata",
    )
    rule = Mock()
    rule.data_request_variable.frequency = frequency
    # rule = {
    #    "frequency_str": frequency,
    #    "time_method": _get_time_method(frequency),
    # }
    expected = {
        "yr": "2020-2020",
        "yrPt": "2020-2020",
        "dec": "2020-2020",
        "mon": "202001-202012",
        "monC": "202001-202012",
        "monPt": "202001-202012",
        "day": "20200101-20201231",
        "6hr": "202001011512-202012311512",
        "3hr": "202001011512-202012311512",
        "1hr": "202001011512-202012311512",
        "1hrCM": "202001011512-202012311512",
        "6hrPt": "202001011512-202012311512",
        "3hrPt": "202001011512-202012311512",
        "1hrPt": "202001011512-202012311512",
        "subhrPt": "20200101151213-20201231151213",
        "fx": "",
    }
    result = _filename_time_range(ds, rule)
    assert expected[frequency] == result


def test_save_dataset_saves_to_single_file_when_no_time_axis(tmp_path):
    t = tmp_path / "output"
    da = xr.DataArray([1, 2, 3], coords={"ncells": [1, 2, 3]}, dims=["ncells"])
    rule = Mock()
    rule.data_request_variable.table.table_id = "Omon"
    rule.data_request_variable.table_header.approx_interval = 30
    rule.cmor_variable = "CO2"
    rule.variant_label = "r1i1p1f1"
    rule.source_id = "GFDL-ESM2M"
    rule.experiment_id = "historical"
    rule.file_timespan = "1YE"
    rule.output_directory = t
    rule.coordinate_dtype = "keep"
    # rule["institution"] = "AWI"
    save_dataset(da, rule)


def test_save_dataset_saves_to_single_file(tmp_path):
    t = tmp_path / "output"
    dates = xr.cftime_range(start="2001", periods=24, freq="MS", calendar="noleap")
    da = xr.DataArray(np.arange(24), coords=[dates], dims=["time"], name="foo")
    rule = Mock()
    rule._pycmor_cfg = PycmorConfigManager.from_pycmor_cfg({})
    rule.data_request_variable.frequency = "mon"
    rule.data_request_variable.table.table_id = "Omon"
    rule.data_request_variable.table_header.approx_interval = 30
    rule.cmor_variable = "CO2"
    rule.variant_label = "r1i1p1f1"
    rule.source_id = "GFDL-ESM2M"
    rule.experiment_id = "historical"
    rule.file_timespan = "2YS"
    rule.output_directory = t
    save_dataset(da, rule)
    files = list(t.iterdir())
    assert len(files) == 1


def test_save_dataset_saves_to_multiple_files(tmp_path):
    t = tmp_path / "output"
    dates = xr.cftime_range(start="2001", periods=24, freq="MS", calendar="noleap")
    da = xr.DataArray(np.arange(24), coords=[dates], dims=["time"], name="foo")
    rule = Mock()
    rule._pycmor_cfg = PycmorConfigManager.from_pycmor_cfg({})
    rule.data_request_variable.frequency = "mon"
    rule.data_request_variable.table.table_id = "Omon"
    rule.data_request_variable.table_header.approx_interval = 30
    rule.cmor_variable = "CO2"
    rule.variant_label = "r1i1p1f1"
    rule.source_id = "GFDL-ESM2M"
    rule.experiment_id = "historical"
    rule.file_timespan = "6MS"
    rule.output_directory = t
    save_dataset(da, rule)
    files = list(t.iterdir())
    assert len(files) == 4


def test_save_dataset_with_custom_time_settings(tmp_path):
    """Test that custom time units and calendar are correctly applied when saving datasets."""
    # Create a simple dataset with time dimension
    dates = xr.date_range(start="2000-01-01", periods=2, freq="D", calendar="noleap", use_cftime=True)
    da = xr.DataArray(
        np.arange(2),
        coords=[dates],
        dims=["time"],
        name="test_var",
    )

    # Create a mock rule with custom time settings (following the pattern of other tests)
    rule = Mock()
    rule._pycmor_cfg = PycmorConfigManager.from_pycmor_cfg({})
    rule.data_request_variable = Mock()
    rule.data_request_variable.frequency = "day"
    rule.data_request_variable.table = Mock()
    rule.data_request_variable.table.table_id = "Amon"
    rule.data_request_variable.table_header = Mock()
    rule.data_request_variable.table_header.approx_interval = 1

    # Set other required attributes
    rule.cmor_variable = "tas"
    rule.variant_label = "r1i1p1f1"
    rule.source_id = "test_model"
    rule.experiment_id = "test_exp"
    rule.file_timespan = "1D"
    rule.output_directory = str(tmp_path)
    rule.inputs = []  # Mock the inputs attribute to avoid iteration errors
    rule.adjust_timestamp = None  # Add this to avoid the Mock object error

    # Set custom time units and calendar
    custom_units = "days since 1850-01-01"
    custom_calendar = "proleptic_gregorian"
    rule.time_units = custom_units
    rule.time_calendar = custom_calendar

    # Save the dataset
    save_dataset(da, rule)

    # Check that the file was created
    saved_files = list(tmp_path.glob("*.nc"))
    assert len(saved_files) > 0, "No NetCDF file was created"

    # Check the actual NetCDF file attributes using netCDF4 directly
    import netCDF4 as nc

    with nc.Dataset(saved_files[0], "r") as ncfile:
        assert "time" in ncfile.variables, "Time variable not found in saved dataset"
        time_var_nc = ncfile.variables["time"]

        # Check if our custom units and calendar are in the NetCDF file
        nc_units = getattr(time_var_nc, "units", None)
        nc_calendar = getattr(time_var_nc, "calendar", None)

        # Test against the NetCDF file directly
        assert nc_units == custom_units, f"NetCDF units do not match. Expected {custom_units}, got {nc_units}"
        assert (
            nc_calendar == custom_calendar
        ), f"NetCDF calendar does not match. Expected {custom_calendar}, got {nc_calendar}"

    # Also verify with xarray that the encoding is preserved
    with xr.open_dataset(saved_files[0]) as ds:
        assert "time" in ds.variables, "Time variable not found in saved dataset"
        time_var = ds.variables["time"]

        # Verify the encoding contains our custom units and calendar
        assert (
            time_var.encoding["units"] == custom_units
        ), f"XArray encoding units do not match. Expected {custom_units}, got {time_var.encoding['units']}"
        assert (
            time_var.encoding["calendar"] == custom_calendar
        ), f"XArray encoding calendar does not match. Expected {custom_calendar}, got {time_var.encoding['calendar']}"


@pytest.mark.parametrize("coord_name", ["lat", "lon", "latitude", "longitude"])
@pytest.mark.parametrize("input_dtype", [np.float32, np.float16])
def test_save_dataset_writes_geo_coords_as_float64(tmp_path, coord_name, input_dtype):
    """By default lat and lon are written as float64, the type in the CMIP7 coordinate table."""
    dates = xr.cftime_range(start="2001", periods=2, freq="MS", calendar="noleap")
    coords = {
        "time": dates,
        coord_name: np.array([-45.0, 0.0, 45.0], dtype=input_dtype),
    }
    da = xr.DataArray(
        np.zeros((2, 3), dtype=np.float32),
        coords=coords,
        dims=["time", coord_name],
        name="tos",
    )
    rule = Mock()
    rule._pycmor_cfg = PycmorConfigManager.from_pycmor_cfg({})
    rule.data_request_variable.frequency = "mon"
    rule.data_request_variable.table_header.approx_interval = 30
    rule.cmor_variable = "tos"
    rule.variant_label = "r1i1p1f1"
    rule.source_id = "AWI-ESM-3"
    rule.experiment_id = "historical"
    rule.file_timespan = "2YS"
    rule.output_directory = str(tmp_path)

    save_dataset(da, rule)

    saved = list(tmp_path.glob("*.nc"))
    assert len(saved) == 1
    with xr.open_dataset(saved[0]) as ds:
        assert ds[coord_name].dtype == np.float64, f"{coord_name} should be float64 on disk, got {ds[coord_name].dtype}"
    # the object passed in is not changed
    assert da.coords[coord_name].dtype == input_dtype


@pytest.mark.parametrize("bounds_name", ["lat_bnds", "lon_bnds", "lat_bounds", "lon_bounds"])
def test_save_dataset_writes_geo_bounds_as_float64(tmp_path, bounds_name):
    """By default the bounds are written as float64 too."""
    dates = xr.cftime_range(start="2001", periods=2, freq="MS", calendar="noleap")
    coord_name = "lat" if "lat" in bounds_name else "lon"
    coord_vals = np.array([-45.0, 0.0, 45.0], dtype=np.float32)
    bounds_vals = np.array([[-67.5, -22.5], [-22.5, 22.5], [22.5, 67.5]], dtype=np.float32)
    ds = xr.Dataset(
        {
            "tos": xr.DataArray(
                np.zeros((2, 3), dtype=np.float32),
                coords={"time": dates, coord_name: coord_vals},
                dims=["time", coord_name],
            ),
            bounds_name: xr.DataArray(bounds_vals, dims=[coord_name, "bnds"]),
        }
    )
    rule = Mock()
    rule._pycmor_cfg = PycmorConfigManager.from_pycmor_cfg({})
    rule.data_request_variable.frequency = "mon"
    rule.data_request_variable.table_header.approx_interval = 30
    rule.cmor_variable = "tos"
    rule.variant_label = "r1i1p1f1"
    rule.source_id = "AWI-ESM-3"
    rule.experiment_id = "historical"
    rule.file_timespan = "2YS"
    rule.output_directory = str(tmp_path)

    save_dataset(ds, rule)

    saved = list(tmp_path.glob("*.nc"))
    assert len(saved) == 1
    with xr.open_dataset(saved[0]) as result:
        assert (
            result[bounds_name].dtype == np.float64
        ), f"{bounds_name} should be float64 on disk, got {result[bounds_name].dtype}"
    # the object passed in is not changed
    assert ds[bounds_name].dtype == np.float32


def _coordinate_dataset_and_rule(tmp_path):
    """A float32 dataset with lat bounds, and a rule that really uses the chunking options."""
    ds = xr.Dataset(
        {
            "tos": (("time", "lat"), np.zeros((2, 3), dtype=np.float32)),
            "lat_bnds": (("lat", "bnds"), np.array([[-67.5, -22.5], [-22.5, 22.5], [22.5, 67.5]], dtype=np.float32)),
        },
        coords={
            "time": xr.date_range("2001", periods=2, freq="MS", calendar="noleap", use_cftime=True),
            "lat": np.array([-45.0, 0.0, 45.0], dtype=np.float32),
        },
    )
    rule = Mock()
    for name in (
        "netcdf_enable_chunking",
        "netcdf_chunk_algorithm",
        "netcdf_chunk_size",
        "netcdf_chunk_tolerance",
        "netcdf_chunk_prefer_time",
        "netcdf_compression_level",
        "netcdf_enable_compression",
        "coordinate_dtype",
        "coordinate_names",
        "time_units",
        "time_calendar",
    ):
        delattr(rule, name)  # otherwise the mock hides the configured value
    rule._pycmor_cfg = PycmorConfigManager.from_pycmor_cfg({})
    rule.data_request_variable.frequency = "mon"
    rule.data_request_variable.table_header.approx_interval = 30
    rule.cmor_variable = "tos"
    rule.variant_label = "r1i1p1f1"
    rule.source_id = "AWI-ESM-3"
    rule.experiment_id = "historical"
    rule.file_timespan = "2YS"
    rule.output_directory = str(tmp_path)
    return ds, rule


def _written_dtypes(tmp_path):
    (path,) = tmp_path.glob("*.nc")
    with xr.open_dataset(path) as ds:
        assert ds["tos"].encoding["zlib"], "the chunk encoding was not used, so the test proves nothing"
        assert ds["tos"].dtype == np.float32
        return ds["lat"].dtype, ds["lat_bnds"].dtype


def test_coordinate_dtype_default_survives_chunk_encoding(tmp_path):
    ds, rule = _coordinate_dataset_and_rule(tmp_path)
    returned = save_dataset(ds, rule)
    assert _written_dtypes(tmp_path) == (np.float64, np.float64)
    # only the file is different, not the data in memory
    for name in ("lat", "lat_bnds"):
        assert ds[name].dtype == returned[name].dtype == np.float32
        assert "dtype" not in ds[name].encoding


def test_coordinate_dtype_with_native_timespan_and_no_time(tmp_path):
    for name, select in {"native": lambda ds: ds, "fixed": lambda ds: ds.isel(time=0, drop=True)}.items():
        (tmp_path / name).mkdir()
        ds, rule = _coordinate_dataset_and_rule(tmp_path / name)
        rule.file_timespan = "file_native"
        rule.adjust_timestamp = None
        rule.netcdf_enable_chunking = name == "native"  # the chunks of a small dataset without time are too large
        source = tmp_path / f"{name}_source.nc"
        ds.to_netcdf(source)
        rule.inputs = [Mock(files=[source])]
        save_dataset(select(ds), rule)
        paths = list((tmp_path / name).glob("*.nc"))
        assert paths, name
        for path in paths:
            with xr.open_dataset(path) as written:
                assert written["lat"].dtype == written["lat_bnds"].dtype == np.float64, path


def test_coordinate_dtype_keep_leaves_the_data_alone(tmp_path, monkeypatch):
    monkeypatch.setenv("PYCMOR_COORDINATE_DTYPE", "keep")
    ds, rule = _coordinate_dataset_and_rule(tmp_path)
    save_dataset(ds, rule)
    assert _written_dtypes(tmp_path) == (np.float32, np.float32)


def test_coordinate_dtype_on_the_rule_wins(tmp_path):
    ds, rule = _coordinate_dataset_and_rule(tmp_path)
    rule.coordinate_dtype = "keep"
    save_dataset(ds, rule)
    assert _written_dtypes(tmp_path) == (np.float32, np.float32)


def test_coordinate_dtype_accepts_a_numpy_type(tmp_path):
    ds, rule = _coordinate_dataset_and_rule(tmp_path)
    rule.coordinate_dtype = "float32"
    save_dataset(ds.assign_coords(lat=ds["lat"].astype("float64")), rule)
    assert _written_dtypes(tmp_path) == (np.float32, np.float32)


@pytest.mark.parametrize("value", ["", "float16", "int32", "tabel"])
def test_coordinate_dtype_rejects_other_values(tmp_path, value):
    ds, rule = _coordinate_dataset_and_rule(tmp_path)
    rule.coordinate_dtype = value
    with pytest.raises(ValueError, match="coordinate_dtype"):
        save_dataset(ds, rule)


def test_coordinate_encoding_follows_the_table(tmp_path):
    _, rule = _coordinate_dataset_and_rule(tmp_path)
    ds = xr.Dataset(
        {"hur": (("time", "plev", "site"), np.zeros((1, 2, 2), dtype=np.float32))},
        coords={
            "time": [0.5],
            "plev": ("plev", np.array([100000, 92500]), {"bounds": "p_edges"}),
            "p_edges": (("plev", "bnds"), np.zeros((2, 2), dtype=np.float32)),
            "site": np.array([1, 2], dtype=np.int64),
            "lev": np.float32(1),  # some of its entries in the table have no type
            "basin": "global_ocean",
        },
    )
    # not in it: time, text, and the variable hur, which shares its name with an axis
    assert coordinate_encoding(ds, rule) == {
        "plev": {"dtype": "float64"},
        "p_edges": {"dtype": "float64"},
        "site": {"dtype": "int32"},
        "lev": {"dtype": "float64"},
    }


def test_coordinate_names_global_and_on_the_rule(tmp_path, monkeypatch):
    _, rule = _coordinate_dataset_and_rule(tmp_path)
    values = np.zeros((2, 2), dtype=np.float32)
    names = ("nav_lat", "nav_lat_bnds", "nav_lon")
    ds = xr.Dataset({name: (("y", "x"), values) for name in names})
    assert coordinate_encoding(ds, rule) == {}
    monkeypatch.setenv("PYCMOR_COORDINATE_NAMES", "nav_lat, nav_lon")
    rule._pycmor_cfg = PycmorConfigManager.from_pycmor_cfg({})
    assert set(coordinate_encoding(ds, rule)) == set(names)
    rule.coordinate_names = ["nav_lon"]
    assert coordinate_encoding(ds, rule) == {"nav_lon": {"dtype": "float64"}}
