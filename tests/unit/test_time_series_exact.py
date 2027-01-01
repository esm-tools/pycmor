"""Global means are written without BitGroom: 5 digits are steps of 5e-4 in a salinity of 34.7."""

from types import SimpleNamespace

import numpy as np
import xarray as xr

from pycmor.std_lib import files
from pycmor.std_lib.chunking import get_encoding_with_chunks, is_time_series

TIME = np.arange(12.0)
SERIES = xr.Dataset(
    {
        "so": ("time", np.full(12, 34.698265, "f4")),
        "time_bnds": (("time", "bnds"), np.stack([TIME, TIME + 1], 1)),
    },
    {"time": TIME},
)
FIELD = xr.Dataset({"tos": (("time", "ncells"), np.full((12, 4), 17.123456, "f4"))}, {"time": TIME})
RULE = SimpleNamespace(_pycmor_cfg=lambda key: 1 if key == "netcdf_compression_level" else True)


def test_only_variables_without_space_are_time_series():
    assert is_time_series(SERIES["so"])
    assert not is_time_series(SERIES["time_bnds"])
    assert not is_time_series(FIELD["tos"])
    assert not is_time_series(xr.DataArray(np.zeros(3), dims="lev"))


def test_encodings_round_fields_only():
    for enc in (get_encoding_with_chunks(SERIES), files._encoding_from_dask_chunks(SERIES, RULE)):
        assert "quantize_mode" not in enc["so"]
    for enc in (get_encoding_with_chunks(FIELD), files._encoding_from_dask_chunks(FIELD, RULE)):
        assert (enc["tos"]["quantize_mode"], enc["tos"]["significant_digits"]) == ("BitGroom", 5)


def test_rounding_is_declared_only_where_it_happened():
    out = files._add_cf_quantization_metadata(SERIES.copy(), SimpleNamespace())
    assert "quantization_info" not in out.variables
    assert "quantization" not in out["so"].attrs
    both = files._add_cf_quantization_metadata(xr.merge([SERIES, FIELD]), SimpleNamespace())
    assert both["tos"].attrs["quantization_nsd"] == 5
    assert "quantization" not in both["so"].attrs
