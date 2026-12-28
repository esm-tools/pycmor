"""Integer flag variables (basin) carry the CMIP7 int_missing_value -999 as fill."""

import numpy as np
import xarray as xr

from pycmor.std_lib.chunking import get_encoding_with_chunks


def _basin(**encoding):
    da = xr.DataArray(np.array([1, 2, 3], dtype="int32"), dims="ncells", name="basin")
    da.attrs.update(flag_values=np.arange(11, dtype="int32"), flag_meanings=" ".join(f"m{i}" for i in range(11)))
    da.encoding.update(encoding)
    return da.to_dataset()


def test_flag_variable_keeps_the_table_fill_value():
    # set_variable_attrs puts the table header's int_missing_value here.
    enc = get_encoding_with_chunks(_basin(_FillValue=-999))
    assert enc["basin"]["_FillValue"] == -999


def test_flag_variable_defaults_to_cmip7_int_missing_value():
    # wcrp 2.4.0 ATTR004 rejected the netCDF default -2147483647.
    enc = get_encoding_with_chunks(_basin())
    assert enc["basin"]["_FillValue"] == -999
    assert enc["basin"]["_FillValue"].dtype == np.int32
