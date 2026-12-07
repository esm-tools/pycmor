"""cell_measures follow the measures published on the rule's own output grid."""

from types import SimpleNamespace

import numpy as np
import xarray as xr

from pycmor.std_lib.files import _ensure_external_variables
from pycmor.std_lib.variable_attributes import restrict_cell_measures, set_variable_attrs


class StubRule(dict):
    model_variable = "tas"
    cmor_variable = "tas"

    def __init__(self, cell_measures, **attrs):
        super().__init__(**attrs)
        self.data_request_variable = SimpleNamespace(
            attrs={"standard_name": "air_temperature", "units": "K", "cell_measures": cell_measures},
            modeling_realm="atmos",
        )

    def _pycmor_cfg(self, key):
        return 1.0e20 if key.endswith("missing_value") else False


def saved(cell_measures, **attrs):
    da = xr.DataArray(np.zeros(3, dtype="float32"), dims="cell", name="tas")
    da = set_variable_attrs(da, StubRule(cell_measures, **attrs))
    return _ensure_external_variables(da.to_dataset())


def test_restrict_moves_pair_to_the_grid_measure():
    assert restrict_cell_measures("area: areacella", {"area": "areacellr"}) == "area: areacellr"
    assert restrict_cell_measures("area: areacellr", {"area": "areacella"}) == "area: areacella"


def test_restrict_drops_pairs_the_grid_has_no_measure_for():
    assert restrict_cell_measures("area: areacello volume: volcello", {"area": "areacello"}) == "area: areacello"
    assert restrict_cell_measures("area: areacello volume: volcello", {}) == ""
    both = {"area": "areacello", "volume": "volcello"}
    assert restrict_cell_measures("area: areacello volume: volcello", both) == "area: areacello volume: volcello"


def test_without_grid_measures_the_data_request_value_is_kept():
    ds = saved("area: areacella")
    assert ds["tas"].attrs["cell_measures"] == "area: areacella"
    assert ds.attrs["external_variables"] == "areacella"


def test_external_variables_name_the_measure_of_the_output_grid():
    ds = saved("area: areacella", grid_label="g271", grid_cell_measures={"area": "areacellr"})
    assert ds["tas"].attrs["cell_measures"] == "area: areacellr"
    assert ds.attrs["external_variables"] == "areacellr"


def test_grid_with_two_area_measures_keeps_the_requested_one():
    both = {"area": ["areacella", "areacellr"]}
    assert restrict_cell_measures("area: areacellr", both) == "area: areacellr"
    assert restrict_cell_measures("area: areacella", both) == "area: areacella"
    # A measure the grid does not publish goes to the grid's first one.
    assert restrict_cell_measures("area: areacello", both) == "area: areacella"
    ds = saved("area: areacellr", grid_label="g235", grid_cell_measures=both)
    assert ds["tas"].attrs["cell_measures"] == "area: areacellr"
    assert ds.attrs["external_variables"] == "areacellr"


def test_grid_without_published_measures_writes_neither_attribute():
    ds = saved("area: areacello volume: volcello", grid_label="g238", grid_cell_measures={})
    assert "cell_measures" not in ds["tas"].attrs
    assert "external_variables" not in ds.attrs
