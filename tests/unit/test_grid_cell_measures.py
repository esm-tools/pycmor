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


def test_grid_without_published_measures_writes_neither_attribute():
    ds = saved("area: areacello volume: volcello", grid_label="g238", grid_cell_measures={})
    assert "cell_measures" not in ds["tas"].attrs
    assert "external_variables" not in ds.attrs


def test_element_areacello_comes_from_elem_area_on_the_elem_dim(tmp_path):
    import pytest

    from pycmor.std_lib.cell_measures import compute_areacello_elements

    diag = tmp_path / "fesom.mesh.diag.nc"
    xr.Dataset({"elem_area": ("elem", np.array([1.0e6, 2.0e6, 3.0e6]))}).to_netcdf(diag)
    mesh = xr.Dataset({"triag_nodes": (("ntriags", "Three"), np.ones((3, 3), dtype="int32"))})
    rule = StubRule("", elem_area_file=str(diag))
    rule.model_variable = "areacello"
    area = compute_areacello_elements(mesh, rule)
    assert area.dims == ("elem",) and area.name == "areacello"
    assert area.attrs["units"] == "m2" and area.attrs["standard_name"] == "cell_area"
    np.testing.assert_array_equal(area.values, [1.0e6, 2.0e6, 3.0e6])
    # the areas must belong to this mesh
    with pytest.raises(ValueError, match="4 triangles"):
        compute_areacello_elements(mesh.isel(ntriags=[0, 1, 2, 2]), rule)


def test_hr_element_grid_rules_point_at_the_element_areacello():
    from pathlib import Path

    import yaml

    root = Path(__file__).resolve().parents[2] / "awi-esm3-veg-hr-variables"
    on_g132, fx = [], []
    for tier in root.glob("*/cmip7_awiesm3-veg-hr_*.yaml"):
        for r in yaml.safe_load(tier.read_text()).get("rules") or []:
            if r.get("grid_label") == "g132":
                (fx if r["compound_name"].startswith("ocean.areacello.") else on_g132).append(r)
    assert len(fx) == 1 and fx[0]["elem_area_file"].endswith("fesom.mesh.diag.nc")
    assert on_g132 and all(r.get("grid_cell_measures") == {"area": "areacello"} for r in on_g132)


def test_hr_tiers_hold_one_rule_per_compound_name():
    """The CMORizer refuses a tier with two rules for one compound name (cli147: areacello_elem)."""
    from collections import Counter
    from pathlib import Path

    import yaml

    root = Path(__file__).resolve().parents[2] / "awi-esm3-veg-hr-variables"
    for tier in root.glob("*/cmip7_awiesm3-veg-hr_*.yaml"):
        names = Counter(r.get("compound_name") for r in yaml.safe_load(tier.read_text()).get("rules") or [])
        assert not [n for n, k in names.items() if k > 1], tier.name
