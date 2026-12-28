"""The data types that coordinates and their bounds get in the output files."""

import json
from functools import lru_cache
from importlib.resources import files

from ..core.config import parse_coordinate_dtype

_CMOR_TYPES = {"double": "float64", "real": "float32", "integer": "int32"}


@lru_cache(maxsize=None)
def _table_dtypes() -> dict:
    """Coordinate name -> type, from the CMIP7 coordinate table.

    Both names of an axis are included, e.g. ``latitude`` and its ``out_name`` ``lat``.
    Left out are text axes, and time, whose type belongs to the time encoding.
    """
    table = files("pycmor.data.cmip7").joinpath("CMIP7_coordinate.json")
    axes = json.loads(table.read_text(encoding="utf-8"))["axis_entry"]
    dtypes = {}
    for axis, entry in axes.items():
        dtype = _CMOR_TYPES.get(entry["type"])
        if dtype and entry["out_name"] != "time":
            dtypes[axis] = dtypes[entry["out_name"]] = dtype
    return dtypes


def _bounds_names(coord) -> tuple:
    linked = coord.attrs.get("bounds") or coord.encoding.get("bounds")
    return (linked, f"{coord.name}_bnds", f"{coord.name}_bounds")


def coordinate_encoding(ds, rule) -> dict:
    """The encoding that writes the coordinates and their bounds in the configured type.

    Two options control it, globally or on a rule. ``coordinate_dtype`` is ``table`` (the
    type in the CMIP7 coordinate table), ``keep`` (as they are) or the name of a NumPy type.
    ``coordinate_names`` lists variables to include that the table does not know; ``table``
    writes those as ``float64``, like CMOR does for an axis without a type.
    """
    dtype = getattr(rule, "coordinate_dtype", None)
    if isinstance(dtype, str):
        dtype = parse_coordinate_dtype(dtype)
    else:
        dtype = rule._pycmor_cfg("coordinate_dtype")
    if dtype == "keep":
        return {}
    extra = getattr(rule, "coordinate_names", None)
    if not isinstance(extra, (list, tuple)):
        extra = rule._pycmor_cfg("coordinate_names")

    present = set(ds.coords) | set(getattr(ds, "data_vars", ()))
    # Only real coordinates: "hur" is an axis in the table, but also a variable
    wanted = {name: d for name, d in _table_dtypes().items() if name in ds.coords}
    wanted.update({name: "float64" for name in extra if name in present})
    for name, table_dtype in list(wanted.items()):
        for bounds in _bounds_names(ds[name]):
            if bounds in present:
                wanted.setdefault(bounds, table_dtype)
    return {
        name: {"dtype": table_dtype if dtype == "table" else dtype}
        for name, table_dtype in wanted.items()
        if ds[name].dtype.kind in "fiu"
    }


def set_coordinate_encoding(da, rule):
    """Return ``da`` with ``coordinate_encoding`` set; the data and the input stay as they are."""
    encoding = coordinate_encoding(da, rule)
    if encoding:
        da = da.copy(deep=False)
        for name, enc in encoding.items():
            da[name].encoding.update(enc)
    return da
