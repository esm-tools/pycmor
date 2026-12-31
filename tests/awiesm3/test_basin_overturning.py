"""Overturning and basin transports against the flow across the latitude lines of a small ocean.

The ocean has an Atlantic and a Pacific, separated by land from 34S to 65N and joined in the north ("Bering Strait")
and in the south. The vertical velocity follows from continuity as in FESOM, so the overturning summed from it has to
equal the flow through the edges of each latitude line, layer by layer.
"""

import sys
from pathlib import Path

import cftime
import numpy as np
import pytest
import xarray as xr

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "examples"))
import custom_steps as cs  # noqa: E402

DZ = np.array([10.0, 20.0, 70.0])
METRES = 1.0e5  # per degree, the mesh is treated as a plane
TIME = [cftime.DatetimeGregorian(2001, 1, 15), cftime.DatetimeGregorian(2001, 2, 15)]


class Rule(dict):
    __getattr__ = dict.get


@pytest.fixture
def ocean(tmp_path, monkeypatch):
    nlon, nlat = 9, 47
    lon = np.repeat(-60.0 + 10.0 * np.arange(nlon), nlat)
    lat = np.tile(-45.0 + 2.7 * np.arange(nlat), nlon)
    faces = []
    for i in range(nlon - 1):
        for j in range(nlat - 1):
            if i == 3 and lat[j + 1] > -34.5 and lat[j] < 65.0:
                continue  # land between the basins
            a, b, c, d = i * nlat + j, (i + 1) * nlat + j, (i + 1) * nlat + j + 1, i * nlat + j + 1
            faces += [(a, b, c), (a, c, d)]
    faces = np.array(faces).T
    centre = np.stack([lon[faces].mean(axis=0), lat[faces].mean(axis=0)])

    # every edge once, its first element on the left (all triangles are counterclockwise)
    left, right = {}, {}
    for e, tri in enumerate(faces.T):
        for n0, n1 in zip(tri, np.roll(tri, -1)):
            if (n1, n0) in left:
                right[n1, n0] = e
            else:
                left[n0, n1] = e
    edges = np.array(list(left)).T
    elems = np.array([list(left.values()), [right.get(k, -1) for k in left]])
    middle = np.stack([lon[edges].mean(axis=0), lat[edges].mean(axis=0)])
    cross = np.concatenate([(centre[:, elems[s]] - middle) * METRES for s in (0, 1)])
    cross[2:, elems[1] < 0] = np.nan

    rng = np.random.default_rng(3)
    levels = rng.integers(3, 5, faces.shape[1])  # two or three layers of water
    area = rng.uniform(1.0, 2.0, (4, lat.size))
    basin = np.where(lon < -25.0, np.where(lat > 65.0, 11, 1), 2)
    basin = np.where(lat < -34.5, 10, basin)
    xr.Dataset(
        {
            "lon": ("nod2", lon),
            "lat": ("nod2", lat),
            "nz": ("nz", np.concatenate([[0.0], DZ.cumsum()])),
            "nlevels": ("elem", levels),
            "face_nodes": (("n3", "elem"), faces + 1),
            "nod_area": (("nz", "nod2"), area),
            "edge_nodes": (("n2", "edg_n"), edges + 1),
            "edge_face_links": (("n2", "edg_n"), np.where(elems < 0, np.nan, elems + 1.0)),
            "edge_cross_dxdy": (("n4", "edg_n"), cross),
        }
    ).to_netcdf(tmp_path / "fesom.mesh.diag.nc")
    xr.Dataset({"lat": ("nod2", lat)}).to_netcdf(tmp_path / "mesh.nc")
    mask = xr.Dataset({"basin": ("ncells", basin)})
    mask.basin.attrs.update(
        flag_values=[1, 2, 3, 10, 11],
        flag_meanings="atlantic_ocean pacific_ocean indian_ocean southern_ocean arctic_ocean",
    )
    mask.to_netcdf(tmp_path / "basin_mask.nc")

    wet = np.arange(3) < levels[:, None] - 1
    fields = {}

    def element(name, values):
        fields[name] = xr.DataArray(values, dims=("time", "elem", "nz1"), coords={"time": TIME}, name=name)

    for name, size in dict(u=0.1, v=0.1, bolus_u=0.02, bolus_v=0.02).items():
        element(name, rng.normal(0.0, size, (2, faces.shape[1], 3)) * wet)
    fields["dens_h"] = xr.DataArray(np.stack([DZ * wet] * 2), dims=("time", "elem", "ndens"), coords={"time": TIME})

    def inflow(u, v):
        """Flow into the nodes (time, layer, node), as FESOM sums it for the vertical velocity."""
        out = np.zeros((2, 3, lat.size))
        for side, sign in ((0, 1.0), (1, -1.0)):
            has = elems[side] >= 0
            e, dx, dy = elems[side][has], cross[2 * side][has], cross[2 * side + 1][has]
            flow = sign * (fields[v].values[:, e] * dx[:, None] - fields[u].values[:, e] * dy[:, None]) * DZ
            for t, k in np.ndindex(2, 3):
                np.add.at(out[t, k], edges[0][has], flow[t, :, k])
                np.add.at(out[t, k], edges[1][has], -flow[t, :, k])
        return out

    monkeypatch.setattr(cs, "_load_secondary_mf", lambda rule, key, *a: fields[key[: -len("_path")]])
    rule = Rule(model_variable="x", mesh_path=str(tmp_path), data_path=str(tmp_path), std_dens=[34.0, 35.0, 36.0])
    rule["basin_mask_file"] = str(tmp_path / "basin_mask.nc")
    for name in fields:
        rule[f"{name}_pattern"] = name
    return rule, fields, inflow, area, element, faces, levels


def northward_below(rule, fields, pairs):
    """Northward flow (time, interface, basin, line) below each interface through the edges of each line."""
    geo = cs._basin_geometry(rule)
    dx, dy, _ = cs._basin_line_matrices(geo)
    out = np.zeros((2, 4, 3, geo.lines.size))
    for t in range(2):
        u, v = (sum(fields[p[i]].values[t] for p in pairs) for i in (0, 1))
        flow = ((dx @ v - dy @ u) * DZ).reshape(3, geo.lines.size, 3)
        out[t, :3] = np.moveaxis(flow[:, :, ::-1].cumsum(axis=2)[:, :, ::-1], 2, 0)
    return out


def vertical_velocity(flow, area):
    up = np.concatenate([flow[:, ::-1].cumsum(axis=1)[:, ::-1], np.zeros_like(flow[:, :1])], axis=1)
    return xr.DataArray(up / area, dims=("time", "nz", "nod2"), coords={"time": TIME})


@pytest.mark.parametrize("parts", ["resolved", "total", "parameterized"])
def test_depth_overturning_is_the_flow_across_the_latitude(ocean, parts):
    rule, fields, inflow, area, *_ = ocean
    pairs = {"resolved": [("u", "v")], "parameterized": [("bolus_u", "bolus_v")]}
    pairs["total"] = pairs["resolved"] + pairs["parameterized"]
    w = vertical_velocity(sum(inflow(*p) for p in pairs[parts]), area)
    if parts == "parameterized":
        out = cs.compute_msftmmpa_depth(w, rule)["x"]
    else:
        if parts == "total":
            rule["bolus_pattern"] = "bolus_w"
        out = cs.compute_msftmz(w, rule)["x"]
    expected = -cs.FESOM_RHO0 * northward_below(rule, fields, pairs[parts])
    given = np.isfinite(out.values)
    np.testing.assert_allclose(out.values[given], expected[given], atol=1e-6 * np.abs(expected).max())
    assert given[0, 0, 0, 90] and not given[0, 0, 0, 54] and not given[0, 0, 1, 55]
    assert given[0, 0, 0, 55] and given[0, 0, 1, 56] and given[0, 0, 2, 45]
    assert out.lat.values[90] == 0.5


@pytest.mark.parametrize("parts", ["total", "parameterized"])
def test_density_overturning_equals_the_one_on_depth(ocean, parts, monkeypatch):
    # every density class fills one layer here, so both streamfunctions hold the same flow
    rule, fields, inflow, *_ = ocean

    def divergence(name, *pair):
        return xr.Dataset({name: (("time", "ndens", "nod2"), inflow(*pair))}, coords={"time": TIME})

    bolus = divergence("std_dens_DIVbolus", "bolus_u", "bolus_v")
    if parts == "parameterized":
        pairs, out = [("bolus_u", "bolus_v")], cs.compute_msftmmpa_density(bolus, rule)["x"]
    else:
        monkeypatch.setattr(cs, "_open_fesom_year_files", lambda *a: bolus)
        pairs = [("u", "v"), ("bolus_u", "bolus_v")]
        out = cs.compute_msftm_density(divergence("std_dens_DIV", "u", "v"), rule)["x"]
    expected = -cs._RHO0 * northward_below(rule, fields, pairs)[:, :3]
    for b, first in ((0, 56), (1, 56), (2, 45)):  # on density the Atlantic starts at 33.5S
        np.testing.assert_allclose(
            out.values[:, :, b, first:169], expected[:, :, b, first:169], atol=1e-6 * np.abs(expected).max()
        )
    np.testing.assert_array_equal(out.rho, [1034.0, 1035.0, 1036.0])


def test_strait_velocity_is_required(ocean):
    rule, fields, inflow, area, *_ = ocean
    del rule["u_pattern"]
    with pytest.raises(ValueError, match="Bering Strait"):
        cs.compute_msftmz(vertical_velocity(inflow("u", "v"), area), rule)


def test_a_node_counts_from_the_middle_of_its_band():
    div = xr.DataArray(np.eye(2)[None], dims=("time", "ndens", "nod2"))
    psi, lines = cs._msftm_density_streamfunction(div, np.array([10.6, 10.4]), np.array([1, 1]))
    per_node = -np.diff(np.concatenate([psi[0, :, 0], np.zeros((1, lines.size))]), axis=0)
    assert [lines[row != 0].max() for row in per_node] == [10.5, 9.5]


def test_heat_transport_of_a_uniform_flow_and_the_sum_of_the_basins(ocean):
    rule, fields, _, _, element, faces, levels = ocean
    ones = np.ones((2, faces.shape[1], 3))
    element("utemp", 0.3 * ones)
    element("vtemp", ones)
    rule.update(model_variable="hfbasin", edge_frame="rotated")
    out = cs.compute_hfbasin_tripyview(fields["vtemp"].rename("vtemp"), rule)["hfbasin"].isel(time=0)
    unit = cs.FESOM_VCPW * DZ.sum() * 10.0 * METRES  # one column of the mesh, 10 degrees wide
    np.testing.assert_allclose(out.sel(lat=slice(0, 60)) / unit, np.tile([[3.0], [4.0], [7.0]], 60), rtol=1e-6)
    np.testing.assert_allclose(out.sel(lat=slice(70, 78)).sum("basin") / unit, 16.0, rtol=1e-6)

    element("utemp", fields["u"].values * 5.0)
    element("vtemp", fields["v"].values * 5.0)
    out = cs.compute_hfbasin_tripyview(fields["vtemp"], rule)["hfbasin"].sel(lat=slice(-33, 78))
    np.testing.assert_allclose(out[:, 0] + out[:, 1], out[:, 2], atol=1e-9 * float(abs(out).max()))


def test_salt_transport_has_the_sign_and_the_edges_of_heat(ocean):
    rule, fields, _, _, element, *_ = ocean
    for tracer in ("temp", "salt"):
        element(f"u{tracer}", fields["u"].values * 5.0)
        element(f"v{tracer}", fields["v"].values * 5.0)
    heat = cs.compute_hfbasin_tripyview(fields["vtemp"], rule)["x"]
    salt = cs.compute_sltbasin_tripyview(fields["vsalt"], rule)["x"]
    np.testing.assert_allclose(salt.values, heat.values / cs.FESOM_VCPW * cs.FESOM_RHO0 * 1e-3, rtol=1e-12)


@pytest.mark.parametrize("uniform", [True, False])
def test_overturning_and_gyre_add_up_to_the_online_transport(ocean, uniform):
    rule, fields, _, _, element, faces, levels = ocean
    rng = np.random.default_rng(5)
    node = np.full((2, 9 * 47, 3), 5.0) if uniform else rng.uniform(0.0, 20.0, (2, 9 * 47, 3))
    temp = xr.DataArray(node, dims=("time", "nod2", "nz1"), coords={"time": TIME}, name="temp")
    on_elements = node[:, faces].mean(axis=1)
    for part in "uv":
        element(f"tracer_{part}", (fields[part].values + fields[f"bolus_{part}"].values) * on_elements)
        element(f"{part}temp", fields[f"tracer_{part}"].values)
    for name in ("tracer_u", "tracer_v"):
        rule[f"{name}_pattern"] = name
    total = cs.compute_hfbasin_tripyview(fields["vtemp"], rule)["x"]
    parts = {}
    for part in ("overturning", "gyre", "bolus"):
        rule.update(transport_component=part, transport_tracer="temp")
        parts[part] = cs.compute_basin_transport_component(temp, rule)["x"]
    scale = float(abs(total).max())
    np.testing.assert_allclose(parts["overturning"] + parts["gyre"], total, atol=1e-9 * scale)
    assert (float(abs(parts["gyre"]).max()) < 1e-9 * scale) == uniform
    element("utemp", fields["bolus_u"].values * on_elements)
    element("vtemp", fields["bolus_v"].values * on_elements)
    only = cs.compute_hfbasin_tripyview(fields["vtemp"], rule)["x"]
    np.testing.assert_allclose(parts["bolus"], only, atol=1e-9 * scale)
