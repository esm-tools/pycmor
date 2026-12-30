"""
Custom processing steps for pycmor pipelines.

Steps are organized by reusability:
- Generic steps (load_gridfile): work with any model/realm
- Ocean fx steps (compute_deptho, etc.): FESOM-specific but pattern is reusable
- Vertical integration: generic ocean/atmosphere

Function index (keep this list in sync when adding/removing steps; helps avoid duplicates):

  Loaders / generic
    load_basin_mask, load_gridfile, _load_secondary_mf,
    load_lpjguess_monthly, load_lpjguess_yearly,
    broadcast_yearly_to_monthly, clip_small_negatives, clip_floor_zero,
    load_lpjguess_yearly_lut, load_lpjguess_monthly_lut,
    sum_lpjguess_monthly_files

  Vector rotation (FESOM rotated frame -> geographic)
    rotate_vector_to_geographic, _fesom_vector_r2g_coeffs, _spherical_centroids

  Generic scaling / arithmetic / selection
    scale_by_constant, fraction_to_percent, compute_square,
    compute_constant_field, compute_temporal_diff,
    extract_bottom, extract_surface, extract_single_plevel,
    select_southern_hemisphere, integrate_over_hemisphere, vertical_integrate

  Ocean fx (FESOM mesh)
    compute_deptho, compute_sftof, compute_thkcello_fx,
    compute_masscello_fx, compute_volcello_fx, compute_volcello_time

  Ocean diagnostics
    compute_density, compute_zostoga, compute_msftbarot,
    compute_mass_transport, compute_salt_transport,
    compute_salt_transport_integrated, compute_heat_transport,
    compute_msftmz, compute_hfbasin, compute_sltbasin,
    compute_msftm_density, compute_msftmmpa_depth, compute_msftmmpa_density,
    _node_edge_length, _elem_geometry,
    _load_basin_nodes, _mesh_nodes, _elem_lat_area, _basin_lat_sum

  Sea ice
    compute_sitimefrac, compute_siflcondtop, compute_sihc,
    compute_sisnhc, compute_sisnhc_from_msnow, compute_snd_from_msnow,
    compute_sitempbot, compute_sifb, compute_simpeffconc,
    compute_sispeed, compute_ice_mass_transport,
    compute_sistressave, compute_sistressmax, compute_slthick

  Atmosphere
    compute_surface_pressure, compute_sfcwind, compute_hurs, compute_hur_ml,
    compute_huss, compute_clwvi, compute_snc, compute_areacella, compute_rtmt,
    apply_variable_attributes, sum_variables, oifs_pextra_tendency,
    select_lowest_model_level, select_climatology_window, oifs_half_level_pressure,
    oifs_ghg_climatology_field, as_monthly_climatology

  Land / LPJ-GUESS
    compute_fire_emission, compute_mrtws, compute_snd,
    compute_mrsow, compute_sftgif, compute_mrsofc, compute_rootd
"""

import contextlib
import glob as _glob
import logging
import os as _os
import pathlib
import re as _re
from typing import Optional

import numpy as np
import pint
import xarray as xr

from pycmor.std_lib.basins import BASIN_IDS, BASIN_NAMES, canonical_basin_ids

# Constants of the FESOM2 build the AWI-ESM3 runs use (fesom-2.7). Conversions
# to mass and energy must use the model's own values, not textbook ones, or
# budgets built from the published fields do not close.
#   FESOM_RHO0        Boussinesq reference density, density_0 in oce_modules.F90
#   FESOM_VCPW        rho*cp the ocean converts heat fluxes with, vcpw in oce_modules.F90
#   FESOM_RHOSNO      snow density, rhosno in MOD_ICE.F90
#   FESOM_RHOICE      ice density, rhoice in MOD_ICE.F90
#   FESOM_RHOWAT_ICE  water density of the ice model, rhowat in MOD_ICE.F90
FESOM_RHO0 = 1030.0
FESOM_VCPW = 4.2e6
FESOM_RHOSNO = 290.0
FESOM_RHOICE = 910.0
FESOM_RHOWAT_ICE = 1025.0

logger = logging.getLogger(__name__)


# ============================================================
# Generic steps — reusable across models and realms
# ============================================================


def load_basin_mask(data, rule):
    """
    Load a FESOM basin mask file as an xarray Dataset.

    Reads the path from rule.basin_mask_file. Renames the horizontal
    dimension ``ncells`` (as used in the mask file) to ``nod2`` so the
    result matches FESOM output and downstream steps (map_dimensions,
    set_coordinates) treat it as a surface field on the unstructured mesh.
    """
    basin_file = rule.get("basin_mask_file")
    if basin_file is None:
        raise ValueError("Rule must specify 'basin_mask_file' for load_basin_mask step")
    logger.info(f"Loading basin mask file: {basin_file}")
    ds = xr.open_dataset(basin_file)
    if "ncells" in ds.dims:
        ds = ds.rename({"ncells": "nod2"})
    return ds


def remap_flags_to_data_request(data, rule):
    """
    Recode a flag variable to the flag_values the data request assigns to
    each flag meaning, and write the data request's full flag set.

    The FESOM basin mask numbers its basins 1, 2, 3, 10, 11 (atlantic,
    pacific, indian, southern, arctic). The table fixes 0..10 with other
    meanings (2 = atlantic, 3 = pacific, ...), so a reader decoding with
    the table's codes got the wrong basin (cli127). The mapping goes by
    meaning, so a meaning the data request does not know is an error.
    """
    da = data[rule.model_variable] if isinstance(data, xr.Dataset) else data
    drv = rule.data_request_variable
    if not drv.flag_values or not drv.flag_meanings:
        raise ValueError(f"{rule.cmor_variable}: the data request has no flag_values/flag_meanings")
    want = dict(zip(drv.flag_meanings.split(), (int(v) for v in drv.flag_values.split())))
    have = dict(zip(da.attrs["flag_meanings"].split(), np.atleast_1d(da.attrs["flag_values"]).tolist()))
    unknown = sorted(set(have) - set(want))
    if unknown:
        raise ValueError(f"{rule.cmor_variable}: flag meanings {unknown} are not in the data request")
    old = da.values
    present = set(np.unique(old[old != da.attrs.get("_FillValue", -2147483647)]).tolist()) - set(have.values())
    if present:
        raise ValueError(f"{rule.cmor_variable}: values {sorted(present)} have no flag meaning")
    new = old.copy()
    for meaning, code in have.items():
        new[old == code] = want[meaning]
    logger.info(f"{rule.cmor_variable}: flag codes {', '.join(f'{m} {have[m]}->{want[m]}' for m in have)}")
    out = da.copy(data=new)
    out.attrs["flag_values"] = np.array(list(want.values()), dtype=new.dtype)
    out.attrs["flag_meanings"] = " ".join(want)
    if isinstance(data, xr.Dataset):
        data = data.copy()
        data[rule.model_variable] = out
        return data
    return out


def load_gridfile(data, rule):
    """
    Load a single grid/mesh file as an xarray Dataset.

    Reads the path from rule.grid_file. This replaces load_mfdataset
    for fx (time-invariant) variables derived from grid files rather
    than model output time series.

    Works with any model that stores grid info in a NetCDF file:
    FESOM mesh.nc, ICON grid.nc, atmosphere grids, etc.
    """
    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError("Rule must specify 'grid_file' for load_gridfile step")
    logger.info(f"Loading grid file: {grid_file}")
    ds = xr.open_dataset(grid_file)
    return ds


# ============================================================
# Vector rotation: FESOM rotated model frame -> geographic
# ============================================================
#
# FESOM integrates on a rotated grid (force_rotation=.true., Euler angles
# alphaEuler/betaEuler/gammaEuler in namelist.config) and keeps every vector
# in that frame. Its own unrotation (io_r2g) only runs on the netCDF output
# path when vec_autorotate=.true.; in XIOS mode FESOM 2.7/2.8 force
# vec_autorotate=.false. (io_meandata.F90), so u/v, unod/vnod, uice/vice,
# tx_sur/ty_sur, atmice_x/y, iceoce_x/y, utemp/vtemp, usalt/vsalt all reach
# disk as rotated-frame components. rotate_vector_to_geographic turns them
# into geographic east/north.

_FESOM_EULER_DEFAULT = (50.0, 15.0, -90.0)


def _fesom_r2g_matrix(alpha, beta, gamma):
    """FESOM's ``r2g_matrix`` (gen_modules_rotate_grid.F90,
    set_mesh_transform_matrix). Angles in degrees. Maps geographic Cartesian
    to rotated Cartesian; its transpose maps back."""
    al, be, ga = np.deg2rad([alpha, beta, gamma])
    m = np.empty((3, 3))
    m[0, 0] = np.cos(ga) * np.cos(al) - np.sin(ga) * np.cos(be) * np.sin(al)
    m[0, 1] = np.cos(ga) * np.sin(al) + np.sin(ga) * np.cos(be) * np.cos(al)
    m[0, 2] = np.sin(ga) * np.sin(be)
    m[1, 0] = -np.sin(ga) * np.cos(al) - np.cos(ga) * np.cos(be) * np.sin(al)
    m[1, 1] = -np.sin(ga) * np.sin(al) + np.cos(ga) * np.cos(be) * np.cos(al)
    m[1, 2] = np.cos(ga) * np.sin(be)
    m[2, 0] = np.sin(be) * np.sin(al)
    m[2, 1] = -np.sin(be) * np.cos(al)
    m[2, 2] = np.cos(be)
    return m


def _fesom_vector_r2g_coeffs(glon, glat, angles=_FESOM_EULER_DEFAULT):
    """Per-point 2x2 matrix of FESOM's ``vector_r2g`` (flag_coord=1).

    ``glon``/``glat`` are the geographic positions in radians. Returns
    ``(a11, a12, a21, a22)`` with

        u_geo = a11 * u_rot + a12 * v_rot
        v_geo = a21 * u_rot + a22 * v_rot

    The matrix is orthonormal, so its transpose is the inverse (g2r).
    """
    m = _fesom_r2g_matrix(*angles)
    glon = np.asarray(glon, dtype=np.float64)
    glat = np.asarray(glat, dtype=np.float64)
    # g2r: rotated coordinates of each point
    xg, yg, zg = np.cos(glat) * np.cos(glon), np.cos(glat) * np.sin(glon), np.sin(glat)
    xr = m[0, 0] * xg + m[0, 1] * yg + m[0, 2] * zg
    yr = m[1, 0] * xg + m[1, 1] * yg + m[1, 2] * zg
    zr = m[2, 0] * xg + m[2, 1] * yg + m[2, 2] * zg
    rlon, rlat = np.arctan2(yr, xr), np.arcsin(np.clip(zr, -1.0, 1.0))

    def _apply(tlon, tlat):
        # rotated east/north components -> rotated Cartesian -> geographic
        # Cartesian (transpose) -> geographic east/north, as vector_r2g.
        txg = -tlat * np.sin(rlat) * np.cos(rlon) - tlon * np.sin(rlon)
        tyg = -tlat * np.sin(rlat) * np.sin(rlon) + tlon * np.cos(rlon)
        tzg = tlat * np.cos(rlat)
        txr = m[0, 0] * txg + m[1, 0] * tyg + m[2, 0] * tzg
        tyr = m[0, 1] * txg + m[1, 1] * tyg + m[2, 1] * tzg
        tzr = m[0, 2] * txg + m[1, 2] * tyg + m[2, 2] * tzg
        east = -np.sin(glon) * txr + np.cos(glon) * tyr
        north = -np.sin(glat) * np.cos(glon) * txr - np.sin(glat) * np.sin(glon) * tyr + np.cos(glat) * tzr
        return east, north

    one, zero = np.ones_like(rlon), np.zeros_like(rlon)
    a11, a21 = _apply(one, zero)
    a12, a22 = _apply(zero, one)
    return a11, a12, a21, a22


def _spherical_centroids(lon_deg, lat_deg, tri):
    """Centroids of the triangles ``tri`` (3, ntri; 0-based node indices),
    as the normalised mean of the corners' unit vectors. Correct across the
    dateline and at the poles, where averaging lon/lat is not. Radians."""
    lon = np.deg2rad(np.asarray(lon_deg, dtype=np.float64))
    lat = np.deg2rad(np.asarray(lat_deg, dtype=np.float64))
    xyz = np.stack([np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)])
    c = xyz[:, tri[0]] + xyz[:, tri[1]] + xyz[:, tri[2]]
    c /= np.linalg.norm(c, axis=0)
    return np.arctan2(c[1], c[0]), np.arcsin(np.clip(c[2], -1.0, 1.0))


_MESH_POINTS_CACHE = {}


def _fesom_mesh_points(grid_file):
    """Geographic node positions and element centroids of a FESOM mesh.nc,
    in radians: ``(node_lon, node_lat, elem_lon, elem_lat)``."""
    if grid_file in _MESH_POINTS_CACHE:
        return _MESH_POINTS_CACHE[grid_file]
    mesh = xr.open_dataset(grid_file)
    lon = mesh["lon"].values
    lat = mesh["lat"].values
    tri_raw = mesh["triag_nodes"].values if "triag_nodes" in mesh else None
    mesh.close()
    if tri_raw is None:
        elon = elat = np.empty(0)
    else:
        tri = np.where(np.isfinite(tri_raw), tri_raw, 1).astype(np.int64)
        if tri.shape[0] != 3 and tri.shape[1] == 3:
            tri = tri.T
        elon, elat = _spherical_centroids(lon, lat, tri - 1)
    out = (np.deg2rad(lon.astype(np.float64)), np.deg2rad(lat.astype(np.float64)), elon, elat)
    _MESH_POINTS_CACHE[grid_file] = out
    return out


def _vector_positions(data, rule):
    """Where ``data``'s vectors live: ``(dims, lon, lat)`` with lon/lat in
    radians shaped like ``dims``.

    Mesh nodes when a dim has the mesh's node count, element centroids when
    it has its triangle count (``vector_location: node|elem`` forces one),
    and the field's own 1-D ``lat``/``lon`` axes on a regular grid (the gr
    files, which XIOS interpolates from the rotated-frame components)."""
    location = rule.get("vector_location")
    grid_file = rule.get("grid_file")
    if grid_file is not None and location != "regular":
        nlon, nlat, elon, elat = _fesom_mesh_points(grid_file)
        candidates = []
        if location in (None, "node"):
            candidates.append((nlon, nlat))
        if location in (None, "elem"):
            candidates.append((elon, elat))
        for plon, plat in candidates:
            dim = next((d for d in data.dims if data.sizes[d] == plon.size), None)
            if dim is not None:
                return (dim,), plon, plat
    if location in (None, "regular"):
        ydim = next((d for d in ("lat", "latitude") if d in data.dims), None)
        xdim = next((d for d in ("lon", "longitude") if d in data.dims), None)
        if ydim and xdim:
            glat, glon = np.meshgrid(data[ydim].values, data[xdim].values, indexing="ij")
            return (ydim, xdim), np.deg2rad(glon.astype(np.float64)), np.deg2rad(glat.astype(np.float64))
    raise ValueError(
        f"rotate_vector_to_geographic: cannot place the vectors of dims {dict(data.sizes)} "
        f"on mesh {grid_file!r} (vector_location={location!r})"
    )


def _check_positions_match(data, dims, plon, plat, tol_km=50.0):
    """Guard against rotating with the wrong mesh: compare the positions used
    for the coefficients with the field's own 1-D lat/lon coordinates (FESOM
    writes them on nodes and elements). Nodes agree to 1 m. FESOM's element
    lat/lon are flat lon/lat means, which sit up to 2.6 km (DARS2) and 18 km
    (CORE3) from the spherical centroids at the pole; a wrong mesh is off by
    far more."""
    if len(dims) != 1 or "lat" not in data.coords or "lon" not in data.coords:
        return
    if data["lat"].dims != dims or data["lon"].dims != dims:
        return
    idx = np.unique(np.linspace(0, plon.size - 1, num=min(plon.size, 2000)).astype(np.int64))
    flat = np.deg2rad(np.asarray(data["lat"].values[idx], dtype=np.float64))
    flon = np.deg2rad(np.asarray(data["lon"].values[idx], dtype=np.float64))
    cosd = np.sin(flat) * np.sin(plat[idx]) + np.cos(flat) * np.cos(plat[idx]) * np.cos(flon - plon[idx])
    dist_km = 6371.0 * np.arccos(np.clip(cosd, -1.0, 1.0))
    if np.nanmax(dist_km) > tol_km:
        raise ValueError(
            f"rotate_vector_to_geographic: field coordinates are up to {np.nanmax(dist_km):.1f} km "
            f"from the grid_file positions on dim {dims[0]!r}; wrong mesh?"
        )


def _rotate_pair(u, v, coeffs, inverse=False):
    """Apply the per-point 2x2 rotation to the pair (u, v). ``inverse``
    applies the transpose (geographic -> rotated)."""
    a11, a12, a21, a22 = coeffs
    if inverse:
        a12, a21 = a21, a12
    return a11 * u + a12 * v, a21 * u + a22 * v


def _fesom_vectors_need_rotation(path, pattern):
    """Whether the FESOM files matching ``pattern`` hold vectors in the
    rotated frame, read from the global attributes of the first one:

      - native FESOM output writes ``FESOM_autorotate_back_to_geo``, 1 when
        it rotated the vectors back to geographic (``vec_autorotate``);
      - XIOS output carries no FESOM attributes, only ``description`` "Created
        by xios". FESOM 2.7.7 forces ``vec_autorotate=.FALSE.`` under XIOS, so
        all of it (the HR runs) is in the rotated frame.

    Anything else is refused: the rule then has to say ``vector_rotation``.
    """
    regex = _re.compile(pattern)
    files = sorted(f for f in _os.listdir(path) if regex.fullmatch(f))
    if not files:
        raise FileNotFoundError(f"No files matching regex {pattern!r} in {path}")
    first = _os.path.join(path, files[0])
    with xr.open_dataset(first, decode_times=False) as ds:
        attrs = dict(ds.attrs)
    if "FESOM_autorotate_back_to_geo" in attrs:
        return (
            int(attrs["FESOM_autorotate_back_to_geo"]) == 0,
            f"FESOM_autorotate_back_to_geo={attrs['FESOM_autorotate_back_to_geo']}",
        )
    if str(attrs.get("description", "")).strip() == "Created by xios":
        return True, "XIOS output without FESOM attributes"
    raise ValueError(
        f"rotate_vector_to_geographic: cannot tell the vector frame of {first} "
        f"(no FESOM_autorotate_back_to_geo, description {attrs.get('description')!r}); "
        "set vector_rotation: always or never in the rule"
    )


def rotate_vector_to_geographic(data, rule):
    """Rotate one FESOM vector component from the rotated model frame to
    geographic east (x) or north (y).

    A no-op unless the rule sets ``vector_partner_pattern``, so it can sit in
    pipelines shared with scalar rules. Place it right after ``get_variable``.

    Rule attributes:
      - vector_rotation: ``auto`` (default) decides from the partner's files
        (``_fesom_vectors_need_rotation``) and passes geographic input
        through; ``always`` or ``never`` overrides that.
      - vector_component: ``x`` if ``data`` is the x (lon) component, ``y``
        if it is the y (lat) component. The same component is returned,
        now geographic.
      - vector_partner_path / vector_partner_pattern / vector_partner_variable:
        the other component, loaded like any secondary input
        (``_load_secondary_mf``). For ``unod`` this is ``vnod``.
      - alpha_euler / beta_euler / gamma_euler: FESOM's rotation (degrees),
        default 50 / 15 / -90 as in namelist.config of DARS2 and CORE3.
      - grid_file: mesh.nc giving node positions and, via ``triag_nodes``,
        element centroids.
      - vector_location: optional ``node``, ``elem`` or ``regular``; by default
        detected from the size of the horizontal dim.

    Works for 2D and 3D fields (levels broadcast), keeps dims, coords, attrs,
    name and dask laziness.
    """
    if not rule.get("vector_partner_pattern"):
        return data
    mode = str(rule.get("vector_rotation", "auto")).lower()
    if mode not in ("auto", "always", "never"):
        raise ValueError(f"rotate_vector_to_geographic: vector_rotation must be auto, always or never, got {mode!r}")
    if mode == "auto":
        rotate, why = _fesom_vectors_need_rotation(rule.get("vector_partner_path"), rule.get("vector_partner_pattern"))
    else:
        rotate, why = mode == "always", f"vector_rotation={mode}"
    if not rotate:
        logger.info(f"rotate_vector_to_geographic: {data.name} already geographic ({why}), not rotated")
        return data
    if isinstance(data, xr.Dataset):
        raise TypeError("rotate_vector_to_geographic expects a DataArray; put it after get_variable")
    component = str(rule.get("vector_component", "")).lower()
    if component not in ("x", "y"):
        raise ValueError(f"rotate_vector_to_geographic needs vector_component x or y, got {component!r}")
    angles = (
        float(rule.get("alpha_euler", _FESOM_EULER_DEFAULT[0])),
        float(rule.get("beta_euler", _FESOM_EULER_DEFAULT[1])),
        float(rule.get("gamma_euler", _FESOM_EULER_DEFAULT[2])),
    )

    partner = _load_secondary_mf(rule, "vector_partner_path", "vector_partner_pattern", "vector_partner_variable")
    t_data, t_part = _find_time_dim(data), _find_time_dim(partner)
    if t_data and t_part:
        partner = _align_time_to(data, partner)
        if partner.sizes[t_data] != data.sizes[t_data]:
            raise ValueError(
                f"rotate_vector_to_geographic: partner has {partner.sizes[t_data]} time steps, "
                f"{data.name} has {data.sizes[t_data]}"
            )
    if set(partner.dims) != set(data.dims):
        raise ValueError(f"rotate_vector_to_geographic: partner dims {partner.dims} != {data.dims}")
    partner = partner.transpose(*data.dims)
    if partner.shape != data.shape:
        raise ValueError(f"rotate_vector_to_geographic: partner shape {partner.shape} != {data.shape}")

    dims, plon, plat = _vector_positions(data, rule)
    _check_positions_match(data, dims, plon, plat)
    coeffs = _fesom_vector_r2g_coeffs(plon, plat, angles)
    dtype = data.dtype if np.issubdtype(data.dtype, np.floating) else np.float64
    a11, a12, a21, a22 = (xr.DataArray(c.astype(dtype), dims=dims) for c in coeffs)

    # Partner wrapped in data's coords so xarray never aligns on them.
    other = data.copy(data=partner.data)
    if component == "x":
        result = data * a11 + other * a12
    else:
        result = other * a21 + data * a22
    result = result.transpose(*data.dims).astype(dtype, copy=False)
    result.attrs = data.attrs.copy()
    result.name = data.name
    logger.info(
        f"rotate_vector_to_geographic: {data.name} ({component}) with partner "
        f"{rule.get('vector_partner_pattern')} on {dims}, euler={angles} ({why})"
    )
    return result


# ============================================================
# Ocean fx computation steps — FESOM mesh specific
# Pattern: take mesh Dataset, return a single DataArray
# ============================================================


def _last_wet_level(depth_lev, rule):
    """0-based index of the deepest wet level per node, from mesh ``depth_lev``.

    The two meshes in use store ``depth_lev`` differently. In the DARS2
    mesh.nc (HR) it is the 0-based index of the deepest wet layer: temp and
    hnode in the HR output are finite through exactly that index at every
    node. In the CORE3 mesh.nc (LR) it is the number of wet layers, one more:
    temp in the LR output is finite through ``depth_lev - 1`` at every node.
    Rules on CORE3 say so with ``depth_lev_counts_levels: true``; without it
    the HR reading applies, so HR output does not change.
    """
    depth_lev = np.asarray(depth_lev, dtype=np.int64)
    if bool(rule.get("depth_lev_counts_levels", False)):
        return depth_lev - 1
    return depth_lev


def compute_deptho(data, rule):
    """
    Compute ocean bathymetry (sea floor depth) from FESOM mesh.

    The sea floor is the lower interface of the deepest wet layer, not its
    midpoint: ``depth`` in mesh.nc holds the layer midpoints, which put the
    floor half a layer too high (85 m on average). For both meshes in use the
    result equals ``zbar_n_bottom`` of fesom.mesh.diag.nc at every node.

    Input: xr.Dataset (mesh file with 'depth_bnds', the N+1 layer interfaces, and 'depth_lev')
    Output: xr.DataArray (2D field of bottom depth)
    """
    if "depth_lev" in data and "depth_bnds" in data:
        interfaces = np.abs(data["depth_bnds"].values)
        floor = _last_wet_level(data["depth_lev"].values, rule) + 1
        if interfaces.ndim != 1 or floor.min() < 1 or floor.max() >= interfaces.size:
            raise ValueError("depth_lev points outside the layer interfaces")
        # only as deep as the mesh goes: the last value in the DARS2 mesh.nc is no interface (70 m below 6250 m)
        if np.any(np.diff(interfaces[: floor.max() + 1]) <= 0):
            raise ValueError("depth_bnds must hold the N+1 layer interfaces, increasing downward")
        result = xr.DataArray(
            interfaces[floor],
            dims=data["depth_lev"].dims,
            attrs={"units": "m", "standard_name": "sea_floor_depth_below_geoid"},
        )
    elif "zbar_n_bottom" in data:
        # Alternative: fesom.mesh.diag.nc provides this directly
        result = abs(data["zbar_n_bottom"])
        result.attrs = {"units": "m", "standard_name": "sea_floor_depth_below_geoid"}
    else:
        raise ValueError("Mesh file must contain 'depth_bnds'+'depth_lev' or 'zbar_n_bottom'")
    result.name = rule.model_variable
    return result


def compute_sftof(data, rule):
    """
    Compute sea area fraction from FESOM mesh.

    Ocean cells get 100%, land cells get 0%.
    Determined by whether a cell has active vertical levels.

    Input: xr.Dataset (mesh file with 'depth_lev')
    Output: xr.DataArray (2D field, 0 or 100)
    """
    if "depth_lev" not in data:
        raise ValueError("Mesh file must contain 'depth_lev' for sftof computation")
    depth_lev = data["depth_lev"]
    result = xr.where(depth_lev > 0, 100.0, 0.0)
    result.attrs = {"units": "%", "standard_name": "sea_area_fraction"}
    result.name = rule.model_variable
    return result


def compute_areacello(data, rule):
    """
    Ocean grid-cell area from an unstructured mesh.

    Reads ``cell_area`` (or ``cluster_area`` as a fallback) from the mesh
    Dataset produced by ``load_gridfile``. No computation — the mesh
    already stores the per-node surface area in m².

    Input: xr.Dataset (mesh file with ``cell_area`` or ``cluster_area``)
    Output: xr.DataArray (1D, per ocean node)
    """
    for name in ("cell_area", "cluster_area"):
        if name in data:
            area = data[name]
            break
    else:
        raise ValueError("Mesh must contain 'cell_area' or 'cluster_area' for areacello")

    result = area.copy()
    result.attrs = {
        "units": "m2",
        "standard_name": "cell_area",
        "long_name": "Ocean Grid-Cell Area",
        "cell_methods": "area: sum",
    }
    result.name = rule.model_variable
    return result


def _layer_thickness_from_bnds(bnds):
    """
    Compute per-level layer thickness from a 1D depth_bnds array of interfaces.

    Robust to malformed mesh files where the trailing interface is corrupt
    (observed on FESOM2 DARS mesh.nc: last depth_bnds entry was a stray 70 m
    that produced a -6180 m diff). Replaces non-positive diffs with NaN so
    sanity checks treat them as missing.
    """
    bnds = np.asarray(bnds, dtype=float)
    thickness = np.diff(bnds)
    bad = ~(thickness > 0)
    if bad.any():
        n_bad = int(bad.sum())
        logger.warning(
            f"Mesh depth_bnds produced {n_bad} non-positive layer thickness(es); "
            f"setting to NaN. Likely a corrupt trailing interface in mesh.nc."
        )
        thickness = np.where(bad, np.nan, thickness)
    return thickness


def _mesh_vertical_geometry(data):
    """Return ``(depth, thickness)`` for the real levels of a FESOM mesh.

    The DARS2 ``mesh.nc`` declares ``nlev=57`` / ``nlev_bnds=58``, but the
    trailing entries are junk: ``depth`` ends 5825, 6125, 3160 and
    ``depth_bnds`` ends 6000, 6250, 70. FESOM's own output agrees that the
    real column is 56 layers (``hnode`` has ``nz=56``), so trim to the
    leading strictly increasing run of interfaces instead of trusting the
    declared length. Shipping the 57th level is how the fx files ended up
    one level longer than the monthly ones they are supposed to describe.
    """
    if "depth_bnds" not in data:
        raise ValueError("Mesh file must contain 'depth_bnds' for layer geometry")
    bnds = np.asarray(data["depth_bnds"].values, dtype=float).ravel()
    good = int(np.argmin(np.diff(bnds) > 0)) if not np.all(np.diff(bnds) > 0) else bnds.size - 1
    if good < bnds.size - 1:
        logger.warning(
            f"Mesh depth_bnds has {bnds.size} interfaces but only the first {good + 1} "
            f"increase monotonically; trimming to {good} layers (trailing entries are corrupt)"
        )
    bnds = bnds[: good + 1]
    thickness = _layer_thickness_from_bnds(bnds)
    depth = np.asarray(data["depth"].values, dtype=float).ravel()[: thickness.size] if "depth" in data else None
    return depth, thickness


def _profile_over_cells(profile, data, attrs, name, rule=None):
    """Broadcast a per-level profile onto the mesh, masked below the sea floor.

    The ``ti-ol-hxy-sea`` branding these fx variables carry says horizontal
    field on the ocean grid, so a bare ``(lev,)`` profile is not a valid
    answer even when the model's levels are geopotential and the value is
    the same in every column. cli112 shipped ``thkcello(lev)`` and
    ``masscello(lev)`` that way and the DKRZ coordinate check flagged both.

    Columns are cut off at the sea floor using the mesh's ``depth_lev``.
    Sampling ``hnode`` against ``depth_lev`` shows the number of wet levels
    is ``depth_lev + 1`` (a node with ``depth_lev=3`` has 4 finite levels),
    so level ``k`` is wet where ``k <= depth_lev``. That holds for DARS2;
    CORE3 counts differently, see ``_last_wet_level``.
    """
    nlev = profile.size
    if "depth_lev" not in data:
        raise ValueError("Mesh file must contain 'depth_lev' to mask below the sea floor")
    if rule is None:
        rule = {}
    depth_lev = _last_wet_level(data["depth_lev"].values, rule).ravel()
    wet = np.arange(nlev)[:, None] <= depth_lev[None, :]
    # Ice-shelf cavities (LR, CORE3 with use_cavity): the column starts at
    # the cavity ceiling, not at the surface. ``cav_nod_lev`` is the 0-based
    # index of the first wet level (cavity_nlvls.out minus 1; 0 in open
    # ocean, 10047 nonzero nodes on CORE3, all south of 60S). DARS2 has no
    # cavities and its mesh.nc no such variable, so HR is unchanged.
    if "cav_nod_lev" in data:
        cav_lev = np.nan_to_num(np.asarray(data["cav_nod_lev"].values, dtype=float).ravel()).astype(np.int64)
        wet &= np.arange(nlev)[:, None] >= cav_lev[None, :]
    values = np.where(wet, profile.astype(np.float32)[:, None], np.float32(np.nan))
    return xr.DataArray(values, dims=["lev", "ncells"], attrs=attrs, name=name)


def _attach_level_coord(da, depth):
    """Attach the ``lev`` coordinate values so the axis is not a bare index."""
    if depth is None or depth.size != da.sizes.get("lev", -1):
        return da
    return da.assign_coords(
        lev=xr.DataArray(
            depth,
            dims=["lev"],
            attrs={
                "standard_name": "depth",
                "long_name": "ocean depth coordinate",
                "units": "m",
                "axis": "Z",
                "positive": "down",
            },
        )
    )


def compute_thkcello_fx(data, rule):
    """
    Compute static ocean layer thickness from mesh depth bounds.

    For z-coordinate models with fixed levels, thickness = diff(depth_bnds),
    broadcast across the mesh and cut off at the sea floor.

    Input: xr.Dataset (mesh file with 'depth_bnds' and 'depth_lev')
    Output: xr.DataArray (lev, ncells)
    """
    depth, thickness = _mesh_vertical_geometry(data)
    result = _profile_over_cells(
        thickness,
        data,
        {"units": "m", "standard_name": "cell_thickness"},
        rule.model_variable,
        rule,
    )
    return _attach_level_coord(result, depth)


def compute_masscello_fx(data, rule):
    """
    Compute static ocean grid-cell mass per area.

    For Boussinesq models: masscello = rho_0 * thkcello
    where rho_0 is the reference density (default 1030 kg/m3, FESOM density_0).

    Input: xr.Dataset (mesh file with 'depth_bnds' and 'depth_lev')
    Output: xr.DataArray (lev, ncells) in kg/m2
    """
    rho_0 = float(rule.get("reference_density", FESOM_RHO0))
    depth, thickness = _mesh_vertical_geometry(data)
    result = _profile_over_cells(
        rho_0 * thickness,
        data,
        {"units": "kg m-2", "standard_name": "sea_water_mass_per_unit_area"},
        rule.model_variable,
        rule,
    )
    return _attach_level_coord(result, depth)


# ============================================================
# Sea ice steps
# ============================================================


def fraction_to_percent(data, rule):
    """
    Convert a fraction (0-1) to percentage (0-100).

    Generic step — works for any variable stored as fraction
    that CMIP expects as percentage (siconc, sftof, etc.).
    """
    result = data * 100.0
    result.attrs = data.attrs.copy()
    result.attrs["units"] = "%"
    result.name = data.name
    return result


def compute_sitimefrac(data, rule):
    """
    Compute fraction of time steps with sea ice present.

    From monthly sea ice concentration, sitimefrac is 1 where
    siconc > 0, and 0 otherwise. For monthly data this is a
    binary field (ice present that month or not).

    For accurate sitimefrac, daily or sub-daily siconc is needed.
    With monthly data this is an approximation.

    Missingness is preserved rather than collapsed. `xr.where(data > 0,
    1.0, 0.0)` alone sends _FillValue down the 0.0 branch, because
    `NaN > 0` is False -- correct on the FESOM native mesh, where fill
    only ever means "no ice", but wrong on gr, where land is fill too and
    would be published as "ice never present" over every continent. The
    `.where(notnull)` keeps fill as fill; deciding what fill becomes is
    then the job of a following nan_to_zero step, which generate_gr_yaml
    swaps for nan_to_zero_over_ocean on gr. Pipelines using this step
    must therefore include nan_to_zero after it.
    """
    result = xr.where(data > 0, 1.0, 0.0).where(data.notnull())
    result.attrs = {
        "units": "1",
        "standard_name": "fraction_of_time_with_sea_ice_area_fraction_above_threshold",
        "long_name": "Fraction of Time Steps with Sea Ice",
        "processing_note": "Computed from siconc; 1 where siconc>0, 0 where siconc==0 or ice-free",
    }
    result.name = rule.model_variable
    return result


# ============================================================
# Sea ice post-processing steps — computed from available output
# ============================================================


def compute_siflcondtop(data, rule):
    """
    Compute conductive heat flux at ice surface.

    siflcondtop = k_ice * (T_base - T_surface) / h_ice

    Positive downward (into the ice, i.e. when surface is colder
    than base). T_base is the freezing point computed from SSS.

    Primary input (data) is ist (ice surface temperature, K).
    Rule attributes:
      - sss_file: path to SSS file (for freezing point)
      - sss_variable: variable name (default: 'sss')
      - hice_file: path to h_ice file
      - hice_variable: variable name (default: 'h_ice')
      - k_ice: thermal conductivity of ice (default: 2.1656 W/m/K, from namelist.ice con=)
    """
    k_ice = float(rule.get("k_ice", 2.1656))

    sss = _load_secondary_mf(rule, "sss_path", "sss_pattern", "sss_variable")
    h_ice = _load_secondary_mf(rule, "hice_path", "hice_pattern", "hice_variable")

    # Align secondary data time coordinates with primary data.
    # If same length: just overwrite the coordinate to preserve DatetimeIndex type.
    # If different length (e.g. monthly h_ice vs daily ist): reindex with
    # forward-fill so monthly values are broadcast to daily timesteps.
    if "time" in data.dims and "time" in sss.dims:
        if len(sss.time) == len(data.time):
            sss = sss.assign_coords(time=data.time)
        else:
            sss = sss.reindex(time=data.time, method="ffill")

    if "time" in data.dims and "time" in h_ice.dims:
        if len(h_ice.time) == len(data.time):
            h_ice = h_ice.assign_coords(time=data.time)
        else:
            h_ice = h_ice.reindex(time=data.time, method="ffill")

    # Freezing point at ice base
    t_base = -0.054 * sss + 273.15

    # Avoid division by zero where ice is absent
    h_safe = xr.where(h_ice > 0.01, h_ice, np.nan)

    # Sign convention: CMIP `siflcondtop` is the "surface DOWNWARD heat flux
    # in sea ice" (positive = atmosphere -> ice). FESOM's internal "C" term
    # in budget() (ice_thermo_oce.F90:749) uses the opposite sign — it's the
    # heat ARRIVING AT the ice surface FROM BELOW. So we negate here:
    #   q_CMIP_down = -k * (T_base - T_surface)/h = k * (T_surface - T_base)/h
    # In winter T_surface << T_base -> result NEGATIVE (heat going up out of
    # the ice, away from the atmosphere); in summer melt T_surface ~ T_base
    # -> result near 0 or slightly positive.
    result = k_ice * (data - t_base) / h_safe
    result.attrs = {
        "units": "W m-2",
        "standard_name": "surface_downward_heat_flux_in_sea_ice",
        "long_name": "Net Conductive Heat Flux in Sea Ice at the Surface",
        # No "positive" attribute: in a CMOR *variable* table that field is an
        # instruction about which way to store the data, not metadata to copy
        # into the file. The data above already follows it. Only coordinates
        # carry "positive" on disk; _strip_variable_positive enforces that.
        "processing_note": (
            f"k_ice={k_ice} W/m/K, T_base=freezing_point(SSS), T_surface=ist;"
            " sign convention: positive downward (atm -> ice)"
        ),
    }
    result.name = rule.model_variable
    return result


def compute_sihc(data, rule):
    """
    Compute sea ice heat content per unit area.

    sihc = rho_ice * h_ice * (c_ice * (T_mean - T_melt) - L_f)

    where T_mean is approximated as average of surface and basal
    temperature: (ist + T_freeze) / 2.

    This is always negative (energy required to melt ice).

    Primary input (data) is h_ice.
    Rule attributes:
      - ist_file: path to ice surface temperature file
      - ist_variable: variable name (default: 'ist')
      - sss_file: path to SSS file (for freezing point at base)
      - sss_variable: variable name (default: 'sss')
      - rho_ice: ice density (default: 910.0 kg/m3)
      - c_ice: specific heat of ice (default: 2090.0 J/kg/K)
      - L_f: latent heat of fusion (default: 334000.0 J/kg)
    """
    rho_ice = float(rule.get("rho_ice", 910.0))
    c_ice = float(rule.get("c_ice", 2090.0))
    L_f = float(rule.get("L_f", 334000.0))

    ist = _load_secondary_mf(rule, "ist_path", "ist_pattern", "ist_variable")
    sss = _load_secondary_mf(rule, "sss_path", "sss_pattern", "sss_variable")

    # Freezing point at ice base
    t_base = -0.054 * sss + 273.15
    # Mean ice temperature (linear profile approximation)
    t_mean = (ist + t_base) / 2.0
    # Melting point in K
    t_melt = 273.15

    # Heat content: sensible + latent (latent dominates, result is negative)
    result = rho_ice * data * (c_ice * (t_mean - t_melt) - L_f)
    result.attrs = {
        "units": "J m-2",
        "standard_name": "integral_of_sea_ice_temperature_wrt_depth_expressed_as_heat_content",
        "long_name": "Sea-Ice Heat Content",
        "processing_note": f"rho_ice={rho_ice}, c_ice={c_ice}, L_f={L_f}, T_mean=(ist+T_freeze)/2",
    }
    result.name = rule.model_variable
    return result


def compute_sisnhc(data, rule):
    """
    Compute snow heat content per unit area on sea ice.

    sisnhc ≈ rho_snow * h_snow * (c_snow * (T_snow - T_melt) - L_f)

    Snow on sea ice is typically near 0°C, so T_snow ≈ T_melt and
    the sensible term vanishes. The dominant term is latent heat:
    sisnhc ≈ -rho_snow * L_f * h_snow (always negative).

    CMIP7 asks for it per grid-cell area, so the primary input (data) is
    m_snow, the snow height per grid-cell area. h_snow is the snow thickness
    over the ice-covered part and gives values per ice area.
    Rule attributes:
      - rho_snow: snow density (default: 290.0 kg/m3, FESOM rhosno)
      - L_f: latent heat of fusion (default: 334000.0 J/kg)
    """
    rho_snow = float(rule.get("rho_snow", FESOM_RHOSNO))
    L_f = float(rule.get("L_f", 334000.0))

    # Dominant term: latent heat (sensible ≈ 0 since T_snow ≈ T_melt)
    result = -rho_snow * L_f * data
    result.attrs = {
        "units": "J m-2",
        "standard_name": "integral_of_snow_temperature_wrt_depth_expressed_as_heat_content",
        "long_name": "Snow Heat Content",
        "processing_note": f"sisnhc = -rho_snow*L_f*{data.name or 'm_snow'}, rho_snow={rho_snow}, L_f={L_f}",
    }
    result.name = rule.model_variable
    return result


def compute_sisnhc_from_msnow(data, rule):
    """
    Compute daily snow heat content from m_snow and a_ice.

    FESOM outputs h_snow only at monthly frequency. For daily sisnhc,
    derive h_snow from daily m_snow and a_ice (ice concentration).
    FESOM's m_snow is snow height per unit cell area in m (io_meandata.F90
    writes it with units "m"), not a mass, so the snow density is needed:

        h_snow = m_snow / a_ice
        sisnhc = -rho_snow * L_f * h_snow = -rho_snow * L_f * m_snow / a_ice

    Primary input (data) is m_snow (m).
    Secondary input a_ice loaded via rule attributes.

    Rule attributes:
      - second_input_path: directory containing a_ice files
      - second_input_pattern: glob pattern for a_ice files
      - second_variable: variable name (default: auto-detect)
      - rho_snow: snow density (default: 290.0 kg/m3, FESOM rhosno)
      - L_f: latent heat of fusion (default: 334000.0 J/kg)
    """
    rho_snow = float(rule.get("rho_snow", FESOM_RHOSNO))
    L_f = float(rule.get("L_f", 334000.0))

    a_ice = _load_secondary_mf(rule, "second_input_path", "second_input_pattern", "second_variable")

    # m_snow is a height (m), so h_snow = m_snow / a_ice and
    # sisnhc = -rho_snow * L_f * h_snow. Until 2026-11-17 the rho_snow factor
    # was missing here, which made daily sisnhc about 300x too small.
    # Protect against division by zero where a_ice == 0
    a_ice_safe = a_ice.where(a_ice > 0, np.nan)
    result = -rho_snow * L_f * data / a_ice_safe
    result = result.fillna(0.0)

    result.attrs = {
        "units": "J m-2",
        "standard_name": "integral_of_snow_temperature_wrt_depth_expressed_as_heat_content",
        "long_name": "Snow Heat Content",
        "processing_note": (
            f"sisnhc = -rho_snow*L_f*m_snow/a_ice, rho_snow={rho_snow}, L_f={L_f}, "
            "derived from daily m_snow and a_ice"
        ),
    }
    result.name = rule.model_variable
    return result


def compute_sitempsnic(data, rule):
    """Temperature at the snow-ice interface from FESOM's 0-layer conduction (K).

    The 0-layer model (ice_thermo_cpl.F90, ice_surftemp) carries one linear
    conductive flux through snow and ice, with the ice base at the freezing
    point Tf(S) and conductivities con = 2.1656, consn = 0.31 (MOD_ICE.F90:79):

        T_si = Tf + (ist - Tf) * h / (h + con/consn * hsn)

    which is ``ist`` where there is no snow. h = h_ice and hsn = h_snow are
    thicknesses over the ice-covered part; Tf uses FESOM's TFrezs formula.
    Inputs are daily means, so this is the interface temperature of the daily
    mean state, not the mean of the per-step values. NaN where h_ice is 0.

    Primary input: ist (K). Rule attributes: hice_path/hice_pattern,
    hsnow_path/hsnow_pattern, sss_path/sss_pattern (+ *_variable).
    """
    con = float(rule.get("con", 2.1656))
    consn = float(rule.get("consn", 0.31))
    h = _load_secondary_mf(rule, "hice_path", "hice_pattern", "hice_variable")
    hsn = _load_secondary_mf(rule, "hsnow_path", "hsnow_pattern", "hsnow_variable")
    sss = _load_secondary_mf(rule, "sss_path", "sss_pattern", "sss_variable")
    tf = -0.0575 * sss + 1.7105e-3 * np.sqrt(sss**3) - 2.155e-4 * sss**2 + 273.15
    result = tf + (data - tf) * h / (h + con / consn * hsn)
    result = result.where(h > 0)
    result.attrs = {
        "units": "K",
        "standard_name": "sea_ice_surface_temperature",
        "processing_note": f"0-layer linear conduction from daily ist, h_ice, h_snow, sss; con={con}, consn={consn}",
    }
    result.name = data.name
    return result


def compute_snow_cover_percent(data, rule):
    """Snow-covered percentage of the sea-ice surface: 100 where h_snow exceeds a threshold.

    FESOM has no fractional snow cover: with h_snowscale = 0 (the run's
    namelist.ice) the surface albedo switches to snow above 1 mm of snow
    (ice_thermo_cpl.F90 legacy step, ice_meltponds.F90:256), so each record is
    0 or 100 and the time mean is the fraction of time with snow.
    ``snow_cover_threshold`` (m, default 0.001).
    """
    threshold = float(rule.get("snow_cover_threshold", 0.001))
    result = xr.where(data > threshold, 100.0, 0.0).where(data.notnull())
    result.attrs = {"units": "%", "standard_name": "surface_snow_area_fraction",
                    "processing_note": f"100 where h_snow > {threshold} m (FESOM binary snow cover)"}
    result.name = data.name
    return result

def compute_snd_from_msnow(data, rule):
    """
    Compute daily snow depth on sea ice from m_snow and a_ice.

    FESOM outputs h_snow only at monthly frequency. For daily snd,
    derive from daily m_snow (snow mass per area) and a_ice
    (ice concentration):

        snd = m_snow / a_ice

    where m_snow is area-averaged snow mass [m water equiv] and a_ice
    is ice concentration [0-1]. Result is snow depth over ice [m].

    Primary input (data) is m_snow.
    Secondary input a_ice loaded via rule attributes.

    Rule attributes:
      - second_input_path: directory containing a_ice files
      - second_input_pattern: glob pattern for a_ice files
      - second_variable: variable name (default: auto-detect)
    """
    a_ice = _load_secondary_mf(rule, "second_input_path", "second_input_pattern", "second_variable")

    # snd = m_snow / a_ice (snow depth over ice-covered fraction)
    # Protect against division by zero where a_ice == 0
    a_ice_safe = a_ice.where(a_ice > 0, np.nan)
    result = data / a_ice_safe
    result = result.fillna(0.0)

    result.attrs = {
        "units": "m",
        "standard_name": "surface_snow_thickness",
        "long_name": "Snow Depth",
        "processing_note": "snd = m_snow / a_ice, derived from daily m_snow and a_ice",
    }
    result.name = rule.model_variable
    return result


def compute_sitempbot(data, rule):
    """
    Compute temperature at ice-ocean interface (freezing point).

    T_freeze = -0.054 * SSS + 273.15 K (linear approximation).

    Primary input (data) is SSS (sea surface salinity, in psu).
    Returns temperature in K.
    """
    result = -0.054 * data + 273.15
    result.attrs = {
        "units": "K",
        "standard_name": "sea_ice_basal_temperature",
        "long_name": "Temperature at Ice-Ocean Interface",
        "processing_note": "Computed as freezing point: T_f = -0.054 * SSS + 273.15",
    }
    result.name = rule.model_variable
    return result


def compute_sifb(data, rule):
    """
    Compute sea ice freeboard from ice and snow thickness.

    freeboard = h_ice * (1 - rho_ice/rho_water) - h_snow * rho_snow/rho_water

    Primary input (data) is h_ice.
    Rule attributes:
      - snow_file: path to h_snow file
      - snow_variable: variable name (default: 'h_snow')
      - rho_ice: ice density (default: 910.0 kg/m3)
      - rho_snow: snow density (default: 290.0 kg/m3, FESOM rhosno)
      - rho_water: seawater density (default: 1025.0 kg/m3, rhowat of the FESOM ice model)
    """
    rho_ice = float(rule.get("rho_ice", 910.0))
    rho_snow = float(rule.get("rho_snow", FESOM_RHOSNO))
    rho_water = float(rule.get("rho_water", FESOM_RHOWAT_ICE))

    h_snow = _load_secondary_mf(rule, "snow_path", "snow_pattern", "snow_variable")

    result = data * (1.0 - rho_ice / rho_water) - h_snow * rho_snow / rho_water
    result.attrs = {
        "units": "m",
        "standard_name": "sea_ice_freeboard",
        "long_name": "Sea-Ice Freeboard",
        "processing_note": f"freeboard = h_ice*(1-{rho_ice}/{rho_water}) - h_snow*{rho_snow}/{rho_water}",
    }
    result.name = rule.model_variable
    return result


def compute_constant_field(data, rule):
    """
    Replace data values with a constant, preserving shape and coordinates.

    Used for fields that are constant in the model configuration,
    e.g. drag coefficients.

    Rule attributes:
      - constant_value: float (required)
      - constant_units: str (optional)
    """
    value = float(rule.get("constant_value"))
    if value is None:
        raise ValueError("Rule must specify 'constant_value'")
    result = xr.full_like(data, value)
    if rule.get("constant_where_positive", False):
        result = result.where(data > 0)
    else:
        result = result.where(data.notnull())
    result.attrs = data.attrs.copy()
    constant_units = rule.get("constant_units")
    if constant_units:
        result.attrs["units"] = constant_units
    result.name = data.name
    return result


def integrate_over_hemisphere(data, rule):
    """
    Area-weighted hemisphere integral of any 2D field.

    result = sum(data * cell_area) for nodes in the selected hemisphere.

    If `extent_threshold` is set, data is first binarised (1 where data >
    threshold, 0 elsewhere) before multiplying by cell_area. This allows
    computing sea-ice extent (sum of cell areas where a_ice > 0.15) as well
    as sea-ice area (sum of a_ice * cell_area).

    Memory-efficient: masks and weights are applied via indexing (isel)
    rather than broadcasting, so only hemisphere nodes are loaded.

    Generic step — works for any variable that needs hemisphere
    integration: snow mass, ice volume, ice area, ice extent, etc.

    Rule attributes:
      - grid_file: path to mesh file (for cell_area and lat)
      - hemisphere: 'N' or 'S'
      - extent_threshold: float, optional — if set, binarise data > threshold
            before integrating (default: None, i.e. use data as-is)
      - surface_area_file: optional fesom.mesh.diag.nc. When set, the weight
            is its top-level ``nod_area`` instead of the mesh ``cell_area``.
            Needed on meshes with ice-shelf cavities (LR CORE3): cell_area
            counts the full node area, including the part under the ice
            shelf, while nod_area[0] is the open-ocean surface FESOM itself
            integrates over (0 at cavity nodes, smaller at cavity edges).
            Unset (HR, no cavities) keeps cell_area.
    """
    grid_file = rule.get("grid_file")
    hemisphere = rule.get("hemisphere", "N")
    extent_threshold = rule.get("extent_threshold", None)
    if grid_file is None:
        raise ValueError("Rule must specify 'grid_file' for integrate_over_hemisphere")

    mesh = xr.open_dataset(grid_file)

    # Get cell area
    if "cell_area" in mesh:
        cell_area = mesh["cell_area"]
    elif "cluster_area" in mesh:
        cell_area = mesh["cluster_area"]
    else:
        raise ValueError("Mesh must contain 'cell_area' or 'cluster_area'")
    surface_area_file = rule.get("surface_area_file", None)
    if surface_area_file:
        with xr.open_dataset(surface_area_file) as diag:
            nod_area = diag["nod_area"]
            vdim = next(d for d in nod_area.dims if d != "nod2")
            surface = nod_area.isel({vdim: 0}).fillna(0).values
        if surface.shape != cell_area.shape:
            raise ValueError(f"surface_area_file nod_area has {surface.shape} nodes, mesh cell_area {cell_area.shape}")
        cell_area = xr.DataArray(surface, dims=cell_area.dims)

    # Get latitude for hemisphere selection
    if "lat" in mesh:
        lat = mesh["lat"]
    elif "latitude" in mesh:
        lat = mesh["latitude"]
    else:
        raise ValueError("Mesh must contain 'lat' or 'latitude'")
    mesh.close()

    # Find horizontal dimension
    horizontal_dim = None
    for dim in ["nod2", "ncells", "node"]:
        if dim in data.dims:
            horizontal_dim = dim
            break
    if horizontal_dim is None:
        raise ValueError(f"Cannot identify horizontal dim. Available: {list(data.dims)}")

    # Build a per-node weight = hemisphere_mask * cell_area, as a single
    # 1D numpy array. Then ``(data * weight).sum(dim=horizontal_dim)`` is
    # a pure element-wise multiply + reduction — dask-friendly, no fancy
    # indexing, no eager load.
    #
    # Earlier code used ``data.isel({horizontal_dim: hemi_idx})`` with a
    # 1.5M-element fancy index. On dask-backed daily a_ice that produces a
    # task graph with O(time_chunks × hemi_idx) tasks, taking minutes to
    # schedule and causing the deterministic save_dataset hang on the
    # daily NH rules (siarea_*_nh, sisnmass_*_nh, ...). The masking
    # approach below preserves the same math but builds a graph with
    # one task per time chunk.
    lat_vals = lat.values
    if hemisphere.upper() == "N":
        mask = (lat_vals >= 0).astype(np.float64)
    else:
        mask = (lat_vals < 0).astype(np.float64)
    weight = mask * cell_area.values  # m² where in hemi, 0 elsewhere

    # For extent: binarise data to 1 where data > threshold (e.g. a_ice > 0.15)
    # BEFORE the multiplication. Stays dask-friendly.
    if extent_threshold is not None:
        data = (data > float(extent_threshold)).astype(np.float64)

    weight_da = xr.DataArray(weight, dims=[horizontal_dim])
    result = (data * weight_da).sum(dim=horizontal_dim)
    result.attrs = data.attrs.copy()
    result.name = data.name
    return result


def global_mean(data, rule):
    """Area-weighted global mean of a 2D field over the cells where it is finite.

    result = sum(data * cell_area) / sum(cell_area), both sums over the
    finite cells of each time step.

    For the global-mean scalars of surface fields (``tos`` and ``sos`` at
    ``tavg-u-hm-sea``). FESOM's ldiag_cmor writes ``thetaoga`` and ``soga``,
    but those are volume means of the whole ocean: reading them for
    tos/sos published about 3.6 degC instead of about 17.8 degC for HR
    1pctCO2, and 34.72 instead of 34.27 for salinity.

    Rule attributes:
      - grid_file: mesh file with ``cell_area`` (or ``cluster_area``)
      - surface_area_file: optional fesom.mesh.diag.nc, as for
            integrate_over_hemisphere. Its top-level ``nod_area`` is the
            open-ocean part of each node, which matters at the edge of
            ice-shelf cavities (LR CORE3). Cavity nodes themselves are NaN
            in surface fields and drop out either way.
    """
    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError("Rule must specify 'grid_file' for global_mean")
    with xr.open_dataset(grid_file) as mesh:
        if "cell_area" in mesh:
            cell_area = mesh["cell_area"].values
        elif "cluster_area" in mesh:
            cell_area = mesh["cluster_area"].values
        else:
            raise ValueError("Mesh must contain 'cell_area' or 'cluster_area'")
    surface_area_file = rule.get("surface_area_file", None)
    if surface_area_file:
        with xr.open_dataset(surface_area_file) as diag:
            nod_area = diag["nod_area"]
            vdim = next(d for d in nod_area.dims if d != "nod2")
            surface = nod_area.isel({vdim: 0}).fillna(0).values
        if surface.shape != cell_area.shape:
            raise ValueError(f"surface_area_file nod_area has {surface.shape} nodes, mesh cell_area {cell_area.shape}")
        cell_area = surface

    horizontal_dim = next((d for d in ("nod2", "ncells", "node") if d in data.dims), None)
    if horizontal_dim is None:
        raise ValueError(f"Cannot identify horizontal dim. Available: {list(data.dims)}")
    if data.sizes[horizontal_dim] != cell_area.size:
        raise ValueError(f"{data.name} has {data.sizes[horizontal_dim]} cells, {grid_file} has {cell_area.size}")

    if rule.get("south30_surface_mean", False):
        with xr.open_dataset(grid_file) as mesh:
            lat = np.asarray(mesh["lat"].values)
        if lat.shape != cell_area.shape or not np.isfinite(lat).all():
            raise ValueError("Regional mean requires a latitude for each area weight")
        cell_area = np.where(lat <= -30.0, cell_area, 0.)
    weight = xr.DataArray(cell_area.astype(np.float64), dims=[horizontal_dim])
    valid = data.notnull()
    result = (data.where(valid, 0) * weight).sum(dim=horizontal_dim) / (valid * weight).sum(dim=horizontal_dim)
    result.attrs = data.attrs.copy()
    result.name = data.name
    return result


def compute_ice_volume_per_area(data, rule):
    """Sea-ice volume per unit area from daily thickness and concentration.

    ``m_ice`` ("sea-ice mass per area", in metres, so really volume per unit
    area) is the natural input for sivol, but the HR piControl run only writes
    it monthly. The daily sivol rules were therefore reading the monthly
    ``sivoln``/``sivols`` scalars and spreading 12 values across a daily axis:
    cli108 published 335 timesteps carrying 12 distinct values and 323 NaNs.

    ``h_ice`` ("ice thickness over ice-covered fraction") and ``a_ice`` are
    both daily, and ``m_ice = h_ice * a_ice`` by construction, so the daily
    field can be rebuilt from output that already exists.

    The approximation: both inputs are daily means, so this product drops the
    sub-daily covariance between thickness and concentration,
    ``mean(h) * mean(a) != mean(h * a)``. Measured against FESOM's own
    per-timestep ``sivoln`` diagnostic for 1586 (87600 samples resampled to
    daily), the reconstruction runs +0.094% high on average, 0.107% at worst,
    correlation 1.000000. A daily ``m_ice`` stream removes the approximation
    entirely and is wired up in esm_tools for runs started after that lands
    (see REACTIVATE_AFTER_XIOS_FIX.md).

    Primary input (``data``) is h_ice. Rule attributes:
      - aice_path, aice_pattern, aice_variable: the daily a_ice source
    """
    a_ice = _load_secondary_mf(rule, "aice_path", "aice_pattern", "aice_variable")
    result = data * a_ice
    result.attrs = dict(data.attrs)
    # Volume per unit area, so metres; integrate_over_hemisphere multiplies by
    # cell_area to reach m3.
    result.attrs["units"] = "m"
    result.name = data.name
    return result


# ============================================================
# Melt pond steps
# ============================================================


def compute_simpeffconc(data, rule):
    """
    Compute effective (radiatively-active) melt pond area fraction.

    Effective pond fraction = pond area not covered by a refrozen lid.
    Where the lid fully covers the pond depth, the pond is not
    radiatively active.

    simpeffconc = apnd * max(0, 1 - ipnd/hpnd) * 100

    Primary input (data) is apnd (melt pond area fraction, 0-1).
    Rule attributes:
      - ipnd_file: path to ice lid thickness file
      - ipnd_variable: variable name (default: 'ipnd')
      - hpnd_file: path to pond depth file
      - hpnd_variable: variable name (default: 'hpnd')
    """
    ipnd = _load_secondary_mf(rule, "ipnd_path", "ipnd_pattern", "ipnd_variable")
    hpnd = _load_secondary_mf(rule, "hpnd_path", "hpnd_pattern", "hpnd_variable")

    # Lid fraction: ipnd/hpnd, clamped to [0, 1]
    # Where hpnd is 0, there's no pond so effective fraction is 0
    hpnd_safe = xr.where(hpnd > 0, hpnd, np.nan)
    lid_fraction = np.clip(ipnd / hpnd_safe, 0, 1).fillna(1.0)

    # Effective fraction = open pond area (not lidded), convert to %
    result = data * (1.0 - lid_fraction) * 100.0
    result.attrs = {
        "units": "%",
        "standard_name": "area_fraction",
        "long_name": "Fraction of Sea Ice Covered by Effective Melt Pond",
        "processing_note": "simpeffconc = apnd * (1 - ipnd/hpnd) * 100",
    }
    result.name = rule.model_variable
    return result


# ============================================================
# Generic scaling step — reusable across models and realms
# ============================================================


_EDGE_LENGTH_CACHE = {}


def _node_edge_length(grid_file):
    """Mean great-circle edge length per node (m), derived from node_node_links."""
    if grid_file in _EDGE_LENGTH_CACHE:
        return _EDGE_LENGTH_CACHE[grid_file]
    mesh = xr.open_dataset(grid_file)
    lon = np.deg2rad(mesh["lon"].values)
    lat = np.deg2rad(mesh["lat"].values)
    links_raw = mesh["node_node_links"].values  # (nlinks_max, ncells), 1-based; NaN/0 = unused
    links = np.where(np.isfinite(links_raw), links_raw, 0).astype(np.int64)
    mesh.close()
    R = 6_371_000.0
    if links.shape[0] != lon.size and links.shape[1] == lon.size:
        pass  # already (nlinks_max, ncells)
    else:
        links = links.T
    nlinks_max, ncells = links.shape
    sums = np.zeros(ncells)
    counts = np.zeros(ncells)
    for k in range(nlinks_max):
        nbr = links[k] - 1  # to 0-based; invalid → -1
        valid = nbr >= 0
        if not valid.any():
            continue
        idx = np.where(valid)[0]
        j = nbr[idx]
        dlon = lon[j] - lon[idx]
        dlat = lat[j] - lat[idx]
        a = np.sin(dlat / 2) ** 2 + np.cos(lat[idx]) * np.cos(lat[j]) * np.sin(dlon / 2) ** 2
        d = 2 * R * np.arcsin(np.sqrt(np.clip(a, 0, 1)))
        sums[idx] += d
        counts[idx] += 1
    counts[counts == 0] = 1
    edge = sums / counts
    _EDGE_LENGTH_CACHE[grid_file] = edge
    return edge


_ELEM_GEOM_CACHE = {}


def _elem_geometry(grid_file):
    """Per-element characteristic length (m) and triangle node indices (0-based).

    Returns (edge_length[ntriags], triag_nodes[3, ntriags]).
    """
    if grid_file in _ELEM_GEOM_CACHE:
        return _ELEM_GEOM_CACHE[grid_file]
    mesh = xr.open_dataset(grid_file)
    lon = np.deg2rad(mesh["lon"].values)
    lat = np.deg2rad(mesh["lat"].values)
    tri_raw = mesh["triag_nodes"].values
    mesh.close()
    tri = np.where(np.isfinite(tri_raw), tri_raw, 0).astype(np.int64)
    if tri.shape[0] != 3 and tri.shape[1] == 3:
        tri = tri.T
    tri = tri - 1  # 1-based → 0-based
    R = 6_371_000.0

    # Cartesian coords of triangle vertices
    def xyz(lon_, lat_):
        return np.stack([np.cos(lat_) * np.cos(lon_), np.cos(lat_) * np.sin(lon_), np.sin(lat_)], axis=-1)

    p0 = xyz(lon[tri[0]], lat[tri[0]])
    p1 = xyz(lon[tri[1]], lat[tri[1]])
    p2 = xyz(lon[tri[2]], lat[tri[2]])
    # flat-triangle area on unit sphere scaled by R^2
    cross = np.cross(p1 - p0, p2 - p0)
    area = 0.5 * np.linalg.norm(cross, axis=-1) * R * R
    edge = np.sqrt(np.maximum(area, 0.0))
    _ELEM_GEOM_CACHE[grid_file] = (edge, tri)
    return edge, tri


def _hnode_on_data_months(hnode, data):
    """Give each time step of ``data`` the monthly ``hnode`` of its month.

    hnode is only written monthly. The daily hfx/hfy rules (LR, utemp_day)
    multiply it into daily utemp, and xarray's alignment on ``time`` would
    keep only the days that happen to carry a monthly time stamp. Returned
    unchanged when both have the same number of records, which is every
    monthly rule (HR and LR hfx/hfy/hfxint/hfyint).
    """
    if "time" not in hnode.dims or "time" not in data.dims:
        return hnode
    if hnode.sizes["time"] == data.sizes["time"]:
        return hnode
    h_months = [(t.year, t.month) for t in hnode.indexes["time"]]
    want = [(t.year, t.month) for t in data.indexes["time"]]
    missing = sorted(set(want) - set(h_months))
    if missing:
        raise ValueError(f"hnode has no record for month(s) {missing[:3]}{'...' if len(missing) > 3 else ''}")
    take = [h_months.index(ym) for ym in want]
    hnode = hnode.isel(time=xr.DataArray(take, dims=["time"]))
    return hnode.assign_coords(time=data["time"].values)


def compute_heat_transport(data, rule):
    """
    Compute oceanic heat transport across cell faces in watts.

    hfx = utemp * rho_0 * cp * hnode * edge_length     [W]

    where utemp = u*T [m/s*K], scale_factor provides rho_0*cp,
    hnode is time-varying layer thickness, and edge_length is the
    mean great-circle distance to neighbor nodes (proxy for cell-face width).

    Rule attributes:
      - scale_factor: rho_0 * cp (e.g. 4095900.0)
      - grid_file: mesh file with lon/lat/node_node_links
      - hnode_path, hnode_pattern, hnode_variable: secondary input for hnode
    """
    factor = float(rule.get("scale_factor"))
    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError("compute_heat_transport requires 'grid_file'")
    hnode = _load_secondary_mf(rule, "hnode_path", "hnode_pattern", "hnode_variable")
    hnode = _hnode_on_data_months(hnode, data)

    horiz_dim = next((d for d in ("elem", "nod2", "ncells") if d in data.dims), data.dims[-1])

    if (
        horiz_dim in ("elem",)
        or data.sizes[horiz_dim] > 200000
        and data.sizes[horiz_dim] != hnode.sizes.get("nod2", -1)
    ):
        # Element-based: utemp/vtemp live on triangles; interpolate hnode from 3 corner nodes.
        edge_arr, tri = _elem_geometry(grid_file)
        hnode_node_dim = next(
            (d for d in hnode.dims if hnode.sizes[d] == tri.max() + 1 or d in ("nod2", "ncells")), None
        )
        if hnode_node_dim is None:
            raise ValueError(f"Cannot find node dim in hnode with dims {hnode.dims}")
        hnode_elem = (
            hnode.isel({hnode_node_dim: xr.DataArray(tri[0], dims=[horiz_dim])})
            + hnode.isel({hnode_node_dim: xr.DataArray(tri[1], dims=[horiz_dim])})
            + hnode.isel({hnode_node_dim: xr.DataArray(tri[2], dims=[horiz_dim])})
        ) / 3.0
        edge = xr.DataArray(edge_arr, dims=[horiz_dim])
        result = data * factor * hnode_elem * edge
    else:
        node_dim = horiz_dim
        if node_dim not in hnode.dims:
            for d in hnode.dims:
                if hnode.sizes[d] == data.sizes[node_dim]:
                    hnode = hnode.rename({d: node_dim})
                    break
        edge_arr = _node_edge_length(grid_file)
        edge = xr.DataArray(edge_arr, dims=[node_dim])
        result = data * factor * hnode * edge
    if rule.get("vertical_sum", False):
        for vdim in ("nz1", "nz", "depth", "lev"):
            if vdim in result.dims:
                result = result.sum(dim=vdim)
                break
    result.attrs = data.attrs.copy()
    result.attrs["units"] = "W"
    result.name = data.name
    return result


def select_year(data, rule):
    """
    Slice a Dataset / DataArray to a single calendar year along its time
    coordinate.

    Intended for rules that read a long-record forcing file (input4MIPs GHG
    concentrations, prescribed ozone, scenario forcings) but should only
    cmorize one run-year at a time.

    Pass-through if the rule sets neither ``year`` nor ``year_start``.

    Rule attributes:
      - ``year`` (preferred) or ``year_start``: int / str / 4-digit; the
        year to retain on the time axis.

    For piControl-style cases where the model year is *outside* the forcing
    record (e.g. model year 1587 but forcing 1750-2022), use
    ``broadcast_forcing_year_to_monthly`` instead.
    """
    year = _resolve_year(rule)
    if year is None:
        return data
    year_str = str(year)
    for name in ("time", "time_counter", "Time", "TIME", "t"):
        if name in getattr(data, "coords", {}) or name in getattr(data, "dims", ()):
            return data.sel({name: year_str})
    raise ValueError(
        f"select_year: no recognized time coordinate on data "
        f"(looked for time / time_counter / Time / TIME / t); "
        f"got coords={list(getattr(data, 'coords', {}))}"
    )


def broadcast_forcing_year_to_monthly(data, rule):
    """
    Turn a long annual forcing record into the 12 monthly values OpenIFS
    used in the model run year, time-stamped within that year.

    The values follow ece_cmip_ghg.F90 (see ``oifs_ghg_mole_fraction``):
    with ``forcing_year`` set (the namelist's NCMIPFIXYR; piControl, 1pctCO2,
    abrupt-4xCO2) every month carries that year's value, whatever the model
    calendar says (e.g. 1587). With ``forcing_year`` null (historical) the
    model year's own values are used, interpolated monthly between the
    annual ones as the model does. Replaces the ``select_year`` +
    ``upsample_to_monthly`` combo (upsample-by-ffill produces only 1 record
    from 1 input, not 12).

    Rule attributes:
      - ``year``: int / str / 4-digit; the model run year (output timestamps).
      - ``forcing_year``: int / str / 4-digit, or null; the year to read from
        the file (1850 for the CMIP piControl reference), null to follow the
        model year.
    """
    year = _resolve_year(rule)
    forcing_year = rule.get("forcing_year") if hasattr(rule, "get") else getattr(rule, "forcing_year", None)
    if year is None:
        raise ValueError(
            "broadcast_forcing_year_to_monthly requires `year` (model run year, or year_start==year_end via CLI)"
        )
    year_i = int(year)
    fixed_year = None if forcing_year is None else int(forcing_year)
    # Template year for shape and attributes only; the values are set below
    # from the record OpenIFS read (oifs_ghg_mole_fraction), which continues
    # with the run's ScenarioMIP record after 2022.
    forcing_year_i = fixed_year if fixed_year is not None else min(year_i, 2022)

    time_name = None
    for name in ("time", "time_counter", "Time", "TIME", "t"):
        if name in getattr(data, "coords", {}) or name in getattr(data, "dims", ()):
            time_name = name
            break
    if time_name is None:
        raise ValueError(
            f"broadcast_forcing_year_to_monthly: no recognized time coord; " f"got {list(getattr(data, 'coords', {}))}"
        )

    sliced = data.sel({time_name: str(forcing_year_i)})
    if time_name in getattr(sliced, "dims", ()) and sliced.sizes[time_name] > 1:
        sliced = sliced.mean(time_name, keep_attrs=True)
    sliced = sliced.squeeze(drop=False)
    if time_name in sliced.coords:
        sliced = sliced.drop_vars(time_name)
    if time_name in sliced.dims:
        sliced = sliced.isel({time_name: 0}, drop=True)

    # Build 12 mid-month timestamps for the model run year. Use cftime
    # (proleptic_gregorian) because piControl model years can be outside
    # the datetime64[ns] range (1678-2262) — e.g. AWI-ESM3 spinup at 1587.
    import cftime

    # Keep the forcing file's own time epoch. ``expand_dims`` builds the new
    # axis from a bare array, so the source ``encoding`` is dropped and the
    # save path later derives a per-file epoch from the first timestamp
    # (``days since 1851-01-16`` for these monthly files) instead. The
    # input4MIPs GHG files already ship ``days since 1850-01-01``, matching
    # OIFS and FESOM, so carrying it through keeps the whole dataset on one
    # time reference.
    _src_enc = {}
    try:
        if time_name in getattr(data, "coords", {}):
            for _k in ("units", "calendar"):
                _v = data[time_name].encoding.get(_k)
                if _v:
                    _src_enc[_k] = _v
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug(f"broadcast_forcing: could not read source time encoding: {exc}")

    new_times = np.array([cftime.DatetimeProlepticGregorian(year_i, m, 16, 12, 0, 0) for m in range(1, 13)])
    result = sliced.expand_dims({time_name: new_times})
    # The annual series arrives lazily (open_mfdataset) and is tiny; load it
    # once rather than per lookup (dask arrays have no .item()).
    series = ghg_annual_record(data.compute(), rule, _rule_value(rule, "model_variable"), time_name=time_name)
    monthly = [oifs_ghg_mole_fraction(year_i, m, series, fixed_year, time_name=time_name) for m in range(1, 13)]
    result = result.copy(data=np.asarray(monthly, dtype=result.dtype).reshape(result.shape))

    try:
        if _src_enc and time_name in getattr(result, "coords", {}):
            for _k, _v in _src_enc.items():
                result[time_name].encoding.setdefault(_k, _v)
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug(f"broadcast_forcing: could not restore source time encoding: {exc}")

    return result


# How OpenIFS (ecearth/climate/ece_cmip_ghg.F90) prescribes CO2 per CMIP
# experiment, mirroring its namelist NAMECECMIP. ``forcing_year`` is
# NCMIPFIXYR and applies to every gas: set, the gases stay at that year's
# values; null (historical), they follow the model year. ``co2_scenario``
# changes CO2 only: file (as read), 1pct (L1pctCO2) or abrupt4x (LANxCO2 with
# RNxCO2=4). The experiment profiles in repoint_hr_year.py set both.
_CO2_SCENARIOS = ("file", "1pct", "abrupt4x")
# OpenIFS constants: M(CO2)/M(air) (ZCO2RMWG), Earth radius RA, gravity RG.
_CO2_RMWG = 1.5191923
_EARTH_RADIUS = 6371229.0
_GRAVITY = 9.80665


# ece_cmip_ghg.F90 (CMIP7) reads years up to 2022 from the CMIP history and
# 2023-2100 from the ScenarioMIP record of SCENARIONAME; later years repeat
# 2100 (JYEAR = MIN(JYEAR, 2100)). The planner sets ``ghg_scenario`` and
# ``ghg_scenario_dir`` on a rule whose months reach past 2022
# (oifs_namelist.configure_ghg_scenario).
_GHG_SCENARIO_FIRST_YEAR = 2023
_GHG_LAST_YEAR = 2100
_GHG_SCENARIO_FILE = "{gas}_input4MIPs_GHGConcentrations_ScenarioMIP_CR-{scenario}-1-1-0_gm_2022-2100.nc"


def _rule_value(rule, key, default=None):
    return rule.get(key, default) if hasattr(rule, "get") else getattr(rule, key, default)


def _annual_values(series, time_name="time"):
    """{year: value} of an annual global-mean input4MIPs record."""
    if isinstance(series, dict):
        return series
    record = {}
    for year, value in zip(series[time_name].dt.year.values, np.asarray(series.values, dtype=float).ravel()):
        record.setdefault(int(year), []).append(float(value))
    return {year: float(np.mean(values)) for year, values in record.items()}


def ghg_scenario_file(rule, gas):
    """The ScenarioMIP record a rule reads from 2023, or None for a run without one."""
    scenario = _rule_value(rule, "ghg_scenario")
    if not scenario:
        return None
    directory = _rule_value(rule, "ghg_scenario_dir")
    if not directory:
        raise ValueError("ghg_scenario needs ghg_scenario_dir")
    return pathlib.Path(directory) / _GHG_SCENARIO_FILE.format(gas=gas, scenario=scenario)


def ghg_annual_record(series, rule, gas, time_name="time"):
    """The annual values OpenIFS takes for ``gas``: history to 2022, then the rule's scenario."""
    record = _annual_values(series, time_name)
    path = ghg_scenario_file(rule, gas)
    if path is None:
        return record
    with xr.open_dataset(path, decode_times=xr.coders.CFDatetimeCoder(use_cftime=True)) as ds:
        units = (series.attrs.get("units") if hasattr(series, "attrs") else None, ds[gas].attrs.get("units"))
        if None not in units and units[0] != units[1]:
            raise ValueError(f"{path.name}: {gas} in {units[1]!r}, the CMIP history in {units[0]!r}")
        scenario = _annual_values(ds[gas].load())
    record = {year: value for year, value in record.items() if year < _GHG_SCENARIO_FIRST_YEAR}
    record.update({year: value for year, value in scenario.items() if year >= _GHG_SCENARIO_FIRST_YEAR})
    return record


def _oifs_annual_ghg(series, year, fixed_year, co2_scenario="file", time_name="time"):
    """The annual mole fraction OpenIFS uses for ``year``, in the file's units."""
    record = _annual_values(series, time_name)
    source_year = fixed_year if fixed_year is not None else year
    last = max(record)
    if source_year > last:
        if last < _GHG_LAST_YEAR:
            # The model would have switched to a ScenarioMIP record here.
            raise ValueError(
                f"GHG record ends in {last}; {source_year} needs the run's ScenarioMIP record (ghg_scenario)"
            )
        source_year = _GHG_LAST_YEAR
    if source_year not in record:
        raise ValueError(f"GHG record has no value for {source_year}")
    value = record[source_year]
    if co2_scenario == "1pct":
        return value * 1.01 ** (year - fixed_year)
    if co2_scenario == "abrupt4x":
        return 4.0 * value
    return value


def oifs_ghg_mole_fraction(year, month, series, fixed_year, co2_scenario="file", time_name="time"):
    """Monthly mole fraction as ece_cmip_ghg.F90 prescribes it.

    The model holds annual values and interpolates linearly between the two
    years either side of the month, reaching year y's value in June: months
    1-6 move from y-1 towards y with weight (month+6)/12, months 7-12 from y
    towards y+1 with weight (month-6)/12. So in historical and 1pctCO2 the
    series is a monthly ramp (January 1850 of 1pctCO2 sits below the 1850
    value); with a fixed year and no CO2 change it is constant.
    """
    if month <= 6:
        first, weight = year - 1, (month + 6) / 12.0
    else:
        first, weight = year, (month - 6) / 12.0
    c1 = _oifs_annual_ghg(series, first, fixed_year, co2_scenario, time_name)
    c2 = _oifs_annual_ghg(series, first + 1, fixed_year, co2_scenario, time_name)
    return c1 + weight * (c2 - c1)


def co2mass_from_prescribed_co2(data, rule):
    """
    Total atmospheric CO2 mass (kg) per month, as the model prescribed it.

    AWI-ESM3 carries no CO2 tracer. OpenIFS radiation uses one global mass
    mixing ratio, RCARDI = CO2[ppm] * 1e-6 * M(CO2)/M(air), so the CO2 mass
    the model holds is RCARDI times the mass of the atmosphere, taken here
    from the month's area-weighted global-mean surface pressure (``data``,
    monthly ``sp`` on the regular lat-lon grid): mass = ps * 4 pi RA^2 / RG.

    Rule attributes:
      - ``co2_scenario``: file | 1pct | abrupt4x, set by the experiment
        profile; piControl and historical keep the tier default, file.
      - ``forcing_year``: the model's NCMIPFIXYR, the base year of 1pct and
        abrupt4x; null (historical) follows the model year.
      - ``co2_forcing_file``: the annual global-mean input4MIPs CO2 file the
        model read.
    """
    scenario = rule.get("co2_scenario") or "file"
    if scenario not in _CO2_SCENARIOS:
        raise ValueError(f"co2_scenario {scenario!r}: expected one of {', '.join(_CO2_SCENARIOS)}")
    fixed_year = rule.get("forcing_year")
    fixed_year = None if fixed_year is None else int(fixed_year)
    if scenario != "file" and fixed_year is None:
        # The model aborts on this combination too (ece_cmip.F90).
        raise ValueError(f"co2_scenario {scenario!r} needs forcing_year (the model's NCMIPFIXYR)")
    forcing_file = rule.get("co2_forcing_file")
    if not forcing_file:
        raise ValueError("co2mass_from_prescribed_co2 needs co2_forcing_file")
    with xr.open_dataset(forcing_file, decode_times=xr.coders.CFDatetimeCoder(use_cftime=True)) as ds:
        forcing = ghg_annual_record(ds["co2"].load(), rule, "co2")

    da = data if isinstance(data, xr.DataArray) else data[rule.model_variable]
    time_name = next(n for n in ("time", "time_counter") if n in da.dims)
    weights = np.cos(np.deg2rad(da["lat"]))
    atmosphere_mass = da.weighted(weights).mean(("lat", "lon")) * 4.0 * np.pi * _EARTH_RADIUS**2 / _GRAVITY

    years = da[time_name].dt.year.values
    months = da[time_name].dt.month.values
    ppm = [oifs_ghg_mole_fraction(int(y), int(m), forcing, fixed_year, scenario) for y, m in zip(years, months)]
    mole_fraction = xr.DataArray(np.asarray(ppm), dims=time_name, coords={time_name: da[time_name]})
    logger.info(f"co2mass: scenario={scenario} base_year={fixed_year} CO2 ppm {ppm[0]:.3f} .. {ppm[-1]:.3f}")

    result = (mole_fraction * 1e-6 * _CO2_RMWG * atmosphere_mass).astype("float64")
    result.attrs = {"units": "kg"}
    result.name = rule.model_variable
    return result


def scale_by_constant(data, rule):
    """
    Multiply data by a constant factor from rule.scale_factor.

    Generic step for unit conversions that are a simple multiplication,
    e.g. m/s → kg m-2 s-1 (multiply by density).

    Rule attributes:
      - scale_factor: float, the multiplicative factor (required)
      - scaled_units: str, units after scaling (optional, updates attrs)
    """
    factor = float(rule.get("scale_factor"))
    if factor is None:
        raise ValueError("Rule must specify 'scale_factor' for scale_by_constant step")
    result = data * factor
    result.attrs = data.attrs.copy()
    scaled_units = rule.get("scaled_units")
    if scaled_units:
        result.attrs["units"] = scaled_units
    result.name = data.name
    return result


# ============================================================
# Generic compute steps — reusable across models and realms
# ============================================================


def upsample_to_monthly(data, rule):
    """
    Upsample an annual time series to monthly by forward-filling.

    Used for prescribed GHG forcing scalars (CFC11, CFC12, CH4, N2O, etc.)
    that are provided as annual global-mean values in input4MIPs files but
    are required at monthly frequency by CMIP7.

    Each annual value is repeated for all 12 months of that year.
    """
    return data.resample(time="MS").ffill()


def compute_square(data, rule):
    """
    Square the input field.

    Useful for variance-related diagnostics (tossq, sossq, zossq, mlotstsq).

    Rule attributes (optional):
      - squared_units: str, units after squaring (e.g. "degC2", "m2")
    """
    result = data * data
    result.attrs = data.attrs.copy()
    squared_units = rule.get("squared_units")
    if squared_units:
        result.attrs["units"] = squared_units
    result.name = data.name
    return result


def square_with_subdaily_variance(data, rule):
    """Daily mean of the squared field from its daily mean and 3-hourly samples (tossq).

    CMIP7 tossq is the square of the temperature "averaged over the day", the
    mean of T**2, not the square of the mean. FESOM writes the daily mean of
    every time step (sst.fesom.YYYY.nc) and 3-hourly instantaneous values
    (sst_3h_inst.fesom.YYYY.nc, eight per day, the last at midnight). With
    mean(T**2) = mean(T)**2 + var(T), this returns the exact daily mean
    squared plus the variance of that day's eight samples. The monthly product
    is the mean of these days (timeavg).

    Rule attributes:
      - subdaily_file: name of the 3-hourly file, with ``{year}``
      - squared_units: units after squaring (e.g. "degC2")
    """
    import cftime
    import netCDF4

    template = rule.get("subdaily_file")
    if not template:
        raise ValueError("square_with_subdaily_variance needs subdaily_file")
    directory = pathlib.Path(rule.inputs[0].path)
    name = rule.get("model_variable") or data.name
    if data.dims[0] != "time":
        raise ValueError(f"expected time first, got {data.dims}")
    years = data["time"].dt.year.values
    dayofyear = data["time"].dt.dayofyear.values
    out = np.empty(data.shape, dtype="f8")
    for year in sorted(set(int(y) for y in years)):
        index = np.flatnonzero(years == year)
        mean = np.asarray(data.isel(time=index).values, dtype="f8")
        path = directory / template.format(year=year)
        with netCDF4.Dataset(path) as ds:
            var = ds[name]
            times = ds["time"]
            if var.shape[0] != 8 * len(index) or var.shape[1:] != mean.shape[1:]:
                raise ValueError(f"{path.name}: {var.shape} is not 8 samples for each of {len(index)} days")
            stamps = cftime.num2date(times[[0, -1]], times.units, getattr(times, "calendar", "standard"))
            if dayofyear[index[0]] != 1 or (stamps[0].month, stamps[0].day, stamps[0].hour) != (1, 1, 3) \
                    or (stamps[1].year, stamps[1].month, stamps[1].day, stamps[1].hour) != (year + 1, 1, 1, 0):
                raise ValueError(f"{path.name}: samples {stamps[0]}..{stamps[1]} do not cover the days of {year}")
            for start in range(0, len(index), 31):
                stop = min(start + 31, len(index))
                block = np.asarray(var[8 * start:8 * stop], dtype="f8")
                block = block.reshape(stop - start, 8, *block.shape[1:])
                out[index[start:stop]] = mean[start:stop] ** 2 + block.var(axis=1)
    result = data.copy(data=out.astype(data.dtype) if np.issubdtype(data.dtype, np.floating) else out)
    result.attrs = data.attrs.copy()
    if rule.get("squared_units"):
        result.attrs["units"] = rule.get("squared_units")
    result.name = data.name
    return result


def extract_bottom(data, rule):
    """
    Extract the bottom-of-column value from a 3D field.

    Uses the mesh bottom index to select the deepest valid value at each
    horizontal point. Produces a 2D (+ time) field from a 3D input.

    Rule attributes:
      - grid_file: path to mesh file containing bottom index info
      - vertical_dim: name of vertical dimension (auto-detected if not given)
    """
    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError("Rule must specify 'grid_file' for extract_bottom step")

    mesh = xr.open_dataset(grid_file)

    # Auto-detect vertical dimension
    vertical_dim = rule.get("vertical_dim")
    if vertical_dim is None:
        for dim in ["nz1", "depth", "lev", "nz"]:
            if dim in data.dims:
                vertical_dim = dim
                break
    if vertical_dim is None:
        raise ValueError(f"Cannot find vertical dimension in {list(data.dims)}")

    # Get number of levels per node from mesh
    # FESOM meshes typically have 'nlevels' or 'nlevels_nod2D' (1-based count)
    if "nlevels_nod2D" in mesh:
        bottom_idx = mesh["nlevels_nod2D"].values - 2  # 0-based, last valid midpoint
    elif "nlevels" in mesh:
        bottom_idx = mesh["nlevels"].values - 2
    elif "depth_lev" in mesh:
        # DARS2 (HR) and CORE3 (LR, depth_lev_counts_levels): see
        # _last_wet_level. Both verified against the temp output: every node
        # is finite through exactly this level. HR used depth_lev - 2 before
        # (2026-10-26), 500 m above the bottom layer.
        bottom_idx = _last_wet_level(mesh["depth_lev"].values, rule)
    else:
        mesh.close()
        raise ValueError("Mesh file must contain 'nlevels_nod2D', 'nlevels', or 'depth_lev'")
    mesh.close()

    # Clamp to valid range
    nz = data.sizes[vertical_dim]
    bottom_idx = np.clip(bottom_idx, 0, nz - 1)

    # Extract bottom values using advanced indexing
    # Convert bottom_idx to DataArray for .isel compatibility
    horizontal_dim = next(d for d in data.dims if d not in [vertical_dim, "time"])
    idx_da = xr.DataArray(bottom_idx, dims=[horizontal_dim])
    result = data.isel({vertical_dim: idx_da})

    result.attrs = data.attrs.copy()
    result.name = data.name
    return result


def extract_surface(data, rule):
    """
    Extract the surface (top) value from a 3D field.

    Selects index 0 along the vertical dimension to produce a
    2D (+ time) field from a 3D input.

    Rule attributes (optional):
      - vertical_dim: name of vertical dimension (auto-detected if not given)
    """
    vertical_dim = rule.get("vertical_dim")
    if vertical_dim is None:
        for dim in ["nz1", "depth", "lev", "nz"]:
            if dim in data.dims:
                vertical_dim = dim
                break
    if vertical_dim is None:
        raise ValueError(f"Cannot find vertical dimension in {list(data.dims)}")

    result = data.isel({vertical_dim: 0})
    result.attrs = data.attrs.copy()
    result.name = data.name
    return result


def compute_surface_pressure(data, rule):
    """
    Compute sea water pressure at sea surface from SSH.

    pso = p_atm + rho_0 * g * ssh  [Pa]

    CMIP `pso` is absolute sea-water pressure at the surface, which equals
    atmospheric loading plus the hydrostatic head from SSH. Without an
    explicit p_atm field, we add a constant reference atmospheric pressure
    (101325 Pa = standard atmosphere) so the output is centred near 1 atm
    rather than around zero.

    Rule attributes (optional):
      - reference_density: float (default 1030.0 kg/m3, FESOM density_0)
      - gravity: float (default 9.80665 m/s2)
      - reference_atmospheric_pressure: float (default 101325.0 Pa); set
        to 0 to recover the legacy anomaly behaviour.
    """
    rho_0 = float(rule.get("reference_density", FESOM_RHO0))
    g = float(rule.get("gravity", 9.80665))
    p_atm = float(rule.get("reference_atmospheric_pressure", 101325.0))
    result = p_atm + rho_0 * g * data
    result.attrs = data.attrs.copy()
    result.attrs["units"] = "Pa"
    result.name = data.name
    return result


def compute_msftbarot(data, rule):
    """
    Compute ocean barotropic mass streamfunction from SSH.

    Geostrophic approximation for Boussinesq free-surface models:

        psi = rho_0 * g * H / f * eta

    where:
      - eta is sea surface height (SSH, in m)
      - H   is ocean floor depth (bathymetry, in m, positive downward)
      - f   = 2*Omega*sin(lat) is the Coriolis parameter (1/s)
      - rho_0 is reference seawater density (kg/m3)
      - g   is gravitational acceleration (m/s2)

    Derivation: geostrophic balance gives depth-integrated meridional
    transport M_y = rho_0*g*H/f * d(eta)/dx. Integrating M_y = d(psi)/dx
    from the eastern boundary (psi=0) yields psi = rho_0*g*H/f * eta.

    Near the equator where |f| < f_min the result is set to NaN.
    See CMIP7 OMDP document for details on streamfunction approximations
    for free-surface ocean models. The geostrophic approximation breaks
    down within ~10° of the equator (|f| ≈ 2.5e-5 1/s), so f_min=2.5e-5
    is the default — Christian's cli37 review flagged a residual
    artifact band at ±4-10° that came from the previous f_min=1e-5
    cutoff (which only masked |lat| < ~4°).

    Primary input (data) is SSH (sea surface height, in metres).

    Rule attributes:
      - grid_file: path to mesh NetCDF file (must contain 'depth'+'depth_lev'
        or 'zbar_n_bottom', and 'lat' or 'latitude')
      - reference_density: Boussinesq rho_0 (default 1030.0 kg/m3, FESOM density_0)
      - gravity: g (default 9.80665 m/s2)
      - omega: Earth's angular velocity (default 7.2921e-5 rad/s)
      - f_min: minimum |f| cutoff for equatorial masking (default
        2.5e-5 1/s = ±~10° latitude; widen further if downstream tools
        still show non-physical equatorial spikes)
    """
    rho_0 = float(rule.get("reference_density", FESOM_RHO0))
    g = float(rule.get("gravity", 9.80665))
    omega = float(rule.get("omega", 7.2921e-5))
    f_min = float(rule.get("f_min", 2.5e-5))

    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError("Rule must specify 'grid_file' for compute_msftbarot step")

    mesh = xr.open_dataset(grid_file)

    # --- Ocean floor depth H (positive downward) ---
    if "depth_lev" in mesh and "depth" in mesh:
        depth_vals = mesh["depth"].values
        depth_lev = mesh["depth_lev"].values
        H = np.array([depth_vals[min(int(nl) - 1, len(depth_vals) - 1)] if nl > 0 else 0.0 for nl in depth_lev])
    elif "zbar_n_bottom" in mesh:
        H = np.abs(mesh["zbar_n_bottom"].values)
    else:
        mesh.close()
        raise ValueError("Mesh file must contain 'depth'+'depth_lev' or 'zbar_n_bottom'")

    # --- Latitude for Coriolis ---
    if "lat" in mesh:
        lat = mesh["lat"].values
    elif "latitude" in mesh:
        lat = mesh["latitude"].values
    else:
        mesh.close()
        raise ValueError("Mesh file must contain 'lat' or 'latitude'")

    mesh.close()

    # --- Horizontal dimension ---
    horizontal_dim = None
    for dim in ["nod2", "ncells", "node"]:
        if dim in data.dims:
            horizontal_dim = dim
            break
    if horizontal_dim is None:
        raise ValueError(f"Cannot identify horizontal dimension in {list(data.dims)}")

    # --- Coriolis: f = 2*Omega*sin(lat) ---
    f = 2.0 * omega * np.sin(np.deg2rad(lat))
    f_da = xr.DataArray(f, dims=[horizontal_dim])
    H_da = xr.DataArray(H, dims=[horizontal_dim])

    # --- Geostrophic streamfunction approximation ---
    # Mask equatorial singularity before dividing
    f_safe = xr.where(np.abs(f_da) >= f_min, f_da, np.nan)

    psi = rho_0 * g * H_da / f_safe * data

    psi.attrs = {
        "units": "kg s-1",
        "standard_name": "ocean_barotropic_mass_streamfunction",
        "long_name": "Ocean Barotropic Mass Streamfunction",
        "processing_note": (
            f"Geostrophic SSH approx: psi = rho_0*g*H/f*eta. "
            f"rho_0={rho_0} kg/m3, g={g} m/s2, omega={omega} rad/s, "
            f"f_min={f_min} 1/s (NaN in equatorial band where the "
            f"geostrophic balance breaks down)."
        ),
    }
    # Keep original model_variable name; set_variable_attrs will rename to cmor_variable
    psi.name = rule.model_variable
    return psi


# ============================================================
# Sea ice multi-variable compute steps
# These load a second variable from an auxiliary file specified
# in rule attributes.
# ============================================================


def compute_sispeed(data, rule):
    """
    Compute sea ice speed from X and Y velocity components.

    sispeed = sqrt(uice² + vice²)

    Primary input (data) is one velocity component.
    The other component is loaded via the standard path/pattern triplet.

    Rule attributes:
      - second_input_path: directory containing the other component files
      - second_input_pattern: regex matching the filenames
      - second_variable: variable name (default: auto-detect)
    """
    v2 = _load_secondary_mf(rule, "second_input_path", "second_input_pattern", "second_variable")

    result = np.sqrt(data**2 + v2**2)
    result.attrs = {
        "units": "m s-1",
        "standard_name": "sea_ice_speed",
        "long_name": "Sea-Ice Speed",
    }
    result.name = rule.model_variable
    return result


def compute_ice_mass_transport(data, rule):
    """
    Compute sea ice mass transport: velocity × ice mass × cell width.

    CMIP ``sidmasstranx`` / ``sidmasstrany`` are in ``kg s-1`` — the total
    sea-ice mass crossing a cell edge per unit time, not a mass flux per
    unit edge length. The physical formula is

        sidmasstran = uice [m/s] × m_ice [m] × rho_ice [kg/m³]
                    × cell_width_perp [m]

    On a regular grid ``cell_width_perp`` is dy (for x-transport) or dx
    (for y-transport). On FESOM's unstructured mesh there is no clean
    anisotropic edge width per node, so we use the isotropic
    approximation ``sqrt(cell_area)`` — this is what's available in the
    mesh file and matches the FESOM community convention for reporting
    node-level transports on a regular CMIP grid.

    FESOM's ``m_ice`` is *effective ice height per unit area* (units 'm';
    see ice/io_meandata.F90 def_stream long_name "ice height per unit
    area"), so ``m_ice × rho_ice`` converts to mass per area. AOMIP
    ``rho_ice = 910 kg/m³`` is the FESOM default (MOD_ICE.F90:61);
    override via ``rho_ice`` on the rule.

    Without ``cell_width_perp`` and ``rho_ice``, the legacy formula
    ``uice × m_ice`` returned ``m²/s`` mislabelled as ``kg/s`` — values
    were ~5 orders of magnitude too low at TCo319/DARS resolution.

    Rule attributes:
      - mice_path / mice_pattern: m_ice files (required)
      - mice_variable: variable name (default: 'm_ice')
      - rho_ice: ice density, kg/m³ (default 910.0, FESOM AOMIP)
      - grid_file: FESOM mesh.nc containing ``cell_area`` (required)
      - fesom_node_dim: name of node dimension (default: 'nod2')

    FESOM writes ``uice``/``vice`` daily and ``m_ice`` monthly when the run
    is configured with mixed-cadence ice diagnostics. xarray's coord-value
    alignment then leaves a sparse intersection (typically 0 timestamps)
    and downstream ``timeavg`` errors with a CoordinateValidationError.
    Resample the velocity to the m_ice cadence before multiplying so both
    sides agree on time.
    """
    rho_ice = float(rule.get("rho_ice", 910.0))
    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError(
            "Rule must specify 'grid_file' for compute_ice_mass_transport "
            "(needs cell_area to scale by cell width perpendicular to flow)"
        )

    m_ice = _load_secondary_mf(rule, "mice_path", "mice_pattern", "mice_variable")

    # Coarsen whichever side is finer to monthly. m_ice is the canonical
    # FESOM mass cadence (monthly); uice/vice can be daily under high-rate
    # ice diagnostics — average them to monthly so the multiplication
    # broadcasts cleanly.
    data_time = _find_time_dim(data)
    mice_time = _find_time_dim(m_ice)
    if data_time and mice_time and data.sizes.get(data_time) != m_ice.sizes.get(mice_time):
        if data.sizes[data_time] > m_ice.sizes[mice_time]:
            data = data.resample({data_time: "MS"}).mean()
    m_ice = _resample_to_match(data, m_ice)

    mesh = xr.open_dataset(grid_file)
    edge_width = _fesom_edge_width(mesh, data)
    mesh.close()
    if edge_width is None:
        raise ValueError(
            "Mesh file must contain 'cell_area' (m²) aligned to data's "
            "horizontal dimension; effective edge width = sqrt(cell_area) "
            "is required to convert ice transport from m²/s to kg/s."
        )

    result = data * m_ice * rho_ice * edge_width
    result.attrs = data.attrs.copy()
    result.attrs["units"] = "kg s-1"
    result.attrs["processing_note"] = (
        f"sidmasstran = uice * m_ice * rho_ice({rho_ice}) * sqrt(cell_area). "
        f"FESOM m_ice is effective ice height per cell area [m]; "
        f"sqrt(cell_area) is the isotropic Voronoi-cell edge width."
    )
    result.name = data.name
    return result


def compute_sfdsi_from_fw_ice(data, rule):
    """
    Reconstruct CMIP sfdsi (Downward Sea Ice Basal Salt Flux) from the
    sea-ice freshwater flux fw_ice and the surface salinity sss.

    Under linfs (use_virt_salt=.true.) FESOM never populates real_salt_flux
    (the assignment in ice_thermo_cpl.F90 is gated by ``.not. use_virt_salt``),
    so the legacy `sfdsi=realsalt` recipe produces a field of zeros. The
    physical salt flux from sea-ice freeze/melt is instead reconstructed
    from the ice freshwater flux and the local surface salinity:

        sfdsi = -rho_w · (sss/1000) · fw_ice

    Sign convention:
      - freezing  → fw_ice < 0 → sfdsi > 0 (salt rejected INTO ocean)
      - melting   → fw_ice > 0 → sfdsi < 0 (dilution = salt LOST to ocean)

    Units: ``fw_ice`` is ``m s-1`` (volume flux of freshwater per area),
    ``sss`` is ``g kg-1`` (psu), ``rho_w`` is ``kg m-3``; result is
    ``kg salt m-2 s-1``.

    Primary input (``data``): ``fw_ice``.
    Rule attributes:
      - sss_file: glob pattern for FESOM sss file(s) (required)
      - sss_variable: variable name in those files (default: 'sss')
      - reference_density: rho_w (default 1025.0 kg/m³, rhowat of the FESOM ice model)
    """
    rho_w = float(rule.get("reference_density", FESOM_RHOWAT_ICE))
    sss = _load_secondary_mf(rule, "sss_path", "sss_pattern", "sss_variable")
    # FESOM writes sss daily but fw_ice monthly; coarsen sss to monthly so
    # the multiplication broadcasts cleanly. _align_time_to alone leaves the
    # cadence mismatch (12 vs 365) and xarray then aligns on coord-value
    # intersection (7-of-12 mid-month overlaps), which downstream timeavg
    # rejects as a 12-vs-7 CoordinateValidationError.
    sss = _resample_to_match(data, sss)

    result = -rho_w * (sss / 1000.0) * data
    result.attrs = {
        "units": "kg m-2 s-1",
        "standard_name": "downward_sea_ice_basal_salt_flux",
        "long_name": "Downward Sea Ice Basal Salt Flux",
    }
    result.name = rule.model_variable
    return result


def compute_sistressave(data, rule):
    """
    Compute average normal sea ice stress from mEVP stress tensor.

    sistressave = (sigma_11 + sigma_22) / 2

    Primary input (data) is sgm11 dataset.
    Rule attributes:
      - sgm22_file: path to sgm22 file
      - sgm22_variable: variable name (default: 'sgm22')
    """
    sgm22 = _load_secondary_mf(rule, "sgm22_path", "sgm22_pattern", "sgm22_variable")

    result = (data + sgm22) / 2.0
    result.attrs = {
        "units": "N m-1",
        "standard_name": "average_normal_stress_in_sea_ice",
        "long_name": "Average Normal Stress in Sea Ice",
    }
    result.name = rule.model_variable
    return result


def compute_sistressmax(data, rule):
    """
    Compute maximum shear stress from mEVP stress tensor.

    sistressmax = sqrt(((sigma_11 - sigma_22) / 2)² + sigma_12²)

    Primary input (data) is sgm11 dataset.
    Rule attributes:
      - sgm22_file: path to sgm22 file
      - sgm12_file: path to sgm12 file
    """
    sgm22 = _load_secondary_mf(rule, "sgm22_path", "sgm22_pattern", "sgm22_variable")
    sgm12 = _load_secondary_mf(rule, "sgm12_path", "sgm12_pattern", "sgm12_variable")

    result = np.sqrt(((data - sgm22) / 2.0) ** 2 + sgm12**2)
    result.attrs = {
        "units": "N m-1",
        "standard_name": "maximum_shear_stress_in_sea_ice",
        "long_name": "Maximum Shear Stress in Sea Ice",
    }
    result.name = rule.model_variable
    return result


def select_monthly_point_samples(data, rule):
    """
    Keep the instants at 0Z on the first of each month of the rule's years.

    XIOS writes a monthly ``operation="instant"`` stream at the end of each
    output interval, so the year-Y file holds Feb 1 Y .. Jan 1 Y+1 and the
    January 1 sample of year Y sits in the Y-1 file. The CMIP7 tpt monthly
    products ask for the value at 0Z on the first day of each month, so the
    rule reads both files (full LR planner: ``previous_year_input``, which
    also sets ``skip_input_year_filter``) and this step keeps Jan 1 .. Dec 1.
    Anything other than exactly those twelve samples per year is an error.
    """
    year_start = int(rule.get("year_start", rule.get("year")))
    year_end = int(rule.get("year_end", rule.get("year")))
    time = data["time"].dt
    stamps = list(
        zip(
            time.year.values,
            time.month.values,
            time.day.values,
            time.hour.values,
            time.minute.values,
            time.second.values,
        )
    )
    keep = [year_start <= s[0] <= year_end for s in stamps]
    selected = [tuple(int(v) for v in s) for s, k in zip(stamps, keep) if k]
    expected = [(y, m, 1, 0, 0, 0) for y in range(year_start, year_end + 1) for m in range(1, 13)]
    if selected != expected:
        raise ValueError(
            f"INCOMPLETE_INPUT: expected monthly instants at 0Z on Jan 1 .. Dec 1 of "
            f"{year_start}-{year_end}, got {len(selected)} samples; the January sample "
            "is in the previous year's file"
        )
    return data.isel(time=np.flatnonzero(keep))


# ============================================================
# Ocean density and transport steps
# These load auxiliary data (mesh, other variables) from paths
# specified in rule attributes, since pycmor pipelines pass
# a single data object through steps.
# ============================================================


def compute_density(data, rule):
    """
    Compute in-situ sea water density from temperature and salinity
    using gsw (TEOS-10).

    Expects data to be an xr.Dataset containing both temperature and
    salinity variables. Variable names read from rule config:
      - rule.temp_variable (default: 'temp')
      - rule.salt_variable (default: 'salt')

    Returns an xr.DataArray of density (kg/m3).
    """
    import gsw

    temp_var = rule.get("temp_variable", "temp")
    salt_var = rule.get("salt_variable", "salt")

    if isinstance(data, xr.Dataset):
        temp = data[temp_var]
        salt = data[salt_var]
    else:
        raise ValueError("compute_density expects an xr.Dataset with temp and salt variables")

    # Detect vertical dimension for pressure calculation
    vertical_dim = None
    for dim in ["nz1", "nz", "depth", "lev"]:
        if dim in data.dims:
            vertical_dim = dim
            break

    if vertical_dim is not None and vertical_dim in data.coords:
        # Use depth coordinates to compute pressure
        depth_vals = data.coords[vertical_dim]
        # gsw needs pressure in dbar; approximate: pressure ≈ depth (in m) for ocean
        pressure = xr.DataArray(depth_vals.values, dims=[vertical_dim])
    else:
        # Approximate: use 0 dbar (surface) — density won't be pressure-corrected
        logger.warning("No vertical coordinate found, computing density at surface pressure")
        pressure = 0.0

    # TEOS-10: convert practical salinity to absolute salinity (approximate)
    # and potential temperature to conservative temperature
    # For Boussinesq models this is a reasonable approximation
    SA = gsw.SA_from_SP(salt, pressure, 0, 0)  # lon=0, lat=0 approximation
    CT = gsw.CT_from_pt(SA, temp)
    rho = gsw.rho(SA, CT, pressure)

    result = xr.DataArray(rho, dims=temp.dims, coords=temp.coords)
    result.name = rule.model_variable
    result.attrs = {"units": "kg m-3", "standard_name": "sea_water_density"}
    return result


def _fesom_edge_width(mesh, data, horiz_dim_candidates=("nod2", "ncells", "ncol")):
    """Return per-node effective edge width (m) as an xr.DataArray, or None.

    CMIP7 wants mass/salt transport in `kg s-1` (integrated across the cell
    edge perpendicular to the flow). FESOM 2.7's DARS2 mesh doesn't expose
    an explicit edge-length variable; it has `cell_area` (node Voronoi-cell
    area, m²). The effective edge width ≈ sqrt(cell_area) — exact for
    squares, order-of-magnitude correct for irregular Voronoi cells, and
    the convention used by AWI for CMIP6 FESOM submissions.

    Aligns the returned DataArray to the data's horizontal dim name.
    """
    if "cell_area" not in mesh:
        return None
    horiz_dim = next((d for d in data.dims if d in horiz_dim_candidates), None)
    if horiz_dim is None:
        return None
    cell_area = mesh["cell_area"]
    if int(cell_area.size) != int(data.sizes[horiz_dim]):
        return None
    edge_width = np.sqrt(np.asarray(cell_area.values, dtype=float))
    return xr.DataArray(edge_width, dims=[horiz_dim])


def average_w_interfaces_to_midpoints(data, rule):
    """
    Average FESOM ``w`` from layer interfaces to cell-center midpoints,
    matching the CMIP convention for ``wo``.

    FESOM 2.7 emits ``w`` on the top N layer interfaces (N=57 for the
    DARS mesh: surface at z=0 through the top of the deepest layer).
    The mesh has N cell-centre midpoints between N+1 interfaces; only
    the top N interfaces are stored, the bottom-most (seabed) being
    implicitly w=0 (flat-seabed BC).

    cli37's bare passthrough wrote w on the 57 interface depths
    ``[0, 5, 10, 20, 30, …, 6250]`` but labelled the coord with
    ``olevel:name = "nz1"`` (the midpoint name). Reviewers (Christian)
    flagged the result: "uppermost layer not too bad, those below are
    noisy". That's exactly what an interface emission produces — the
    surface BC (w=0 at interface 0) is preserved literally, while every
    deeper interface carries the diagnostic-w noise from integrating
    horizontal divergence down from the surface.

    This step folds adjacent interfaces into midpoints so:
      - the surface BC is averaged into the first midpoint (no more
        "clean top, noisy below" jump);
      - the vertical coord becomes mesh.depth (the CMIP midpoint axis);
      - the output has the same number of levels as the mesh has cells
        (57 here), so downstream CMOR validation matches.

    Formula:
      midpoint[i] = 0.5 * (w[i] + w[i+1])      for i = 0 … N-2
      midpoint[N-1] = 0.5 * w[N-1]              (bottom BC w_seabed=0)

    Rule attributes:
      - grid_file: FESOM mesh netCDF (needs ``depth`` for midpoint
        coords and ``depth_bnds`` for the N-vs-N+1 sanity check)
    """
    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError("Rule must specify 'grid_file' for average_w_interfaces_to_midpoints")

    if not isinstance(data, xr.DataArray):
        raise ValueError("average_w_interfaces_to_midpoints expects an xr.DataArray")

    vertical_dim = next(
        (d for d in ("nz", "nz1", "lev", "depth", "olevel") if d in data.dims),
        None,
    )
    if vertical_dim is None:
        raise ValueError(f"No vertical dimension found in data dims={list(data.dims)}")

    mesh = xr.open_dataset(grid_file)
    if "depth" not in mesh:
        mesh.close()
        raise ValueError("Mesh file must contain 'depth' (midpoint coords)")
    midpoint_depth = np.asarray(mesh["depth"].values, dtype=float)
    n_midpoints = midpoint_depth.size
    mesh.close()

    nz_data = data.sizes[vertical_dim]
    if nz_data == n_midpoints + 1:
        # w on all N+1 interfaces, seabed included, against a mesh whose
        # 'depth' lists exactly the N layers. That is the CORE3 mesh.nc
        # (47 layers, w nz1=48). The DARS2 mesh.nc instead carries one junk
        # trailing 'depth' entry, so there w (57) matches 'depth' (57) and
        # takes the padded branch below, which gives the same midpoints.
        upper = data.isel({vertical_dim: slice(0, -1)})
        lower = data.isel({vertical_dim: slice(1, None)})
    elif nz_data == n_midpoints:
        # Pad the deepest interface with zero (bottom BC: w=0 at seabed),
        # then average adjacent interfaces to get midpoints.
        upper = data
        lower = xr.concat(
            [
                data.isel({vertical_dim: slice(1, None)}),
                xr.zeros_like(data.isel({vertical_dim: 0})).expand_dims({vertical_dim: 1}),
            ],
            dim=vertical_dim,
        )
    else:
        raise ValueError(
            f"Expected vertical size {n_midpoints} or {n_midpoints + 1} (FESOM cell layers "
            f"matching mesh 'depth', or all their interfaces); got {nz_data}"
        )
    # Strip stale interface coords on `lower` so the addition doesn't
    # trigger an axis-value mismatch.
    lower = lower.assign_coords({vertical_dim: upper[vertical_dim].values})
    result = 0.5 * (upper + lower)

    # Replace the interface coord with midpoint depths and rename the
    # dim to the canonical CMIP midpoint name so downstream
    # set_coordinates / map_dimensions sees the expected axis.
    #
    # On the DARS mesh the deepest "midpoint" in mesh.depth is a seabed
    # boundary artefact: depths run monotonically through index N-2
    # (e.g. 6125 m) and then drop back at index N-1 (e.g. 3160 m). The
    # corresponding w-midpoint is just 0.5*w[N-1] (the synthetic seabed
    # BC) so it has no physics either. Trim it so the vertical coord
    # is strictly monotonic — CF §1.2.
    diffs = np.diff(midpoint_depth)
    if not (np.all(diffs > 0) or np.all(diffs < 0)):
        n_keep = 1 + int(np.argmin(diffs > 0)) if diffs[0] > 0 else 1 + int(np.argmin(diffs < 0))
        result = result.isel({vertical_dim: slice(0, n_keep)})
        midpoint_depth = midpoint_depth[:n_keep]
    result = result.assign_coords(
        {
            vertical_dim: xr.DataArray(
                midpoint_depth,
                dims=(vertical_dim,),
                attrs={
                    "long_name": "ocean depth",
                    "standard_name": "depth",
                    "units": "m",
                    "axis": "Z",
                    "positive": "down",
                },
            ),
        }
    )
    if vertical_dim != "nz1":
        result = result.rename({vertical_dim: "nz1"})

    result.attrs = dict(data.attrs)
    result.attrs["processing_note"] = (
        "Averaged from FESOM w on the top N layer interfaces (i.e. layer "
        "tops, surface at z=0) to N cell-centre midpoints. Bottom BC "
        "w_seabed=0 assumed for the deepest midpoint. Surface BC w=0 "
        "folded into the first midpoint, eliminating the 'clean top, "
        "noisy below' artefact."
    )
    result.name = data.name
    return result


def add_bolus_velocity(data, rule):
    """
    Add the parameterized (Gent-McWilliams) velocity to the resolved one.

    The CMIP7 request asks for the residual mean transport, resolved plus parameterized (umo, vmo, wmo, msftm).
    FESOM writes the two apart. ``bolus_w`` is on the nodes like ``w``. ``bolus_u`` and ``bolus_v`` are on the
    elements and go to the nodes as FESOM's compute_vel_nodes (oce_dyn.F90) makes unod from u: the mean over the
    wet elements around the node, weighted with their area. XIOS turns u, unod and bolus_u to geographic
    components alike.

    Rule attributes:
      - bolus_path, bolus_pattern, bolus_variable: the bolus velocity files
      - bolus_mesh_file: fesom.mesh.diag.nc, needed for a field on elements
      - model_variable: name of the resolved velocity when ``data`` is a Dataset
    """
    is_dataset = isinstance(data, xr.Dataset)
    name = rule.get("resolved_variable", rule.get("model_variable")) if is_dataset else data.name
    velocity = data[name] if is_dataset else data
    bolus = _load_secondary_mf(rule, "bolus_path", "bolus_pattern", "bolus_variable")
    if "time" in velocity.dims:
        if bolus.sizes["time"] != velocity.sizes["time"]:
            raise ValueError(f"bolus velocity has {bolus.sizes['time']} times, {name} has {velocity.sizes['time']}")
        months = [[(t.year, t.month) for t in x["time"].to_index()] for x in (velocity, bolus)]
        if months[0] != months[1]:
            raise ValueError(f"bolus velocity and {name} are not of the same months")
    vertical = [next(d for d in ("nz", "nz1", "lev") if d in x.dims) for x in (velocity, bolus)]
    if bolus.sizes[vertical[1]] != velocity.sizes[vertical[0]]:
        raise ValueError(f"bolus velocity has {bolus.sizes[vertical[1]]} levels, {name} {velocity.sizes[vertical[0]]}")
    bolus = bolus.drop_vars([c for c in bolus.coords], errors="ignore").fillna(0.0)
    if "elem" in bolus.dims:
        bolus = _elements_to_nodes(bolus, vertical[1], rule.get("bolus_mesh_file"))
    if vertical[0] != vertical[1]:
        bolus = bolus.rename({vertical[1]: vertical[0]})
    if bolus.sizes["nod2"] != velocity.sizes["nod2"]:
        raise ValueError(f"bolus velocity has {bolus.sizes['nod2']} nodes, {name} {velocity.sizes['nod2']}")
    total = (velocity + bolus).transpose(*velocity.dims)
    total.name = velocity.name
    total.attrs = dict(velocity.attrs)
    return data.assign({name: total}) if is_dataset else total


def _elements_to_nodes(field, vertical_dim, mesh_file):
    """``field(..., elem, vertical)`` as area-weighted mean over the wet elements around each node."""
    from scipy.sparse import csr_matrix

    if mesh_file is None:
        raise ValueError("a velocity on elements requires 'bolus_mesh_file' (fesom.mesh.diag.nc)")
    with xr.open_dataset(mesh_file) as mesh:
        nodes = np.asarray(mesh["face_nodes"].values).astype("int64")
        elem_area = np.asarray(mesh["elem_area"].values, dtype="float64")
        bottom = np.asarray(mesh["nlevels"].values).astype("int64") - 1  # number of layers above the sea floor
        top = np.asarray(mesh["ulevels"].values).astype("int64") - 1  # layers inside the ice shelf
        n_nodes = mesh.sizes["nod2"]
    nodes = nodes - nodes.min()
    n_elem, n_layers = elem_area.size, field.sizes[vertical_dim]
    if nodes.shape != (3, n_elem) or field.sizes["elem"] != n_elem:
        raise ValueError(f"{mesh_file} has {n_elem} elements, the field {field.sizes['elem']}")
    layer = np.arange(n_layers)
    weight = elem_area[:, None] * ((layer < bottom[:, None]) & (layer >= top[:, None]))
    around = csr_matrix((np.ones(3 * n_elem), (nodes.ravel(), np.tile(np.arange(n_elem), 3))), shape=(n_nodes, n_elem))
    total = around @ weight

    def one(block):
        out = np.zeros(block.shape[:-2] + (n_nodes, n_layers))
        for i in np.ndindex(block.shape[:-2]):
            np.divide(around @ (weight * block[i]), total, out=out[i], where=total > 0)
        return out

    if field.chunks is not None:
        field = field.chunk({"elem": -1, vertical_dim: -1})
    return xr.apply_ufunc(
        one,
        field,
        input_core_dims=[["elem", vertical_dim]],
        output_core_dims=[["nod2", vertical_dim]],
        exclude_dims={"elem"},
        dask="parallelized",
        output_dtypes=["float64"],
        dask_gufunc_kwargs={"output_sizes": {"nod2": n_nodes}},
    )


def compute_vertical_mass_transport(data, rule):
    """
    Upward ocean mass transport (CMIP ``wmo``) on the layers, kg s-1.

    ``wmo = rho_0 * mean over the two interfaces of the layer of (w * nod_area)``

    FESOM's horizontal area shrinks with depth along the coast and the slopes, and the model computes ``w`` with
    ``nod_area(nz, nod2)`` of the interface. With the surface ``cell_area`` at every depth the global sum of ``wmo``
    does not vanish; with ``nod_area`` it does.

    Rule attributes:
      - volume_area_file: fesom.mesh.diag.nc with ``nod_area`` (row k is the area of interface k and of layer k)
      - grid_file: FESOM mesh netCDF (midpoint depths, see average_w_interfaces_to_midpoints)
      - reference_density: Boussinesq rho_0 (default 1030.0 kg/m3, FESOM density_0)
    """
    if not isinstance(data, xr.DataArray):
        raise ValueError("compute_vertical_mass_transport expects velocity as xr.DataArray")
    vertical_dim = next((d for d in ("nz", "nz1", "lev", "depth", "olevel") if d in data.dims), None)
    horizontal_dim = next((d for d in ("nod2", "ncells", "ncol") if d in data.dims), None)
    if vertical_dim is None or horizontal_dim is None:
        raise ValueError(f"Expected a vertical and a node dimension, got {list(data.dims)}")
    if not rule.get("volume_area_file"):
        raise ValueError("compute_vertical_mass_transport requires 'volume_area_file' (fesom.mesh.diag.nc)")
    rho_0 = float(rule.get("reference_density", FESOM_RHO0))
    # Read lazily for lazy data: on the HR mesh nod_area is 1.4 GB, too much to carry in the task graph.
    area = xr.open_dataset(rule.get("volume_area_file"), chunks=None if data.chunks is None else {})["nod_area"]
    sizes = (data.sizes[vertical_dim], data.sizes[horizontal_dim])
    if area.shape != sizes:
        raise ValueError(f"nod_area has shape {area.shape}, the data have (interface, node) {sizes}")
    area = xr.DataArray(area.data, dims=(vertical_dim, horizontal_dim)).fillna(0.0)

    flux = (data.fillna(0.0) * area).transpose(*data.dims)
    flux.name = data.name
    transport = average_w_interfaces_to_midpoints(flux, rule) * rho_0
    wet = area.isel({vertical_dim: slice(0, transport.sizes["nz1"])}) > 0
    transport = transport.where(wet if vertical_dim == "nz1" else wet.rename({vertical_dim: "nz1"}))
    transport.name = data.name
    transport.attrs = {
        "units": "kg s-1",
        "processing_note": f"rho_0({rho_0}) * mean over the layer interfaces of w * nod_area(nz, nod2).",
    }
    return transport


def compute_mass_transport(data, rule):
    """
    Compute ocean mass transport from velocity.

    Horizontal (transport_component in {'x','y'}):
      mass_transport = u * rho_0 * dz * sqrt(cell_area)
      Units: m/s * kg/m³ * m * m = kg/s, integrated across the cell's
      Voronoi-edge perpendicular to the flow.

    Vertical (transport_component == 'z'):
      mass_transport = w * rho_0 * cell_area
      Units: m/s * kg/m³ * m² = kg/s, integrated across the horizontal
      face of the cell. (The horizontal formula's `dz * sqrt(cell_area)`
      term is the wrong area for the vertical face — using it for `w`
      undercounts by ~dz/sqrt(cell_area), which at FESOM HR resolution
      is ~50 m / 1e4 m = ~200x too small.) cell_area is the area at the
      surface; compute_vertical_mass_transport uses the area of every depth.

    Rule attributes:
      - reference_density: Boussinesq rho_0 (default 1030.0 kg/m3, FESOM density_0)
      - transport_component: 'x', 'y', or 'z' (controls area factor)
      - grid_file: path to FESOM mesh netCDF (needs `depth_bnds` and
        `cell_area`)
    """
    rho_0 = float(rule.get("reference_density", FESOM_RHO0))
    grid_file = rule.get("grid_file")
    component = rule.get("transport_component", "")

    # data is a DataArray (velocity field, already extracted by get_variable)
    if not isinstance(data, xr.DataArray):
        raise ValueError("compute_mass_transport expects velocity as xr.DataArray")

    # Get layer thickness and cell-edge width / cell area from mesh
    mesh = xr.open_dataset(grid_file)
    if "depth_bnds" in mesh:
        depth_bnds = mesh["depth_bnds"].values
        dz = np.diff(depth_bnds)
    else:
        mesh.close()
        raise ValueError("Mesh file must contain 'depth_bnds' for layer thickness")
    edge_width = _fesom_edge_width(mesh, data)
    # cell_area is needed verbatim for vertical mass flux (horizontal face)
    horiz_dim_for_area = next((d for d in data.dims if d in ("nod2", "ncells", "ncol")), None)
    if str(component).lower() == "z" and horiz_dim_for_area is not None and "cell_area" in mesh:
        cell_area = xr.DataArray(
            np.asarray(mesh["cell_area"].values, dtype=float),
            dims=[horiz_dim_for_area],
        )
    else:
        cell_area = None
    mesh.close()
    if edge_width is None:
        raise ValueError(
            "Mesh file must contain 'cell_area' (m²) aligned to data's "
            "horizontal dimension; effective edge width = sqrt(cell_area) "
            "is required to convert transport from kg/(s*m) to kg/s."
        )

    # Detect vertical dimension
    vertical_dim = None
    for dim in ["nz1", "nz", "depth", "lev"]:
        if dim in data.dims:
            vertical_dim = dim
            break

    if vertical_dim is None:
        raise ValueError(f"No vertical dimension found in data. Dims: {list(data.dims)}")

    # Build thickness array matching the vertical dimension
    nz_data = data.sizes[vertical_dim]
    if len(dz) >= nz_data:
        thickness = xr.DataArray(dz[:nz_data], dims=[vertical_dim])
    elif nz_data == len(dz) + 1:
        # Data is on W-levels (interfaces), e.g. w with nz=48 vs 47 cell centers.
        # Average from interfaces to cell centers before multiplying by dz.
        logger.info(
            f"W-level data detected ({nz_data} levels vs {len(dz)} layers). " f"Averaging interfaces to cell centers."
        )
        upper = data.isel({vertical_dim: slice(None, -1)})
        lower = data.isel({vertical_dim: slice(1, None)})
        # Align by dropping the vertical coordinate so broadcasting works
        lower = lower.assign_coords({vertical_dim: upper[vertical_dim].values})
        data = 0.5 * (upper + lower)
        nz_data = len(dz)
        thickness = xr.DataArray(dz[:nz_data], dims=[vertical_dim])
    else:
        raise ValueError(f"Mesh has {len(dz)} levels but data has {nz_data}")

    # Vertical mass transport (Omon.wmo): the area is the horizontal cell
    # face, not the vertical Voronoi-edge. Use cell_area directly.
    # Horizontal mass transport (Omon.{umo,vmo}): integrate across the
    # vertical face = dz * sqrt(cell_area).
    if str(component).lower() == "z" and cell_area is not None:
        transport = data * rho_0 * cell_area
        area_note = "cell_area (horizontal face)"
    else:
        transport = data * rho_0 * thickness * edge_width
        area_note = "dz * sqrt(cell_area) (vertical face perpendicular to flow)"

    transport.name = data.name
    transport.attrs = {
        "units": "kg s-1",
        "processing_note": (
            f"Computed as velocity * rho_0({rho_0}) * {area_note}. "
            f"Integrated mass transport across grid-cell {component}-face."
        ),
    }
    return transport


def compute_salt_transport(data, rule):
    """
    Compute 3D ocean salt mass transport from velocity and salinity.

    sfx = u * S * rho_0 * dz * sqrt(cell_area)  (x-component, kg s-1)
    sfy = v * S * rho_0 * dz * sqrt(cell_area)  (y-component, kg s-1)

    Salt (S) from FESOM is in psu (g/kg); converted to kg/kg by * 1e-3.
    Result is integrated salt mass transport across the Voronoi-cell edge
    (kg s-1) as CMIP7 Omon.{sfx,sfy} require — same edge-width treatment
    as compute_mass_transport.

    Rule attributes:
      - grid_file: path to FESOM mesh (needs `depth_bnds` and `cell_area`)
      - salt_path: directory containing salt files
      - salt_pattern: glob pattern for salt files (e.g. salt.fesom.*.nc)
      - salt_variable: variable name in salt files (default: 'salt')
      - reference_density: Boussinesq rho_0 (default 1030.0 kg/m3, FESOM density_0)
      - transport_component: 'x' or 'y' (for metadata only)
    """
    rho_0 = float(rule.get("reference_density", FESOM_RHO0))
    grid_file = rule.get("grid_file")

    if not isinstance(data, xr.DataArray):
        raise ValueError("compute_salt_transport expects velocity as xr.DataArray")

    # Load layer thickness and cell-edge width from mesh
    mesh = xr.open_dataset(grid_file)
    if "depth_bnds" not in mesh:
        mesh.close()
        raise ValueError("Mesh file must contain 'depth_bnds' for layer thickness")
    dz = np.diff(mesh["depth_bnds"].values)
    edge_width = _fesom_edge_width(mesh, data)
    mesh.close()
    if edge_width is None:
        raise ValueError(
            "Mesh file must contain 'cell_area' (m²) aligned to data's "
            "horizontal dimension; effective edge width = sqrt(cell_area) "
            "is required to convert transport from kg/(s*m) to kg/s."
        )

    # Detect vertical dimension
    vertical_dim = None
    for dim in ["nz1", "nz", "depth", "lev"]:
        if dim in data.dims:
            vertical_dim = dim
            break
    if vertical_dim is None:
        raise ValueError(f"No vertical dimension found in data. Dims: {list(data.dims)}")

    nz_data = data.sizes[vertical_dim]
    if len(dz) >= nz_data:
        thickness = xr.DataArray(dz[:nz_data], dims=[vertical_dim])
    else:
        raise ValueError(f"Mesh has {len(dz)} levels but data has {nz_data}")

    # Load salinity as secondary field
    salt = _load_secondary_mf(rule, "salt_path", "salt_pattern", "salt_variable")

    # Align time axis if needed (salt may have different time resolution)
    if "time" in data.dims and "time" in salt.dims:
        if len(salt.time) == len(data.time):
            salt = salt.assign_coords(time=data.time)
        else:
            salt = salt.reindex(time=data.time, method="ffill")

    # Convert psu → kg/kg, then compute integrated transport.
    # sfx [kg s-1] = u [m/s] * S [kg/kg] * rho_0 [kg/m3] * dz [m] * w [m]
    salt_kgkg = salt * 1e-3
    transport = data * salt_kgkg * rho_0 * thickness * edge_width

    component = rule.get("transport_component", "")
    transport.name = data.name
    transport.attrs = {
        "units": "kg s-1",
        "processing_note": (
            f"Computed as velocity * (salt*1e-3) * rho_0({rho_0}) * dz "
            f"* sqrt(cell_area). Integrated salt transport across "
            f"grid-cell {component}-face."
        ),
    }
    return transport


def compute_salt_transport_integrated(data, rule):
    """
    Compute 2D vertically integrated ocean salt mass transport.

    sfx_int = sum_z( u * S * rho_0 * dz )  (x-component)
    sfy_int = sum_z( v * S * rho_0 * dz )  (y-component)

    Calls compute_salt_transport to get the 3D field, then sums over the
    vertical dimension to produce a 2D (lat/lon or unstructured node) field.

    Rule attributes: same as compute_salt_transport.
    """
    transport_3d = compute_salt_transport(data, rule)

    # Detect vertical dimension on the result
    vertical_dim = None
    for dim in ["nz1", "nz", "depth", "lev"]:
        if dim in transport_3d.dims:
            vertical_dim = dim
            break
    if vertical_dim is None:
        raise ValueError(f"No vertical dimension on transport field. Dims: {list(transport_3d.dims)}")

    transport_2d = transport_3d.sum(dim=vertical_dim)
    transport_2d.name = transport_3d.name
    component = rule.get("transport_component", "")
    transport_2d.attrs = {
        "units": "kg s-1",
        "processing_note": (f"Vertically integrated salt transport (sum over depth). " f"Component: {component}."),
    }
    return transport_2d


def _zostoga_reference_temperature(data, rule, vertical_dim, horizontal_dim):
    """Reference temperature for zostoga and a note saying what it is.

    ``reference_temperature`` names a FESOM temperature file whose time mean
    is the reference state, for AWI-ESM3 HR the piControl year the
    experiments branch from (piControl 1949), so that every experiment and
    piControl itself share one zero. Without it the reference is the time
    mean of the data being processed. Cmorized a year at a time, that is
    each year's own mean, which leaves zostoga without any trend; it is
    kept only so a setup without a reference still runs, and says so.
    """
    path = rule.get("reference_temperature")
    if not path:
        logger.warning(
            "zostoga: no reference_temperature; using the time mean of the processed period, "
            "which removes any trend when years are cmorized one at a time"
        )
        ref = data.mean(dim="time") if "time" in data.dims else data
        return ref, "the time mean of the processed period"
    variable = rule.get("reference_temperature_variable", rule.model_variable)
    with xr.open_dataset(path) as ds:
        ref = ds[variable]
        ref = (ref.mean(dim="time") if "time" in ref.dims else ref).load()
    # The reference file may name the dimensions differently; match them by size.
    rename = {}
    for d in ref.dims:
        if d in (vertical_dim, horizontal_dim):
            continue
        for want in (vertical_dim, horizontal_dim):
            if ref.sizes[d] == data.sizes[want] and want not in ref.dims and want not in rename.values():
                rename[d] = want
                break
    ref = ref.rename(rename)
    if set(ref.dims) != {vertical_dim, horizontal_dim} or any(ref.sizes[d] != data.sizes[d] for d in ref.dims):
        raise ValueError(
            f"zostoga reference {path} has dims {dict(ref.sizes)}, the data "
            f"{ {d: data.sizes[d] for d in (vertical_dim, horizontal_dim)} }"
        )
    return ref.transpose(vertical_dim, horizontal_dim), f"the time mean of {_os.path.basename(path)}"


def compute_zostoga(data, rule):
    """
    Compute global average thermosteric sea level change.

    zostoga = (1/A_ocean) * integral( -alpha * delta_T * dz * dA )

    where alpha is thermal expansion coefficient, delta_T is temperature
    anomaly from reference, dz is layer thickness, dA is cell area.

    Simplified approach: compute steric height anomaly from temperature
    and salinity relative to a reference state.

    Rule attributes:
      - grid_file: path to mesh file (for cell_area and depth_bnds)
      - salt_file: path to salinity file (optional, for full steric)
      - reference_density: rho_0 (default 1030.0, FESOM density_0)
      - reference_temperature: FESOM temperature file whose time mean is the
        reference state (see _zostoga_reference_temperature)
    """
    import gsw

    rho_0 = float(rule.get("reference_density", FESOM_RHO0))
    grid_file = rule.get("grid_file")

    # data is a DataArray of temperature (from get_variable step)
    if not isinstance(data, xr.DataArray):
        raise ValueError("compute_zostoga expects temperature as xr.DataArray")

    # Load mesh for cell areas and depth info
    mesh = xr.open_dataset(grid_file)
    cell_area = mesh["cell_area"].values if "cell_area" in mesh else None
    depth_bnds = mesh["depth_bnds"].values if "depth_bnds" in mesh else None
    mesh.close()

    if cell_area is None or depth_bnds is None:
        raise ValueError("Mesh must contain 'cell_area' and 'depth_bnds'")

    dz = np.diff(depth_bnds)

    # Detect dimensions
    vertical_dim = None
    for dim in ["nz1", "nz", "depth", "lev"]:
        if dim in data.dims:
            vertical_dim = dim
            break
    horizontal_dim = None
    for dim in ["nod2", "ncells", "node"]:
        if dim in data.dims:
            horizontal_dim = dim
            break

    if vertical_dim is None or horizontal_dim is None:
        raise ValueError(f"Cannot identify dims. Available: {list(data.dims)}")

    # Load salinity if available for full steric computation
    if rule.get("salt_path") and rule.get("salt_pattern"):
        salt = _load_secondary_mf(rule, "salt_path", "salt_pattern", "salt_variable")
    else:
        # Assume constant salinity of 35 psu for thermosteric-only
        salt = xr.full_like(data, 35.0)
        logger.warning("No salt_path/salt_pattern specified, using constant S=35 for thermosteric computation")

    # Build thickness and area arrays
    nz = data.sizes[vertical_dim]
    thickness = xr.DataArray(dz[:nz], dims=[vertical_dim])
    area = xr.DataArray(cell_area, dims=[horizontal_dim])

    # Compute pressure from depth
    pressure = xr.DataArray(depth_bnds[:nz], dims=[vertical_dim])

    temp_ref, reference_note = _zostoga_reference_temperature(data, rule, vertical_dim, horizontal_dim)

    # Compute density for actual and reference states
    SA = gsw.SA_from_SP(salt, pressure, 0, 0)
    CT = gsw.CT_from_pt(SA, data)
    CT_ref = gsw.CT_from_pt(SA, temp_ref)

    rho_actual = gsw.rho(SA, CT, pressure)
    rho_ref = gsw.rho(SA, CT_ref, pressure)

    # Steric height anomaly per column:
    # delta_eta = -1/rho_0 * integral((rho - rho_ref) * dz)
    delta_rho = rho_actual - rho_ref
    steric_height = (-1.0 / rho_0) * (delta_rho * thickness).sum(dim=vertical_dim)

    # Global area-weighted mean
    total_area = area.sum()
    zostoga = (steric_height * area).sum(dim=horizontal_dim) / total_area

    # Keep the model_variable name so set_variable can find and rename it
    zostoga.name = rule.model_variable
    zostoga.attrs = {
        "units": "m",
        "standard_name": "global_average_thermosteric_sea_level_change",
        "long_name": "Global Average Thermosteric Sea Level Change",
        "processing_note": f"Computed from the temperature anomaly relative to {reference_note}. rho_0={rho_0}",
    }
    return zostoga


def compute_zostoga_fixed_reference(data, rule):
    """Global thermosteric sea level change against one fixed reference state.

    For each month t, with the month's own Absolute Salinity SA_t:

        zostoga(t) = -sum_k,n (rho(SA_t, CT_t) - rho(SA_t, CT_ref)) / rho(SA_t, CT_ref)
                     * hnode * nod_area / sum_n nod_area(surface)

    CT_ref comes from the potential temperature averaged over the reference
    years in ``zostoga_reference_path`` / ``zostoga_reference_pattern``; the
    planner sets those from ``zostoga_reference_years`` and freezes the files,
    so every task of every leg subtracts the same state. ``compute_zostoga``
    (HR) instead subtracts each task's own mean, which resets the baseline.
    Thickness is the archived hnode, area the model's depth-dependent
    nod_area (``volume_area_file``), pressure the TEOS-10 pressure of the
    layer mid-depths. The area normalising the volume change is the ocean
    surface open to the atmosphere (nod_area of the top layer).

    Primary input: monthly potential temperature (time, nod2, nz).
    Rule attributes: salt_path/salt_pattern/salt_variable,
    hnode_path/hnode_pattern/hnode_variable, volume_area_file, grid_file
    (lon/lat), zostoga_reference_path/zostoga_reference_pattern.
    """
    import gsw

    temp = data if isinstance(data, xr.DataArray) else data[rule.model_variable]
    level_dim = next(d for d in ("nz1", "nz") if d in temp.dims)
    node_dim = next(d for d in ("nod2", "ncells") if d in temp.dims)
    temp = temp.transpose("time", node_dim, level_dim)
    salt = _load_secondary_mf(rule, "salt_path", "salt_pattern", "salt_variable").transpose("time", node_dim, ...)
    hnode = _load_secondary_mf(rule, "hnode_path", "hnode_pattern", "hnode_variable").transpose(
        "time", node_dim, ...
    )
    nlev = temp.sizes[level_dim]
    area = _depth_dependent_node_area(rule, nlev).values.T  # (node, level)
    surface_area = float(area[:, 0].sum())
    with xr.open_dataset(rule.get("grid_file")) as mesh:
        lon = np.asarray(mesh["lon"].values, dtype=float)[:, None]
        lat = np.asarray(mesh["lat"].values, dtype=float)[:, None]
    depth = np.asarray(temp[level_dim].values, dtype=float)[None, :]
    pressure = gsw.p_from_z(-depth, lat)

    path, pattern = rule.get("zostoga_reference_path"), rule.get("zostoga_reference_pattern")
    regex = _re.compile(pattern)
    files = sorted(_os.path.join(path, f) for f in _os.listdir(path) if regex.fullmatch(f))
    if not files:
        raise FileNotFoundError(f"No zostoga reference files matching {pattern!r} in {path}")
    with xr.open_mfdataset(files, use_cftime=True) as ref:
        variable = rule.get("zostoga_reference_variable", "temp")
        ref_dims = ref[variable].dims
        reference = ref[variable].transpose(*[d for d in ref_dims if d in ("time", "time_counter")], node_dim, ...)
        reference = np.asarray(reference.mean(reference.dims[0]).values, dtype=float)
    logger.info(f"zostoga: fixed reference from {len(files)} files ({files[0]} .. {files[-1]})")

    values = []
    for t in range(temp.sizes["time"]):
        pt = np.asarray(temp.isel(time=t).values, dtype=float)
        sa = gsw.SA_from_SP(np.asarray(salt.isel(time=t).values, dtype=float), pressure, lon, lat)
        rho = gsw.rho(sa, gsw.CT_from_pt(sa, pt), pressure)
        rho_ref = gsw.rho(sa, gsw.CT_from_pt(sa, reference), pressure)
        h = np.asarray(hnode.isel(time=t).values, dtype=float)
        dv = -(rho - rho_ref) / rho_ref * h * area
        values.append(np.nansum(dv) / surface_area)
    result = xr.DataArray(
        np.asarray(values),
        dims=("time",),
        coords={"time": temp["time"].values},
        name=rule.model_variable,
        attrs={
            "units": "m",
            "standard_name": "global_average_thermosteric_sea_level_change",
            "long_name": "Global Average Thermosteric Sea Level Change",
            "processing_note": "relative to the fixed temperature state of "
            f"{_os.path.basename(files[0])} .. {_os.path.basename(files[-1])} (time mean); "
            "salinity held at each month's value; TEOS-10; hnode x nod_area volumes",
        },
    )
    return result


# ============================================================
# Vertical integration step
# ============================================================


# The four layers behind the CMIP7 ``oplayer4`` axis, as depth ranges in metres.
#
# The axis itself is labelled in bar and the data request supplies only the four
# coordinate values, 15, 50, 136 and 1000, with must_have_bounds "yes" and no
# bounds. The CMIP7 ocean data request paper (Griffies et al., GMD 19, 6043,
# 2026) names the layers: "the standard set of layers used in the observational
# literature is based on hydrostatic pressure ranges (0-300, 0-700, 0-2000 m and
# total depth, where meter ranges imply their hydrostatic pressure equivalents)".
#
# Which of the two possible readings that is can be settled by arithmetic rather
# than by asking. Converting the depths with p = rho*g*h (rho 1025, g 9.81) and
# taking layer midpoints:
#
#   disjoint    0-300 m -> 15.08   300-700 -> 50.28   700-2000 -> 135.75   matches 15, 50, 136
#   cumulative  0-300 m -> 15.08   0-700   -> 35.19   0-2000   -> 100.55   matches only the first
#
# So the four values are midpoints of *disjoint* layers, and the fourth, 1000,
# belongs to an open-ended layer below 2000 m.
_OPLAYER4_EDGES_M = (0.0, 300.0, 700.0, 2000.0, np.inf)
_OPLAYER4_PDEPTH_BAR = (15.0, 50.0, 136.0, 1000.0)
_SEAWATER_RHO = 1025.0
_GRAVITY = 9.81


def _depth_to_bar(metres):
    return _SEAWATER_RHO * _GRAVITY * np.asarray(metres, dtype=float) / 1e5


def integrate_over_pressure_layers(data: xr.DataArray, rule) -> xr.Dataset:
    """Integrate a 3-D ocean field over the four ``oplayer4`` layers.

    ``scint``, ``phcint`` and ``absscint`` are not one integral per column but
    four, one per layer. cli114 shipped them as ``(time, nod2)``, a single
    whole-column value, because the pipeline used the general
    :func:`vertical_integrate`. The request wants ``(time, pdepth, ncells)``.

    Integration is done over depth, not over pressure. The layer definition is a
    depth range in the source paper and only *expressed* as pressure on the axis,
    so converting the model's depth levels to pressure first would add an
    assumed density for no gain.

    Model layers that straddle a layer boundary are split by their overlap, so
    the sum over the four layers equals the whole-column integral exactly.

    The physical constants stay where they were: this returns the plain
    thickness-weighted integral (psu m, degC m) and ``scale_by_constant``
    applies rho*1e-3 or rho*cp afterwards, as before.
    """
    vertical_dim = next((d for d in ("nz", "nz1", "depth", "lev") if d in data.dims), None)
    if vertical_dim is None:
        raise ValueError(f"integrate_over_pressure_layers: no vertical dimension in {list(data.dims)}")

    grid_file = rule.get("grid_file")
    if not grid_file:
        raise ValueError("integrate_over_pressure_layers: rule needs grid_file for the layer interfaces")
    with xr.open_dataset(grid_file, decode_times=False) as mesh:
        _, thickness = _mesh_vertical_geometry(mesh)
    interfaces = np.concatenate([[0.0], np.cumsum(thickness)])
    nlev = data.sizes[vertical_dim]
    if thickness.size != nlev:
        raise ValueError(
            f"integrate_over_pressure_layers: mesh has {thickness.size} layers "
            f"but the field has {nlev} on {vertical_dim!r}"
        )

    finite = xr.where(np.isfinite(data), data, 0.0)
    wet = np.isfinite(data)

    slabs, wet_thickness = [], []
    for lower, upper in zip(_OPLAYER4_EDGES_M[:-1], _OPLAYER4_EDGES_M[1:]):
        # metres of each model layer that fall inside this depth range
        top = np.maximum(interfaces[:-1], lower)
        bottom = np.minimum(interfaces[1:], upper)
        overlap = np.clip(bottom - top, 0.0, None)
        weight = xr.DataArray(overlap, dims=(vertical_dim,))
        slabs.append((finite * weight).sum(dim=vertical_dim))
        wet_thickness.append((wet * weight).sum(dim=vertical_dim))
        logger.info(
            f"  oplayer4 {lower:.0f}-{upper if np.isfinite(upper) else float('inf'):.0f} m: "
            f"{int((overlap > 0).sum())} Modellschichten beteiligt"
        )

    stacked = xr.concat(slabs, dim="pdepth")
    dry = xr.concat(wet_thickness, dim="pdepth") == 0
    stacked = stacked.where(~dry)

    # A DataArray is returned, not a Dataset: the next step in the pipeline is
    # scale_by_constant, which does ``data * factor`` and ``result.name =
    # data.name``, and a Dataset has neither. The layer bounds therefore cannot
    # ride along here (xarray refuses a coordinate whose ``bnds`` dimension the
    # array does not have). They are a property of the axis rather than of this
    # computation, so they live with the other coordinate metadata in
    # files.py:_EXACT_VERTICAL_BOUNDS and are attached at write time.
    result = stacked.assign_coords(pdepth=np.array(_OPLAYER4_PDEPTH_BAR, dtype="float64"))
    result["pdepth"].attrs = {
        "standard_name": "sea_water_pressure_due_to_sea_water",
        "long_name": "Hydrostatic Pressure Layers",
        "units": "bar",
        "axis": "Z",
        "positive": "down",
        "bounds": "pdepth_bnds",
    }
    result.attrs.update(rule.get("integration_attrs") or {})
    result.name = rule.model_variable
    return result


def convert_to_teos10(data, rule):
    """Convert FESOM practical salinity / potential temperature to a TEOS-10 variable.

    FESOM uses the JM equation of state with practical salinity and potential
    temperature (oce_modules.F90) and carries no Absolute Salinity anomaly. The
    conversion therefore goes through gsw with its global atlas, before the
    oplayer4 integral, at the pressure of each layer mid-depth:

      - ``absolute_salinity``: SA = gsw.SA_from_SP(SP, p, lon, lat)
      - ``preformed_salinity``: S* = gsw.Sstar_from_SP(SP, p, lon, lat)
      - ``conservative_temperature``: CT = gsw.CT_from_pt(SA, pt), SA from the
        practical salinity in ``salt_path`` / ``salt_pattern`` / ``salt_variable``

    ``teos10_variable`` selects the output. ``grid_file`` supplies lon/lat.
    """
    import gsw

    target = rule.get("teos10_variable")
    level_dim = next(d for d in ("nz", "nz1", "depth", "lev") if d in data.dims)
    node_dim = next(d for d in ("nod2", "ncells") if d in data.dims)
    with xr.open_dataset(rule.get("grid_file"), decode_times=False) as mesh:
        lon = xr.DataArray(np.asarray(mesh["lon"].values, dtype=float), dims=(node_dim,))
        lat = xr.DataArray(np.asarray(mesh["lat"].values, dtype=float), dims=(node_dim,))
    depth = xr.DataArray(np.asarray(data[level_dim].values, dtype=float), dims=(level_dim,))
    pressure = xr.apply_ufunc(gsw.p_from_z, -depth, lat)

    def ufunc(function, *args):
        return xr.apply_ufunc(function, *args, dask="parallelized", output_dtypes=[float])

    if target == "absolute_salinity":
        result = ufunc(gsw.SA_from_SP, data, pressure, lon, lat)
        attrs = {"units": "g kg-1", "long_name": "Sea Water Absolute Salinity"}
    elif target == "preformed_salinity":
        result = ufunc(gsw.Sstar_from_SP, data, pressure, lon, lat)
        attrs = {"units": "g kg-1", "long_name": "Sea Water Preformed Salinity"}
    elif target == "conservative_temperature":
        salt = _load_secondary_mf(rule, "salt_path", "salt_pattern", "salt_variable")
        salt = salt.drop_vars([c for c in salt.coords if c not in salt.dims])
        absolute = ufunc(gsw.SA_from_SP, salt, pressure, lon, lat)
        result = ufunc(gsw.CT_from_pt, absolute, data)
        attrs = {"units": "degC", "long_name": "Sea Water Conservative Temperature"}
    else:
        raise ValueError(f"teos10_variable must be absolute_salinity, preformed_salinity or "
                         f"conservative_temperature, not {target!r}")
    result = result.transpose(*data.dims)
    result.attrs = dict(attrs, processing_note=f"TEOS-10 {target} from FESOM output via gsw at layer mid-depth pressure")
    result.name = data.name
    return result

# Used only when neither the rule nor the environment names a state directory.
# A campaign exports PYCMOR_CLIMATOLOGY_STATE_DIR=<campaign>/climatologies, so
# each campaign keeps its own accumulator: a test campaign never pools its
# years with the real one, and nobody needs write access to this path.
_CLIMATOLOGY_STATE_DEFAULT = "/work/bb1469/a270092/cmorized/climatologies"


def _climatology_state_path(rule, state_dir):
    """Where this rule's accumulator lives, keyed by what makes it distinct.

    The accumulator is the only piece of pycmor state that outlives a single
    run, so it is the only place where two runs can silently contaminate each
    other. Keying it on the compound name alone put piControl, historical and
    every variant of both into one file. The year guard then made the damage
    quiet rather than loud: 1851 from historical would meet 1851 from
    piControl, be recognised as "already counted" and dropped with a warning.

    So the path carries the DRS identity, which is exactly what distinguishes
    one climatology from another::

        <state_dir>/<source_id>/<experiment_id>/<variant_label>/
            <compound_name>_<grid_label>.accumulator.nc

    Missing identity is an error rather than a fallback. A rule that cannot say
    which experiment it belongs to must not be allowed to pool its years with
    somebody else's.
    """
    parts = []
    for attr in ("source_id", "experiment_id", "variant_label"):
        value = rule.get(attr)
        if not value:
            raise ValueError(
                f"accumulate_monthly_climatology: rule has no {attr!r}. The accumulator "
                "outlives the run and must be kept apart per experiment and variant, so "
                "there is no safe default here."
            )
        parts.append(str(value).replace("/", "_"))

    compound = str(rule.get("compound_name") or rule.model_variable).replace("/", "_")
    grid_label = rule.get("grid_label")
    name = f"{compound}_{grid_label}.accumulator.nc" if grid_label else f"{compound}.accumulator.nc"
    return pathlib.Path(state_dir).joinpath(*parts) / name


@contextlib.contextmanager
def _climatology_lock(state_path):
    """Serialise the read-modify-write on one accumulator.

    Writing is atomic already, but the update is not: two shards for different
    years both read the old state, both add their own year, and whichever
    writes last silently drops the other. Sharding by tier makes that unlikely
    within one run and quite likely across two runs of neighbouring years.

    Best effort. If the filesystem will not take the lock the update still
    happens, because refusing to accumulate is worse than a small race.
    """
    lock_path = state_path.with_suffix(".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = None
    try:
        import fcntl

        handle = open(lock_path, "w")
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
    except Exception as exc:
        logger.warning(f"climatology: no lock on {lock_path.name} ({exc}); concurrent years could race")
        if handle is not None:
            handle.close()
            handle = None
    try:
        yield
    finally:
        if handle is not None:
            try:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            finally:
                handle.close()


def _fold_year_into_accumulator(state_path, monthly, year):
    """Add one year's twelve monthly means to the accumulator on disk.

    Call under :func:`_climatology_lock`. Returns the new state.
    """
    if state_path.exists():
        with xr.open_dataset(state_path) as previous:
            state = previous.load()
        seen = [int(y) for y in np.atleast_1d(state["years"].values)]
        if year in seen:
            logger.warning(f"climatology: year {year} is already in {state_path.name}, not counting it twice")
        else:
            state["total"] = state["total"] + monthly
            state = state.assign(years=("year", np.array(sorted(seen + [year]), dtype="int32")))
            logger.info(f"climatology: added {year}, now {len(seen) + 1} years")
    else:
        state = xr.Dataset({"total": monthly})
        state = state.assign(years=("year", np.array([year], dtype="int32")))
        logger.info(f"climatology: started accumulator at {state_path} with {year}")

    tmp = state_path.with_suffix(".tmp.nc")
    state.to_netcdf(tmp)
    tmp.replace(state_path)  # atomic, so a killed shard cannot leave a half-written accumulator

    return state


def accumulate_monthly_climatology(data, rule):
    """Monthly climatology that grows with every run instead of being rebuilt.

    ``tclm`` means what the CV says it means: "each set of time bounds
    represents a month and the twelve values show the month-by-month variation
    (derived by averaging over a number of years)", with cell_methods
    ``time: mean within years time: mean over years``. cli114 wrote the twelve
    monthly means of a single year under that label, which is a monthly mean
    with a climatology sticker on it.

    Rebuilding from all years on each run is not an option here. The source is
    ``atmos_day_ml_pfull_*.nc`` at 27 GB per year with 194 years on disk, so a
    full rebuild is some 5 TB of reads and grows with the run.

    Instead a running accumulator is kept outside the per-run output tree: the
    sum over years and the count of years contributing, per month. Each run adds
    only its own year, which the pipeline has loaded anyway, and the climatology
    is the quotient. The years already folded in are recorded with it, so a year
    cmorized twice (after a failed shard, say) is not counted twice.

    Rule attributes:
      - ``climatology_state_dir``: where the accumulator lives, must be outside
        the per-run scratch directory. Falls back to
        ``$PYCMOR_CLIMATOLOGY_STATE_DIR`` (set by a campaign), then the
        default above.
    """
    window = rule.get("climatology_window")
    if window is not None:
        first, last = map(int, window)
        da = data if isinstance(data, xr.DataArray) else data[rule.model_variable]
        observed = sorted(set(map(int, da.time.dt.year.values)))
        if observed != list(range(first, last + 1)):
            raise ValueError("Climatology requires every year in its frozen window")
        monthly = []
        for year in observed:
            one = da.where(da.time.dt.year == year, drop=True)
            if set(map(int, one.time.dt.month.values)) != set(range(1, 13)):
                raise ValueError("Climatology requires all twelve months in every year")
            # Native Dask reductions avoid a per-process Numba/JIT thread pool
            # on sites with strict login/compute process limits.
            with xr.set_options(use_flox=False):
                monthly.append(one.groupby("time.month").mean("time", keep_attrs=True))
        result = xr.concat(monthly, dim="climatology_year").mean("climatology_year", keep_attrs=True)
        result = result.rename(month="time").assign_coords(
            time=("time", [np.datetime64(f"{first:04d}-{m:02d}-01") for m in range(1, 13)])
        )
        result.name = rule.model_variable
        result.attrs = dict(da.attrs)
        rule.climatology_years = (first, last)
        return result

    state_dir = pathlib.Path(
        rule.get("climatology_state_dir")
        or _os.environ.get("PYCMOR_CLIMATOLOGY_STATE_DIR")
        or _CLIMATOLOGY_STATE_DEFAULT
    )
    state_path = _climatology_state_path(rule, state_dir)
    state_path.parent.mkdir(parents=True, exist_ok=True)

    da = data if isinstance(data, xr.DataArray) else data[rule.model_variable]
    if "time" not in da.dims:
        raise ValueError(f"accumulate_monthly_climatology: no time dimension in {list(da.dims)}")

    years = np.unique(da["time"].dt.year.values)
    if years.size != 1:
        raise ValueError(
            f"accumulate_monthly_climatology: expected a single year per run, got {years.tolist()}. "
            "The accumulator counts whole years; feeding it several at once would need a different guard."
        )
    year = int(years[0])

    # This year's twelve monthly means. That is the "mean within years" half.
    monthly = da.groupby("time.month").mean("time", keep_attrs=True)
    if monthly.sizes.get("month") != 12:
        raise ValueError(
            f"accumulate_monthly_climatology: year {year} has only "
            f"{monthly.sizes.get('month')} months, refusing to fold a partial year in"
        )

    with _climatology_lock(state_path):
        state = _fold_year_into_accumulator(state_path, monthly, year)

    counted = [int(y) for y in np.atleast_1d(state["years"].values)]
    result = state["total"] / len(counted)
    result.attrs = dict(da.attrs)
    result.name = rule.model_variable

    # CF §7.4: the coordinate carries ``climatology``, not ``bounds``, and each
    # cell spans from the start of that month in the first year to the end of it
    # in the last. Those bounds cannot be attached here, because xarray refuses
    # a coordinate whose ``bnds`` dimension the array does not have, and unlike
    # the pdepth case they are not a fixed property of the axis: they move with
    # every year folded in. Only the two years travel, on the rule, as they do
    # for decadal_gate: attributes of the time coordinate did not reach the write.
    # files.py builds the twelve pairs, the time stamps and the file name from them.
    first, last = min(counted), max(counted)
    rule.climatology_years = (first, last)
    months = [int(m) for m in result["month"].values]
    result = result.rename({"month": "time"})
    result = result.assign_coords(time=("time", np.array([np.datetime64(f"{first:04d}-{m:02d}-01") for m in months])))
    result["time"].attrs = {
        "standard_name": "time",
        "long_name": "Monthly Climatology",
        "axis": "T",
    }
    logger.info(f"climatology: {len(counted)} years, {first}-{last}, months {months[0]}..{months[-1]}")
    return result


def vertical_integrate(
    data: xr.DataArray,
    rule,
    thickness_var: Optional[str] = None,
    vertical_dim: Optional[str] = None,
    update_attrs: bool = True,
) -> xr.DataArray:
    """
    Vertically integrate a 3D field over depth/pressure.

    General-purpose vertical integration for any 3D ocean/atmosphere variable.
    Computes weighted sum over vertical dimension using layer thickness.

    Parameters
    ----------
    data : xr.DataArray
        3D field to integrate (e.g., lon, lat, depth, time)
    rule : Rule
        Rule object containing processing parameters. Can specify:
        - thickness_var: Name of thickness coordinate/variable
        - vertical_dim: Name of vertical dimension to integrate over
        - integration_attrs: Dict of attributes to set on result
    vertical_dim : str, optional
        Name of vertical dimension. If None, auto-detect from common names.
    thickness_var : str, optional
        Name of thickness variable/coordinate. If None, auto-detect.
    update_attrs : bool, default True
        Whether to update attributes with integration metadata

    Returns
    -------
    xr.DataArray
        Vertically integrated field (2D or 3D if time dimension exists)

    Notes
    -----
    Auto-detects vertical dimension from common names:
    - Ocean: 'depth', 'lev', 'nz1', 'nod3D_below_nod2D', 'nz'
    - Atmosphere: 'plev', 'level', 'height'

    Thickness detection priority:
    1. User-specified thickness_var
    2. Rule-specified thickness coordinate
    3. Dimension bounds (e.g., depth_bnds)
    4. Standard thickness variables (thkcello, dz, etc.)
    5. Coordinate differences (fallback)
    """
    # Get parameters from rule if available
    thickness_var = thickness_var or rule.get("thickness_var", None)
    vertical_dim = vertical_dim or rule.get("vertical_dim", None)
    integration_attrs = rule.get("integration_attrs", {})

    # Identify the vertical dimension
    if vertical_dim is None:
        common_vertical_dims = [
            "depth",
            "lev",
            "plev",
            "level",
            "height",
            "nz1",
            "nod3D_below_nod2D",
            "nz",
            "pressure",
        ]
        for dim in common_vertical_dims:
            if dim in data.dims:
                vertical_dim = dim
                logger.info(f"Auto-detected vertical dimension: {vertical_dim}")
                break

    if vertical_dim is None or vertical_dim not in data.dims:
        raise ValueError(
            f"Could not identify vertical dimension. "
            f"Available dims: {list(data.dims)}. "
            f"Specify 'vertical_dim' in rule or function argument."
        )

    # Get layer thickness
    thickness = None

    # Priority 1: User-specified thickness variable
    if thickness_var:
        if thickness_var in data.coords:
            thickness = data.coords[thickness_var]
            logger.info(f"Using thickness from coordinate: {thickness_var}")
        elif thickness_var in data.attrs:
            logger.warning(f"Thickness variable {thickness_var} in attrs but not coords")

    # Priority 2: Bounds-based thickness
    if thickness is None:
        for bounds_suffix in ["_bnds", "_bounds"]:
            bounds_name = f"{vertical_dim}{bounds_suffix}"
            if bounds_name in data.coords:
                bounds = data.coords[bounds_name]
                thickness = abs(bounds[..., 1] - bounds[..., 0])
                logger.info(f"Computing thickness from bounds: {bounds_name}")
                break

    # Priority 3: Standard thickness variables
    if thickness is None:
        thickness_candidates = ["thkcello", "dz", "thickness", "layer_thickness"]
        for var in thickness_candidates:
            if var in data.coords:
                thickness = data.coords[var]
                logger.info(f"Using standard thickness variable: {var}")
                break

    # Priority 4: Coordinate differences (fallback)
    if thickness is None:
        import numpy as np

        logger.warning(
            f"No thickness information found for {vertical_dim}. "
            f"Computing from coordinate differences (may be inaccurate for irregular grids)."
        )
        coord_vals = data.coords[vertical_dim].values
        diffs = np.abs(np.diff(coord_vals))
        # Pad last element to match original dimension size
        thickness_vals = np.append(diffs, diffs[-1])
        thickness = xr.DataArray(thickness_vals, dims=[vertical_dim])

    # Perform vertical integration: (data * thickness) summed over vertical dimension
    integrated = (data * thickness).sum(dim=vertical_dim, keep_attrs=True)

    # Preserve the variable name
    integrated.name = data.name

    # Update attributes
    if update_attrs:
        # Preserve original attributes
        for key, value in data.attrs.items():
            if key not in ["long_name", "standard_name", "units", "cell_methods"]:
                integrated.attrs[key] = value

        # Add/update integration-specific attributes
        integrated.attrs["cell_methods"] = (
            f"{vertical_dim}: sum " + data.attrs.get("cell_methods", "").replace(f"{vertical_dim}: mean", "").strip()
        )

        # Update units: multiply input units by thickness units (default m).
        # Without this, downstream ``handle_unit_conversion`` sees the unchanged
        # input units (e.g. "W m-2") and fails dimensional checks against the
        # CMIP target (e.g. "W m-1") with a DimensionalityError.
        #
        # Pint cannot parse CF/UDUNITS-style "W m-2" directly (treats "-2" as
        # subtraction); normalise to "W*m**-2" first via _udunits_to_pint.
        input_units = data.attrs.get("units")
        if input_units:
            try:
                ureg = pint.UnitRegistry()
                thickness_units = (thickness.attrs.get("units") if hasattr(thickness, "attrs") else None) or "m"
                new_units = ureg.parse_expression(_udunits_to_pint(input_units)) * ureg.parse_expression(
                    _udunits_to_pint(thickness_units)
                )
                integrated.attrs["units"] = f"{new_units.units:~}"
            except Exception as exc:
                logger.warning(
                    f"vertical_integrate: could not derive output units from "
                    f"{input_units!r} * thickness; leaving units attr unset ({exc})"
                )

        # Apply custom attributes from rule if provided
        for key, value in integration_attrs.items():
            integrated.attrs[key] = value

        # Add processing note if not present
        if "processing_note" not in integrated.attrs:
            integrated.attrs["processing_note"] = f"Vertically integrated over {vertical_dim} dimension"

    return integrated


# ============================================================
# Volume cell steps (volcello)
# ============================================================


def _depth_dependent_node_area(rule, nlev):
    """Model area of each layer at each node, ``nod_area(nz, nod2)`` from ``fesom.mesh.diag.nc``.

    FESOM's own volume is ``sum(areasvol(k, n) * hnode(k, n))`` (gen_modules_cmor_diag.F90).
    ``areasvol`` shrinks with depth along the coast and is zero above an ice-shelf cavity
    ceiling, so the static surface ``cell_area`` overstates the CORE3 ocean volume by about
    4.7%. The diag file stores one row per interface (48 on CORE3); row k is the area of
    layer k, so the first ``nlev`` rows are used. Rules opt in with ``volume_area_file``;
    without it the cell-area recipe applies, so HR output does not change.
    """
    with xr.open_dataset(rule.get("volume_area_file")) as diag:
        area = diag[rule.get("volume_area_variable", "nod_area")].load()
    level_dim, node_dim = area.dims
    if area.sizes[level_dim] < nlev:
        raise ValueError(f"nod_area has {area.sizes[level_dim]} levels, fewer than the {nlev} model layers")
    area = area.isel({level_dim: slice(0, nlev)}).fillna(0.0)
    return xr.DataArray(area.values, dims=("lev", "ncells"))


def compute_volcello_fx(data, rule):
    """
    Compute static ocean grid-cell volume from mesh geometry.

    volcello = cell_area * layer_thickness

    Input (data) is loaded from the grid/mesh file (via load_gridfile step).
    Expects the mesh Dataset to contain cell_area (or cluster_area)
    and depth_bnds for layer thickness computation.

    Rule attributes:
      - (none required beyond grid_file already used by load_gridfile)
      - volume_area_file: optional fesom.mesh.diag.nc; uses the model's
        depth-dependent nod_area instead of cell_area
    """
    if "cell_area" in data:
        cell_area = data["cell_area"]
    elif "cluster_area" in data:
        cell_area = data["cluster_area"]
    else:
        raise ValueError("Mesh must contain 'cell_area' or 'cluster_area'")

    # The vertical axis used to be emitted as "nz1", which is a FESOM
    # internal name, not a CMIP one: cli112 shipped volcello_fx as
    # volcello(ncells, nz1) with no level coordinate at all, while the
    # monthly and decadal volcello files carry (time, nod2, lev). Build
    # the same geometry as thkcello/masscello so all three fx variables
    # agree with their time-varying siblings, then multiply by cell area.
    depth, thickness = _mesh_vertical_geometry(data)
    result = _profile_over_cells(
        thickness,
        data,
        {"units": "m3", "standard_name": "ocean_volume", "long_name": "Ocean Grid-Cell Volume"},
        rule.model_variable,
        rule,
    )
    if rule.get("volume_area_file"):
        area = _depth_dependent_node_area(rule, thickness.size)
        result = result * area
        result = result.where(area > 0)
    else:
        result = result * np.asarray(cell_area.values, dtype=np.float32)[None, :]
    result.attrs = {"units": "m3", "standard_name": "ocean_volume", "long_name": "Ocean Grid-Cell Volume"}
    result.name = rule.model_variable
    return _attach_level_coord(result, depth)


def compute_volcello_time(data, rule):
    """
    Compute time-varying ocean grid-cell volume from layer thickness.

    volcello = hnode * cell_area

    Input (data) is hnode (time-varying layer thickness per node per level).
    cell_area is loaded from the mesh file.

    Rule attributes:
      - grid_file: path to mesh file (for cell_area)
      - volume_area_file: optional fesom.mesh.diag.nc; uses the model's
        depth-dependent nod_area instead (see _depth_dependent_node_area)
    """
    if rule.get("volume_area_file"):
        node_dim = next(d for d in ("nod2", "ncells") if d in data.dims)
        level_dim = next(d for d in ("nz1", "nz", "lev") if d in data.dims)
        area = _depth_dependent_node_area(rule, data.sizes[level_dim])
        area = xr.DataArray(area.values, dims=(level_dim, node_dim))
        result = (data * area).where(area > 0)
        result.attrs = data.attrs.copy()
        result.attrs.update(units="m3", standard_name="ocean_volume", long_name="Ocean Grid-Cell Volume")
        result.name = data.name
        return result

    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError("Rule must specify 'grid_file' for compute_volcello_time")

    mesh = xr.open_dataset(grid_file)
    if "cell_area" in mesh:
        cell_area = mesh["cell_area"]
    elif "cluster_area" in mesh:
        cell_area = mesh["cluster_area"]
    else:
        mesh.close()
        raise ValueError("Mesh must contain 'cell_area' or 'cluster_area'")
    mesh.close()

    node_dim = "nod2" if "nod2" in data.dims else ("ncells" if "ncells" in data.dims else data.dims[-1])
    if cell_area.ndim == 1 and cell_area.dims[0] != node_dim:
        cell_area = cell_area.rename({cell_area.dims[0]: node_dim})

    result = data * cell_area
    result.attrs = data.attrs.copy()
    result.attrs["units"] = "m3"
    result.attrs["standard_name"] = "ocean_volume"
    result.attrs["long_name"] = "Ocean Grid-Cell Volume"
    result.name = data.name
    return result


# ============================================================
# Ice-shelf cavity steps (CORE3 with use_cavity)
# ============================================================


def _ice_shelf_cavity_nodes(rule):
    """Boolean ice-shelf cavity mask per node from the mesh's ``cav_nod_mask``.

    The CORE3 ``mesh.nc`` long_name says 1 is "ocean topped by atmosphere", but
    the 10047 nodes with value 1 are exactly those with ``cav_nod_lev > 0`` and
    lie between 64.5S and 85.4S, so 1 marks the cavity. ``cavity_mask_value``
    selects the value (default 1); the latitude and ``cav_nod_lev`` checks
    below refuse a mesh where the chosen value does not mark cavities.
    """
    with xr.open_dataset(rule.get("grid_file")) as mesh:
        mask = np.asarray(mesh["cav_nod_mask"].values, dtype=float)
        lat = np.asarray(mesh["lat"].values, dtype=float)
        level = np.asarray(mesh["cav_nod_lev"].values, dtype=float) if "cav_nod_lev" in mesh else None
    cavity = mask == float(rule.get("cavity_mask_value", 1))
    if not cavity.any() or lat[cavity].max() > -60.0:
        raise ValueError("cav_nod_mask: selected value does not mark Antarctic ice-shelf cavities")
    if level is not None and not np.array_equal(cavity, np.nan_to_num(level) > 0):
        raise ValueError("cav_nod_mask disagrees with cav_nod_lev")
    return cavity


def compute_ice_shelf_area_percent(data, rule):
    """Floating ice-shelf area percentage (sftflf) on the ocean mesh nodes.

    100 on ice-shelf cavity nodes, 0 elsewhere. The cavity geometry is fixed,
    so a time-dependent input only supplies the time axis to broadcast onto.
    """
    cavity = _ice_shelf_cavity_nodes(rule)
    attrs = {"units": "%", "standard_name": "floating_ice_shelf_area_fraction"}
    if isinstance(data, xr.Dataset) and "time" not in data.dims:
        result = data["cav_nod_mask"].copy(data=np.where(cavity, 100.0, 0.0))
        result.attrs = attrs
        result.name = rule.model_variable
        return result
    template = data if isinstance(data, xr.DataArray) else data[rule.model_variable]
    node_dim = next(d for d in template.dims if d != "time")
    result = xr.zeros_like(template, dtype=float) + xr.DataArray(np.where(cavity, 100.0, 0.0), dims=(node_dim,))
    result.attrs = attrs
    result.name = template.name
    return result


def keep_ice_shelf_cavity_nodes(data, rule):
    """Keep ``data`` on ice-shelf cavity nodes and set it to 0 everywhere else.

    Under a cavity FESOM's water_flux is the basal-melt flux of
    cavity_heat_water_fluxes_3eq (cavity_param.F90:308); the global freshwater
    balancing is not added there (ice_oce_coupling.F90:600-604).
    """
    cavity = xr.DataArray(_ice_shelf_cavity_nodes(rule), dims=(next(d for d in data.dims if d != "time"),))
    result = data.where(cavity, 0.0)
    result.attrs = data.attrs.copy()
    result.name = data.name
    return result


def _bilinear_periodic(field, node_lon, node_lat):
    """Bilinear interpolation of a regular lat/lon field to points, periodic in longitude.

    Latitudes beyond the outermost grid rows take the row value.
    """
    from scipy.interpolate import RegularGridInterpolator

    lat_name = next(n for n in ("lat", "latitude") if n in field.dims)
    lon_name = next(n for n in ("lon", "longitude") if n in field.dims)
    field = field.transpose(lat_name, lon_name).sortby(lat_name)
    lat = np.asarray(field[lat_name].values, dtype=float)
    lon = np.asarray(field[lon_name].values, dtype=float) % 360.0
    order = np.argsort(lon)
    lon, values = lon[order], np.asarray(field.values, dtype=float)[:, order]
    lon = np.concatenate([[lon[-1] - 360.0], lon, [lon[0] + 360.0]])
    values = np.concatenate([values[:, -1:], values, values[:, :1]], axis=1)
    interp = RegularGridInterpolator((lat, lon), values, method="linear")
    return interp(np.column_stack([np.clip(node_lat, lat[0], lat[-1]), node_lon % 360.0]))


def compute_overburden_pressure(data, rule):
    """Pressure of everything above the liquid ocean, per node and month (Pa).

        p_over = p_atm + g * (rhoice * m_ice + rhosno * m_snow) + p_shelf

    - p_atm: OpenIFS mean sea-level pressure, the monthly mean on the remapped
      regular grid (``atm_pressure_path`` / ``atm_pressure_pattern``,
      atm_remapped_1m_msl), interpolated bilinearly onto the nodes with a
      periodic longitude. The ocean surface is at sea level, so over open
      water msl equals the surface pressure ``sp``; ``sp`` mapped from TCo95
      by nearest neighbour picks land cells at coastal nodes (777 hPa off
      Greenland) and is not used. Over ice shelves the shelf-top elevation
      (tens of metres, a few hPa) is neglected.
    - sea ice and snow: ``m_ice`` / ``m_snow`` are heights per grid-cell area
      (io_meandata.F90), so their load is g*rho*m with the model densities
      rhoice = 910 and rhosno = 290 (MOD_ICE.F90:61-62). With
      use_floatice=.false. FESOM does not apply this load itself.
    - ice shelves: under a cavity the ceiling carries the floating shelf. FESOM
      sets its pressure boundary there by filling the cavity with water of the
      ice-base density (oce_ale_pressure_bv.F90:194-240); here that load is
      density_0 * g * ceiling depth (density_0 = 1030, ``reference_density``).

    All terms are linear, so monthly means of the inputs give the monthly mean.
    ``overburden_mode``: ``surface`` returns p_over (pso; ``data`` only supplies
    the monthly axis), ``bottom`` adds p_over to ``data`` (native pbo, which
    holds the water column and the linfs SSH term only).
    """
    g = float(rule.get("gravity", 9.81))
    rho_ice = float(rule.get("rho_ice", 910.0))
    rho_snow = float(rule.get("rho_snow", 290.0))
    rho_0 = float(rule.get("reference_density", 1030.0))
    node_dim = next(d for d in data.dims if d != "time")

    def monthly(path_key, pattern_key, variable_key):
        field = _load_secondary_mf(rule, path_key, pattern_key, variable_key)
        return _mean_on_time_axis_of(field, data)

    def on_nodes(field):
        return field.drop_vars([c for c in field.coords if c not in field.dims], errors="ignore").rename(
            {d: node_dim for d in field.dims if d != "time"}
        )

    with xr.open_dataset(rule.get("grid_file")) as mesh:
        node_lon = np.asarray(mesh["lon"].values, dtype=float)
        node_lat = np.asarray(mesh["lat"].values, dtype=float)
    msl = monthly("atm_pressure_path", "atm_pressure_pattern", "atm_pressure_variable")
    sp = xr.DataArray(
        [_bilinear_periodic(msl.isel(time=t), node_lon, node_lat) for t in range(msl.sizes["time"])],
        dims=("time", node_dim),
        coords={"time": data["time"].values},
    )
    # FESOM writes no sea ice or snow under ice shelves (NaN there): no load.
    load = g * (rho_ice * on_nodes(monthly("mice_path", "mice_pattern", "mice_variable")).fillna(0.0)
                + rho_snow * on_nodes(monthly("msnow_path", "msnow_pattern", "msnow_variable")).fillna(0.0))
    with xr.open_dataset(rule.get("grid_file")) as mesh:
        bounds = np.asarray(mesh["depth_bnds"].values, dtype=float)
        level = np.nan_to_num(np.asarray(mesh["cav_nod_lev"].values, dtype=float)).astype(int)
    shelf = xr.DataArray(rho_0 * g * np.where(level > 0, bounds[level], 0.0), dims=(node_dim,))
    over = on_nodes(sp) + load + shelf
    mode = rule.get("overburden_mode")
    if mode == "surface":
        result = over
    elif mode == "bottom":
        result = data + over
    else:
        raise ValueError(f"overburden_mode must be surface or bottom, not {mode!r}")
    result = result.transpose(*data.dims)
    result.attrs = dict(data.attrs, units="Pa")
    result.attrs["processing_note"] = (
        f"{'native pbo + ' if mode == 'bottom' else ''}OpenIFS msl (bilinear) + g*({rho_ice:g}*m_ice + "
        f"{rho_snow:g}*m_snow) + ice-shelf load {rho_0:g}*g*ceiling depth under cavities"
    )
    result.name = data.name
    return result

# ============================================================
# Atmosphere derived-variable steps
# These compute CMOR variables that require combining two or
# more IFS output fields (e.g. wind speed from u/v components,
# humidity from dewpoint + temperature/pressure).
#
# Secondary inputs are loaded via glob patterns specified in
# rule attributes, using xr.open_mfdataset for multi-file
# (yearly split) atmosphere output.
# ============================================================


_TIME_DIM_ALIASES = ("time", "time_counter", "time_centered", "valid_time", "t")


def _find_time_dim(da):
    """Return the first conventional time-dim name present on ``da`` (or None)."""
    return next((n for n in _TIME_DIM_ALIASES if n in da.dims), None)


def _udunits_to_pint(u):
    """Translate CF/UDUNITS-style unit strings to pint-friendly form.

    Pint 0.24 parses ``W m-2`` as ``W * m - 2`` (binary subtraction),
    raising DimensionalityError on the integer literal. Convert each
    ``<letter><signed-int>`` token to ``<letter>**<signed-int>`` and turn
    spaces into multiplication so pint sees ``W*m**-2``.
    """
    return _re.sub(r"([a-zA-Z])(-?\d+)", r"\1**\2", u).replace(" ", "*")


def _align_time_to(primary, secondary):
    """Force ``secondary``'s time coord to match ``primary``'s.

    OIFS XIOS streams label hourly fields by ``online_operation``: instantaneous
    (``_pt_*``) at the top of the hour, hourly-mean (``_sfc_*``) at the mid-hour
    point. Same 8760 samples, different labels — xarray's coord-value-based
    broadcast then sees an empty intersection and downstream steps error
    (``__resample_dim__ must not be empty``). Drop secondary's time coord and
    rebind to primary's so broadcasting matches by index when the cardinalities
    agree.

    Tolerates a 1-2 stamp trailing-end mismatch (the typical
    boundary-spill case where pycmor's data-level year filter trimmed
    the primary's last stamp but not the secondary's, because their
    label conventions differ — e.g. ``_pt_`` top-of-hour vs ``_sfc_``
    mid-hour). Truncates the secondary's trailing stamps to match.
    Larger mismatches are recipe-level cadence problems and return
    unchanged.
    """
    p = _find_time_dim(primary)
    s = _find_time_dim(secondary)
    if p is None or s is None:
        return secondary
    np_, ns = primary.sizes.get(p), secondary.sizes.get(s)
    if np_ != ns:
        if 0 < (ns - np_) <= 2:
            secondary = secondary.isel({s: slice(0, np_)})
        else:
            return secondary
    if s != p:
        secondary = secondary.rename({s: p})
    return secondary.assign_coords({p: primary[p].values})


def _resample_to_match(primary, secondary):
    """Down-sample ``secondary`` to ``primary``'s time cadence, then align.

    Used by compute steps that combine FESOM streams of different cadences
    (e.g. monthly fw_ice × daily sss for sfdsi, or daily uice × monthly m_ice
    for sidmasstran). When ``primary`` is monthly (12) and ``secondary`` is
    daily/hourly (365/8760), averages secondary down to monthly. After the
    cadence is matched, runs ``_align_time_to`` so the resulting coord
    values match primary exactly (avoiding xarray's intersection-on-coord
    alignment that otherwise leaves a sparse 7-of-12 timestamp result).

    No-op if cardinalities already match — ``_align_time_to`` will then
    just rebind labels. If primary is finer than secondary, returns
    secondary unchanged (caller must opt into upsampling explicitly).
    """
    p = _find_time_dim(primary)
    s = _find_time_dim(secondary)
    if p is None or s is None:
        return secondary
    np_, ns = primary.sizes.get(p), secondary.sizes.get(s)
    if np_ == ns:
        return _align_time_to(primary, secondary)
    if np_ < ns:
        secondary = secondary.resample({s: "MS"}).mean()
        return _align_time_to(primary, secondary)
    return secondary


def _resolve_year(rule):
    """Return the cmorize year as int, or None if unresolvable.

    Preference order:
      1. ``rule.year`` (legacy / explicit attribute, set by the old
         repoint_hr_year.py flow or by manual yaml override).
      2. ``rule.year_start`` when ``year_start == year_end`` (CLI
         single-year case post commit 8046000).
      3. None (multi-year chunked dispatch — caller handles by
         iterating per chunk year).

    Single source of truth so the two consumers (``select_year``,
    ``broadcast_forcing_year_to_monthly``) cannot drift apart on the
    fallback semantics.
    """
    if not hasattr(rule, "get"):
        return None
    y = rule.get("year")
    if y is not None:
        return int(y)
    ys, ye = rule.get("year_start"), rule.get("year_end")
    if ys is not None and ys == ye:
        return int(ys)
    return None


import functools as _functools


@_functools.lru_cache(maxsize=16)
def _load_secondary_mf_cached(path, pattern, variable_name, year_start, year_end, skip_filter, time_dimname):
    """Inner cache for ``_load_secondary_mf``. Keyed on the resolved
    lookup tuple (not on the rule object, which isn't hashable). The
    returned DataArray must not be mutated by callers — wrap it with
    ``.copy(deep=False)`` before handing to downstream steps.

    LRU eviction is automatic at ``maxsize`` entries; evicted entries
    drop their DataArray reference and Python GC closes the underlying
    file when the last reference goes away. The expected working-set
    size per cmor flow is well under 16 (a tier typically has 1-3
    distinct secondary inputs shared across many rules).

    Thread safety: CPython's ``lru_cache`` uses RLock; concurrent
    cache-miss callers for the same key serialise — only one
    ``open_mfdataset`` call per key.

    See ``FORENSIC_lrcs_seaice_failure.md`` §"Fix #2" for the
    motivation (a_ice was being loaded 7× per cli16 batch).
    """
    regex = _re.compile(pattern)
    files = sorted(_os.path.join(path, f) for f in _os.listdir(path) if regex.fullmatch(f))
    if not files:
        raise FileNotFoundError(f"No files matching regex {pattern!r} in {path}")
    if year_start is not None and year_end is not None and not skip_filter:
        from pycmor.core.gather_inputs import filter_files_by_year_range

        files = filter_files_by_year_range(files, year_start, year_end)
        if not files:
            raise FileNotFoundError(
                f"No files matching {pattern!r} in {path} fall within " f"year range {year_start}–{year_end}"
            )
    ds = xr.open_mfdataset(files, use_cftime=True)
    # Resolve the time-axis dim name. Explicit rule.time_dimname wins;
    # otherwise auto-detect the XIOS/NEMO ``time_counter`` convention
    # (FESOM, OpenIFS-XIOS files all ship time_counter). Without this
    # auto-detect, secondary inputs would lose their time coord on the
    # drop_vars line below — primary × secondary arithmetic then
    # collapses time to size 0 via broadcasting (cli72 sfcWind 30s-90s
    # ended up with `time: 0` for exactly this reason).
    if not time_dimname or time_dimname not in ds.dims:
        for cand in ("time_counter", "time_centered"):
            if cand in ds.dims and "time" not in ds.dims:
                time_dimname = cand
                break
    if time_dimname and time_dimname in ds.dims and "time" not in ds.dims:
        ds = ds.rename({time_dimname: "time"})
        # Companion bnds variable
        bnds_old = f"{time_dimname}_bounds"
        bnds_new = "time_bounds"
        if bnds_old in ds.variables and bnds_new not in ds.variables:
            ds = ds.rename({bnds_old: bnds_new})
    for _drop_var in ["time_counter", "time_centered", "time_counter_bounds", "time_centered_bounds"]:
        if _drop_var in ds.coords and _drop_var != "time":
            ds = ds.drop_vars(_drop_var, errors="ignore")
    if variable_name and variable_name in ds:
        result = ds[variable_name]
    else:
        _BOUNDS_SUFFIXES = ("_bounds", "_bnds", "_bounds_lat", "_bounds_lon")
        data_vars = [
            v
            for v in ds.data_vars
            if v not in ds.coords
            and not any(str(v).endswith(s) for s in _BOUNDS_SUFFIXES)
            and "axis_nbounds" not in ds[v].dims
            and "nvertex" not in ds[v].dims
        ]
        if not data_vars:
            raise ValueError(f"No data variables found in files matching {pattern!r} in {path}")
        result = ds[data_vars[0]]
    return result


def _load_secondary_mf_clear_cache():
    """Drop all cached secondary inputs. Call between cmor flows to
    release file handles. Within a single flow the cache is
    intentionally kept across rule batches."""
    _load_secondary_mf_cached.cache_clear()


def _load_secondary_mf(rule, path_key, pattern_key, variable_key):
    """Load a secondary input variable from a glob pattern of files.

    Cached at module level keyed on the resolved (path, pattern,
    variable, year-range, skip-filter, time-dim-name) tuple — repeat
    calls within a flow that need the same data return without
    reopening the files. Returns a shallow ``.copy()`` so downstream
    rename/select operations don't mutate the cached array.

    Parameters
    ----------
    rule : Rule
        The pycmor rule object.
    path_key : str
        Rule attribute name for the directory path.
    pattern_key : str
        Rule attribute name for the file glob pattern.
    variable_key : str
        Rule attribute name for the variable name inside the files.

    Returns
    -------
    xr.DataArray
    """
    path = rule.get(path_key)
    pattern = rule.get(pattern_key)
    if path is None or pattern is None:
        raise ValueError(f"Rule must specify '{path_key}' and '{pattern_key}'")
    var_name = rule.get(variable_key)
    # Fall back to the repoint-injected ``year:`` (inherit block) when the
    # CLI ``--year-start/--year-end`` overrides are absent. Secondary
    # ``*_pattern`` regexes stay broad in the yamls by design; without
    # this fallback a bare ``pycmor process`` (no CLI year args, e.g. the
    # run_hr_yaml.sh path) opened every year on disk — cli51-style year
    # mixing across ~50 secondary loads.
    year_start = rule.get("year_start", rule.get("year"))
    year_end = rule.get("year_end", rule.get("year"))
    skip_filter = bool(rule.get("skip_input_year_filter", False))
    time_dimname = rule.get("time_dimname")
    da = _load_secondary_mf_cached(
        path,
        pattern,
        var_name,
        year_start,
        year_end,
        skip_filter,
        time_dimname,
    )
    # Shallow copy so callers can rename / drop / slice without
    # mutating the cache entry. dask graph stays shared with the
    # cached entry — no data copy.
    return da.copy(deep=False)


# Legacy path retained below for any callers still using the un-cached
# semantics; switching them to the new path will be a follow-up cleanup.
def _load_secondary_mf_uncached(rule, path_key, pattern_key, variable_key):
    """Pre-cache implementation of ``_load_secondary_mf``. Kept for
    reference / migration; new code should call ``_load_secondary_mf``.
    """
    path = rule.get(path_key)
    pattern = rule.get(pattern_key)
    if path is None or pattern is None:
        raise ValueError(f"Rule must specify '{path_key}' and '{pattern_key}'")
    regex = _re.compile(pattern)
    files = sorted(_os.path.join(path, f) for f in _os.listdir(path) if regex.fullmatch(f))
    if not files:
        raise FileNotFoundError(f"No files matching regex {pattern!r} in {path}")
    # Same ``year:`` fallback as _load_secondary_mf (see comment there).
    year_start = rule.get("year_start", rule.get("year"))
    year_end = rule.get("year_end", rule.get("year"))
    skip_filter = rule.get("skip_input_year_filter", False)
    if year_start is not None and year_end is not None and not skip_filter:
        from pycmor.core.gather_inputs import filter_files_by_year_range

        files = filter_files_by_year_range(files, year_start, year_end)
        if not files:
            raise FileNotFoundError(
                f"No files matching {pattern!r} in {path} fall within " f"year range {year_start}–{year_end}"
            )
    ds = xr.open_mfdataset(files, use_cftime=True)
    time_dimname = rule.get("time_dimname")
    if not time_dimname or time_dimname not in ds.dims:
        for cand in ("time_counter", "time_centered"):
            if cand in ds.dims and "time" not in ds.dims:
                time_dimname = cand
                break
    if time_dimname and time_dimname in ds.dims and "time" not in ds.dims:
        ds = ds.rename({time_dimname: "time"})
    # Drop residual XIOS time variables that conflict with renamed 'time'
    for _drop_var in ["time_counter", "time_centered", "time_counter_bounds", "time_centered_bounds"]:
        if _drop_var in ds.coords and _drop_var != "time":
            ds = ds.drop_vars(_drop_var, errors="ignore")
    var_name = rule.get(variable_key)
    if var_name and var_name in ds:
        result = ds[var_name]
    else:
        # Filter out bounds/auxiliary variables so the fallback picks the
        # actual scientific field. FESOM files list ``time_bounds`` before
        # the main variable in the netCDF; without this filter the auto-pick
        # returns time_bounds (shape (time, axis_nbounds)) and downstream
        # arithmetic blows up with object-dtype broadcast errors.
        _BOUNDS_SUFFIXES = ("_bounds", "_bnds", "_bounds_lat", "_bounds_lon")
        data_vars = [
            v
            for v in ds.data_vars
            if v not in ds.coords
            and not any(str(v).endswith(s) for s in _BOUNDS_SUFFIXES)
            and "axis_nbounds" not in ds[v].dims
            and "nvertex" not in ds[v].dims
        ]
        if not data_vars:
            raise ValueError(
                f"No primary data variable found in {files[0]} after filtering "
                f"bounds/auxiliary; specify '{variable_key}' on the rule."
            )
        result = ds[data_vars[0]]
    return result


def compute_sfcwind(data, rule):
    """
    Compute near-surface wind speed from U and V components.

    sfcWind = sqrt(10u² + 10v²)

    Primary input (data) is 10u (eastward 10m wind).
    The V component is loaded from rule attributes.

    Rule attributes:
      - second_input_path: directory containing V-component files
      - second_input_pattern: glob pattern for V-component files
      - second_variable: variable name in V files (default: auto-detect)
    """
    v10 = _load_secondary_mf(rule, "second_input_path", "second_input_pattern", "second_variable")
    result = np.sqrt(data**2 + v10**2)
    result.attrs = {
        "units": "m s-1",
        "standard_name": "wind_speed",
        "long_name": "Near-Surface Wind Speed",
    }
    result.name = rule.model_variable
    return result


def _e_sat_cmip(T_K):
    """CMIP7-compliant saturation vapour pressure [Pa] as a function of T [K].

    Convention: over water for T >= 273.15 K, over ice for T < 273.15 K
    (CF/CMIP standard). Alduchov & Eskridge (1996) Magnus-form coefficients.
      water:  e_sat = 611.2 * exp(17.625 * Tc / (Tc + 243.04))
      ice:    e_sat = 611.2 * exp(22.587 * Tc / (Tc + 273.86))
    """
    Tc = T_K - 273.15
    e_water = 611.2 * np.exp(17.625 * Tc / (Tc + 243.04))
    e_ice = 611.2 * np.exp(22.587 * Tc / (Tc + 273.86))
    return xr.where(T_K >= 273.15, e_water, e_ice)


def compute_hurs(data, rule):
    """
    Compute near-surface relative humidity from temperature and dewpoint.

    Uses CMIP7 phase-dependent saturation vapour pressure: over water for
    T >= 0°C, over ice for T < 0°C. OpenIFS dewpoint is defined over water,
    so its vapour pressure uses water saturation at all dewpoint temperatures.

    Primary input (data) is 2t (2m temperature, K).
    Dewpoint is loaded from rule attributes.

    Rule attributes:
      - second_input_path: directory containing dewpoint files
      - second_input_pattern: glob pattern for dewpoint files
      - second_variable: variable name in dewpoint files
    """
    td_K = _load_secondary_mf(rule, "second_input_path", "second_input_pattern", "second_variable")

    # Phase reference follows ambient T (not Td) per CMIP/CF convention.
    # OpenIFS PD2 is a dew point with respect to liquid water, including
    # subfreezing values; it is not a frost point. Only the denominator
    # follows the ambient-temperature phase convention.
    td_C = td_K - 273.15
    e = 611.2 * np.exp(17.625 * td_C / (td_C + 243.04))
    e_sat = _e_sat_cmip(data)
    result = 100.0 * e / e_sat
    # Preserve physically possible supersaturation with respect to ice.

    result.attrs = {
        "units": "%",
        "standard_name": "relative_humidity",
        "long_name": "Near-Surface Relative Humidity",
    }
    result.name = rule.model_variable
    return result


def compute_hur_plev(data, rule):
    """Compute CMIP7-compliant relative humidity on pressure levels.

    Uses ta (primary) + hus (secondary); pressure is taken from the
    `plev` coordinate of the input (pfull == plev on pressure levels).
    Saturation vapour pressure follows the CMIP7 convention: over water
    for T >= 0°C, over ice below (see `_e_sat_cmip`). This replaces the
    IFS FullPos `r` field, which uses a mixed-phase QSAT interpolation
    that is not CMIP7-compliant.
    """
    hus = _load_secondary_mf(rule, "second_input_path", "second_input_pattern", "second_variable")
    # pfull from the pressure-level coord; broadcast over (time,lat,lon)
    plev_name = next(
        (
            n
            for n in ("plev", "plev19", "plev39", "plev7h", "plev8", "pressure_levels", "pressure", "lev")
            if n in data.coords
        ),
        None,
    )
    if plev_name is None:
        raise ValueError(f"compute_hur_plev: no plev-like coord on ta (coords={list(data.coords)})")
    pfull = data[plev_name]

    e_sat = _e_sat_cmip(data)
    e = hus * pfull / (0.622 + 0.378 * hus)
    result = 100.0 * e / e_sat
    result = result.clip(0, 100)

    result.attrs = {
        "units": "%",
        "standard_name": "relative_humidity",
        "long_name": "Relative Humidity",
    }
    result.name = rule.model_variable
    return result


def compute_hur_ml(data, rule):
    """
    Compute relative humidity on model levels from ta, hus, pfull.

    OpenIFS on native model levels does not fill the `r` field (FullPos only
    emits `r` on pressure levels). We reconstruct RH with CMIP7 phase-dependent
    saturation vapour pressure (over water for T >= 0°C, over ice below).

      e      = q * p / (0.622 + 0.378 * q)      [Pa]
      e_sat  = phase-dependent Magnus (see _e_sat_cmip)
      RH     = 100 * e / e_sat

    Primary input (data) is ta (air temperature on model levels, K).
    Specific humidity and pressure are loaded from rule attributes.
    """
    hus = _load_secondary_mf(rule, "second_input_path", "second_input_pattern", "second_variable")
    pfull = _load_secondary_mf(rule, "third_input_path", "third_input_pattern", "third_variable")

    e_sat = _e_sat_cmip(data)
    e = hus * pfull / (0.622 + 0.378 * hus)
    result = 100.0 * e / e_sat
    result = result.clip(0, 100)

    result.attrs = {
        "units": "%",
        "standard_name": "relative_humidity",
        "long_name": "Relative Humidity",
    }
    result.name = rule.model_variable
    return result


def compute_huss(data, rule):
    """
    Compute near-surface specific humidity from dewpoint and surface pressure.

    Uses Tetens formula for saturation vapour pressure at dewpoint:
      e = 611.2 * exp(17.67 * Td / (Td + 243.5))

    Then specific humidity:
      q = 0.622 * e / (p - 0.378 * e)

    Primary input (data) is 2d (2m dewpoint temperature, K).
    Surface pressure is loaded from rule attributes.

    Rule attributes:
      - second_input_path: directory containing surface pressure files
      - second_input_pattern: glob pattern for surface pressure files
      - second_variable: variable name in pressure files
    """
    sp = _load_secondary_mf(rule, "second_input_path", "second_input_pattern", "second_variable")
    sp = _align_time_to(data, sp)

    # Dewpoint in Celsius
    td_C = data - 273.15

    # Saturation vapour pressure at dewpoint (Tetens formula)
    e = 611.2 * np.exp(17.67 * td_C / (td_C + 243.5))

    result = 0.622 * e / (sp - 0.378 * e)
    result.attrs = {
        "units": "1",
        "standard_name": "specific_humidity",
        "long_name": "Near-Surface Specific Humidity",
    }
    result.name = rule.model_variable
    return result


def compute_clwvi(data, rule):
    """
    Compute condensed water path (liquid + ice).

    clwvi = tclw + tciw

    Primary input (data) is tclw (total column cloud liquid water).
    Ice water path is loaded from rule attributes.

    Rule attributes:
      - second_input_path: directory containing tciw files
      - second_input_pattern: glob pattern for tciw files
      - second_variable: variable name in tciw files
    """
    tciw = _load_secondary_mf(rule, "second_input_path", "second_input_pattern", "second_variable")
    result = data + tciw
    result.attrs = {
        "units": "kg m-2",
        "standard_name": "atmosphere_mass_content_of_cloud_condensed_water",
        "long_name": "Condensed Water Path",
    }
    result.name = rule.model_variable
    return result


# ============================================================
# Land surface derived-variable steps
# ============================================================


def compute_snc(data, rule):
    """
    Compute snow area fraction from snow depth (water equivalent).

    Uses a saturation curve: snc = min(100, sd_we / sd_crit * 100)
    where sd_crit = 0.015 m water equivalent (~5 cm fresh snow).

    Primary input (data) is sd (snow depth, m water equivalent).
    """
    sd_crit = 0.015  # m water equivalent threshold for full cover
    result = (data / sd_crit * 100).clip(min=0, max=100)
    result.attrs = {
        "units": "%",
        "standard_name": "surface_snow_area_fraction",
        "long_name": "Snow Area Fraction",
    }
    result.name = rule.model_variable
    return result


def compute_areacella(data, rule):
    """
    Compute atmospheric grid cell area from latitude/longitude.

    Uses the spherical Earth formula:
      area = R^2 * delta_lon * |sin(lat+dlat/2) - sin(lat-dlat/2)|

    Primary input (data) is any field on the target grid (used for coords).
    """
    R = 6371000.0  # Earth radius in metres

    # Get lat/lon coordinates
    lat = None
    lon = None
    for coord_name in data.coords:
        if "lat" in coord_name.lower():
            lat = data.coords[coord_name]
        if "lon" in coord_name.lower():
            lon = data.coords[coord_name]
    if lat is None or lon is None:
        raise ValueError("Cannot find lat/lon coordinates in input data")

    lat_vals = np.deg2rad(lat.values)
    lon_vals = np.deg2rad(lon.values)

    # Compute grid spacing
    dlat = np.abs(np.diff(lat_vals).mean())
    dlon = np.abs(np.diff(lon_vals).mean())

    # Cell area for each latitude band
    lat_upper = lat_vals + dlat / 2
    lat_lower = lat_vals - dlat / 2
    area_1d = R**2 * dlon * np.abs(np.sin(lat_upper) - np.sin(lat_lower))

    # Broadcast to 2D (lat, lon)
    area_2d = np.broadcast_to(area_1d[:, np.newaxis], (len(lat_vals), len(lon_vals)))

    result = xr.DataArray(
        area_2d,
        dims=[lat.dims[0], lon.dims[0]],
        coords={lat.name: lat, lon.name: lon},
    )
    result.attrs = {
        "units": "m2",
        "standard_name": "cell_area",
        "long_name": "Grid-Cell Area for Atmospheric Grid Variables",
    }
    result.name = rule.model_variable
    return result


def compute_slthick(data, rule):
    """
    Generate the soil layer thicknesses of LPJ-GUESS on the model grid.

    ``slthick`` describes the layers of the soil profiles we deliver (tsl,
    mrsol, mrsll, mrsfl). Those come from LPJ-GUESS, which has 15 layers of
    0.1 m. Until 2026-12-30 this held the 4 layers of HTESSEL (interfaces at
    0, 7, 28, 100 and 289 cm), which no delivered profile is on.

    ``slthick`` is branded ``ti-sl-hxy-lnd``: a horizontal field on the land
    grid, not a profile. cli114 shipped ``slthick(sdepth)``, a bare 1-D array
    whose coordinate was the layer index 1..4 rather than a depth, with no
    latitude or longitude anywhere in the file. Both were flagged.

    The layers are uniform in the horizontal, but that does not make the grid
    optional: the same is true of ``thkcello`` and the request asks for it
    there too. Broadcast across the input's horizontal dimension and take the
    depth coordinate from the layer midpoints, with the true interfaces as
    bounds.

    Primary input (data) supplies the grid; its values are not used.
    """
    # NSOILLAYER = 15 and Dz_soil = 100 mm in LPJ-GUESS; divided, not summed,
    # so that the interfaces are the same numbers as in the tsl files.
    interfaces = np.arange(16) / 10
    thicknesses = np.full(15, 0.1)
    depth = 0.5 * (interfaces[:-1] + interfaces[1:])
    depth_bnds = np.stack([interfaces[:-1], interfaces[1:]], axis=-1)

    source = data if isinstance(data, xr.DataArray) else data[rule.model_variable]
    horizontal = [str(d) for d in source.dims if d not in ("time",) and not str(d).startswith("time")]
    if not horizontal:
        raise ValueError(
            f"compute_slthick: no horizontal dimension in {source.dims}, cannot place the layers on a grid"
        )

    # Broadcast over EVERY horizontal dimension, not just the last one. On the
    # unstructured mesh there is only one (``cell``), so taking the last was
    # enough there and the bug stayed hidden. cli116 read a regular
    # (lat, lon) field instead, and shipped slthick(depth, lon) with the
    # latitude silently dropped.
    values = np.broadcast_to(
        thicknesses.astype(np.float32).reshape((-1,) + (1,) * len(horizontal)),
        (thicknesses.size,) + tuple(source.sizes[d] for d in horizontal),
    ).copy()
    result = xr.Dataset(
        {
            rule.model_variable: (("depth", *horizontal), values),
            "depth_bnds": (("depth", "bnds"), depth_bnds),
        },
        coords={"depth": depth},
    )
    # Carry the grid's own coordinates across, otherwise the layers land on a
    # bare cell index again.
    hset = set(horizontal)
    for name, coord in source.coords.items():
        if coord.dims and set(map(str, coord.dims)) <= hset:
            result = result.assign_coords({str(name): coord})
    result[rule.model_variable].attrs = {
        "units": "m",
        "standard_name": "cell_thickness",
        "long_name": "Thickness of Soil Layers",
    }
    result["depth"].attrs = {
        "standard_name": "depth",
        "long_name": "depth",
        "units": "m",
        "axis": "Z",
        "positive": "down",
        "bounds": "depth_bnds",
    }
    shape = " x ".join(f"{d}={source.sizes[d]}" for d in horizontal)
    logger.info(
        f"slthick: {thicknesses.size} soil layers " f"({', '.join(f'{t:.2f}' for t in thicknesses)} m) over {shape}"
    )
    return result


# ============================================================
# LPJ-GUESS fire emission steps
# ============================================================

# Andreae (2019) Table 1 — savanna/grassland emission factors [g species / kg DM]
# Carbon fraction of dry matter = 0.45
_FIRE_EMISSION_FACTORS_G_PER_KG_DM = {
    "bc": 0.37,
    "ch4": 1.94,
    "co": 63.0,
    "dms": 0.68,
    "oa": 2.62,
    "so2": 0.48,
    "nmvoc": 3.4,
}
_CARBON_FRACTION = 0.45  # kg C per kg dry matter


def slice_to_rule_year_range(data, rule):
    """Slice the time dimension to keep only ``rule.year_start`` ..
    ``rule.year_end`` inclusive.

    LPJ-GUESS .out files contain every year inline; the loader returns
    them all. Without this step, pycmor emits cmorized output files for
    every year on disk (cli57 leaked 152 monthly files per year for
    years 1850, 1852-1857 when only 1851 was requested).

    No-op when neither bound is set, when there is no time-like
    dimension, or when the data is not an xarray container.
    """
    import pandas as pd

    year_start = getattr(rule, "year_start", None)
    year_end = getattr(rule, "year_end", None)
    if year_start is None and year_end is None:
        return data

    # Find the time-like dim/coord on the data.
    time_name = None
    for candidate in ("time", "time_counter", "Time"):
        if hasattr(data, "coords") and candidate in data.coords:
            time_name = candidate
            break
        if hasattr(data, "dims") and candidate in getattr(data, "dims", ()):
            time_name = candidate
            break
    if time_name is None:
        return data

    times = data[time_name].values
    # Convert each timestamp to a year integer. Accepts cftime, numpy
    # datetime64, and pandas Timestamp without forcing conversion.
    years = np.fromiter(
        (pd.Timestamp(t).year if hasattr(t, "year") is False else t.year for t in times),
        dtype=np.int64,
        count=len(times),
    )

    lo = year_start if year_start is not None else years.min()
    hi = year_end if year_end is not None else years.max()
    mask = (years >= lo) & (years <= hi)
    if mask.all():
        return data
    if not mask.any():
        logger.warning(
            f"slice_to_rule_year_range: rule {getattr(rule, 'name', '<?>')} has "
            f"no time steps in range [{lo}, {hi}]; data years observed: "
            f"{int(years.min())}-{int(years.max())}"
        )
    result = data.isel({time_name: mask})
    # xarray's isel can promote serialisation metadata (e.g. 'calendar',
    # 'units') from encoding into attrs on the time coord, and downstream
    # pipeline steps (set_coordinates, attribute setters) may also add
    # `calendar` to attrs. Either way save_dataset then raises:
    #   ValueError: Key 'calendar' already exists in attrs on variable
    #     'time', and will not be overwritten.
    # Clear both attrs and encoding on the time coord; save_dataset will
    # re-infer them from the cftime values cleanly.
    if time_name in result.coords:
        result[time_name].attrs.clear()
        result[time_name].encoding.clear()
    return result


_LPJG_PERIOD_DIR = _re.compile(r"(\d{4})\d{4}-(\d{4})\d{4}")


def _lpjguess_files_for_years(files, rule):
    """Keep the .out files whose period directory overlaps rule.year_start..year_end.

    A file at {period}/run1/ holds the years of {period} and no others. Reading
    every period and filtering afterwards made each rule's memory and time grow
    with the length of the run, whatever year was asked for: landCoverFrac_mon
    peaked at 1.3 times the size of all its files together, and the 149th period
    of piControl took cap7_land_shard_04 over the node's memory (cli130).
    A file outside any period directory is kept. No-op when neither bound is set.
    """
    lo = getattr(rule, "year_start", None)
    hi = getattr(rule, "year_end", None)
    if lo is None and hi is None:
        return files
    kept = []
    for f in files:
        period = next(filter(None, map(_LPJG_PERIOD_DIR.fullmatch, pathlib.Path(f).parts)), None)
        if period is None or ((lo is None or int(period[2]) >= int(lo)) and (hi is None or int(period[1]) <= int(hi))):
            kept.append(f)
    return kept


def _lpjguess_time_epoch(base_path):
    """Derive a CMIP time epoch from the LPJ-GUESS outdata layout.

    LPJ-GUESS writes plain-text ``.out`` files, so unlike OIFS and FESOM
    there is no ``time:units`` anywhere in the source to carry forward.
    The loaders below build the time axis from scratch, leaving the coord
    with no ``encoding``; pycmor's save path then derives an epoch from
    each file's own first timestamp, which lands on a different date per
    frequency (monthly ``days since 1851-01-16``, and so on) and leaves
    the dataset with no single time reference.

    The run layout does record the start date: outdata subdirectories are
    named ``YYYYMMDD-YYYYMMDD`` over the period they cover, so the
    earliest start is the experiment's first output date. For the
    AWI-ESM3-veg-HR piControl that is ``18500101``, which matches the
    ``seconds since 1850-01-01`` epoch OIFS and FESOM already ship, so
    every component ends up agreeing without anything being hard-coded.

    Returns a ``days since YYYY-MM-DD`` string, or None if the layout does
    not match (in which case callers leave the encoding alone and the
    existing behaviour applies).
    """
    import pathlib as _pathlib
    import re as _re

    try:
        starts = []
        for child in _pathlib.Path(base_path).iterdir():
            if not child.is_dir():
                continue
            m = _re.fullmatch(r"(\d{4})(\d{2})(\d{2})-\d{8}", child.name)
            if m:
                starts.append(tuple(int(g) for g in m.groups()))
        if not starts:
            return None
        y, mo, d = min(starts)
        return f"days since {y:04d}-{mo:02d}-{d:02d}"
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug(f"could not derive LPJ-GUESS time epoch from {base_path}: {exc}")
        return None


def _stamp_lpjguess_time_epoch(obj, base_path):
    """Set the derived epoch on ``obj``'s time coord encoding, in place.

    No-op when the epoch cannot be derived or the object has no time
    coord. Uses ``setdefault`` so a real epoch already present wins.
    """
    units = _lpjguess_time_epoch(base_path)
    if not units:
        return obj
    try:
        if "time" in getattr(obj, "coords", {}):
            obj["time"].encoding.setdefault("units", units)
            obj["time"].encoding.setdefault("calendar", "proleptic_gregorian")
            logger.info(f"LPJ-GUESS: stamped time epoch {units!r} from outdata layout")
    except Exception as exc:  # pragma: no cover - defensive
        logger.debug(f"could not stamp LPJ-GUESS time epoch: {exc}")
    return obj


# ------------------------------------------------------------------
# LPJ-GUESS tile / PFT -> CMIP7 labelled-axis mappings
# ------------------------------------------------------------------
#
# The CMIP7 ``landuse`` and ``vegtype`` axes are character axes: the value set
# is fixed by ``CMIP7_coordinate.json`` (``requested``), so the model's own
# categories have to be aggregated onto them. Both tables below are ordered as
# the DReq lists them, because the written axis has to match ``requested``
# element for element.

# ``landuse``: LPJ-GUESS writes one column per land-use tile in every *Lut*
# .out file, headed ``psl crp pst urb``. The four map one-to-one, so this is a
# reordering, not an aggregation. Names confirmed against the LPJ-GUESS
# ``landcover_string[]`` table.
_LPJG_LANDUSE_COLUMNS = (
    ("primary_and_secondary_land", "psl"),
    ("pastures", "pst"),
    ("crops", "crp"),
    ("urban", "urb"),
)

# ``vegtype``: landCoverFrac_monthly.out carries one column per PFT (44 in this
# configuration). The grouping is taken from the run's own instruction files
# rather than from the PFT acronyms:
#   global.ins       tree/shrub/grass, broadleaved/needleleaved,
#                    evergreen/summergreen, phenology "raingreen"
#   arctic.ins       tallshrub/lowshrub/prostratedwarfshrub,
#                    cushionforblichenmosstundra
#   wetlandpfts.ins  peatland copies of the arctic shrubs, moss
#   crop_n.ins       the CC* crop functional types
#   landcover.ins    the pasture and urban grass tiles
# "raingreen" (TrBR) is a deciduous phenology, hence broadleaf_deciduous.
#
# Every column is assigned, so the sum over vegtype is the land fraction of the
# cell, which is what the data request asks for in its comment on
# landCoverFrac: "Sum of all should equal the fraction of the grid-cell that is
# land". An earlier version kept only the seven values listed under
# ``requested`` in CMIP7_coordinate.json and dropped bare soil, the
# moss/lichen types and the pasture and urban tiles; that summed to about 39%
# of the land instead.
#
# The names are CF area types, not the ``requested`` list. CMIP7 sets
# ``standard_name = area_type`` on this axis, and the CF standard name table
# says of that name: "These strings are standardised. Values must be taken from
# the area_type table." Two consequences worth knowing:
#   - CF spells it needleleaf_evergreen_trees; the CMIP7 ``requested`` list has
#     the singular, which is not a CF term.
#   - There is no CF term for cushion forbs, lichens or mosses; the words do
#     not occur in the table at all. CLM, pCLM and pmoss therefore go under the
#     registered catch-all ``vegetation``. Inventing a name is not an option
#     under the rule above.
_LPJG_VEGTYPE_PFTS = (
    ("broadleaf_deciduous_trees", ("TeBS", "IBS", "TrBR")),
    ("broadleaf_evergreen_trees", ("TeBE", "TrBE", "TrIBE")),
    ("needleleaf_deciduous_trees", ("BNS",)),
    ("needleleaf_evergreen_trees", ("BNE", "BINE", "TeNE")),
    ("shrubs", ("HSE", "HSS", "LSE", "LSS", "EPDS", "SPDS", "pLSE", "pLSS")),
    ("natural_grasses", ("C3G", "C4G", "GRT", "WetGRS", "C3G_wet", "C4G_wet")),
    ("pastures", ("C3G_pas", "C4G_pas")),
    ("urban", ("C3G_urb", "C4G_urb")),
    (
        "crops",
        (
            "CC3ann",
            "CC3per",
            "CC3nfx",
            "CC4ann",
            "CC4per",
            "CC3anni",
            "CC3peri",
            "CC3nfxi",
            "CC4anni",
            "CC4peri",
            "CC3G_ic",
            "CC4G_ic",
        ),
    ),
    ("bare_ground", ("Bare_soil",)),
    ("vegetation", ("CLM", "pCLM", "pmoss")),
)

# Nothing is dropped any more. Kept so the unclassified-column guard below has
# something to check against; a new PFT in the .ins files still raises.
_LPJG_VEGTYPE_UNMAPPED = ()

_LPJG_VEGTYPE_COMMENT = (
    "Aggregated from the 44 LPJ-GUESS plant functional types. Category names "
    "are CF area types, as required by standard_name = area_type. Every plant "
    "functional type is assigned, so the sum over this axis is the land "
    "fraction of the grid cell. LPJ-GUESS distinguishes cushion forbs, lichens "
    "and mosses (CLM, pCLM, pmoss), for which the CF area type table has no "
    "term; they are reported under the generic 'vegetation'."
)


def _attach_label_axis(da, dim, out_name, labels, long_name, standard_name="area_type"):
    """Give a labelled (character) axis its CMIP/CF coordinate attributes.

    pycmor's ``set_coordinates`` step only knows about spatiotemporal axes, so
    a character axis built here has to carry its own ``standard_name`` and
    ``long_name`` or wcrp ATTR001 flags it (same reason the basin axis attaches
    them at construction, cf. ``compute_hfbasin_tripyview``).

    The labels are stored as fixed-width bytes so that xarray writes a
    ``char(dim, string<n>)`` array, close to the ``char(dim, strlen)`` CMOR
    emits. Leaving them as Python strings makes xarray write an NC_STRING
    variable instead, and the resulting file could not be opened by netCDF-C at
    all: ncdump and ``netCDF4.Dataset`` both failed with "NetCDF: HDF error",
    h5py reporting a corrupt creation property list on the vlen dataset ("bad
    global heap collection signature"). The compliance checker still reported
    that file clean, so this is not something QC would catch.

    ``out_name`` is ``sector`` for every labelled axis, which is what CMOR
    writes: published CMIP6 files carry ``char sector(landuse, strlen)`` and
    ``char sector(type, strlen)`` (checked against MPI-ESM1-2-LR gppLut and
    landCoverFrac). Naming the variable after its own dimension instead costs a
    cf-checker §5 warning, "shares the same name as one of its dimensions".
    """
    values = np.array([str(label) for label in labels], dtype="S")
    da = da.assign_coords({out_name: (dim, values)})
    attrs = {"long_name": long_name}
    # Some CV entries have no standard_name (soilpools), and CMOR then writes
    # long_name only.
    if standard_name:
        attrs["standard_name"] = standard_name
    da[out_name].attrs.update(attrs)
    da[out_name].encoding["_FillValue"] = None
    return da


def _lut_column_map(df_columns, rule):
    """Return ``[(label, column)]`` for the landuse axis, checked against the file.

    ``rule.model_variable`` stays honoured as an escape hatch: setting it to a
    single tile column keeps the old single-tile behaviour for a rule that
    genuinely wants one.
    """
    missing = [c for _, c in _LPJG_LANDUSE_COLUMNS if c not in df_columns]
    if missing:
        raise ValueError(
            f"LPJ-GUESS Lut loader: land-use tile column(s) {missing} absent from the "
            f".out file for rule {getattr(rule, 'name', '?')}; found {sorted(df_columns)}"
        )
    return list(_LPJG_LANDUSE_COLUMNS)


def load_lpjguess_monthly(data, rule):
    """
    Load LPJ-GUESS monthly .out files into an xarray Dataset.

    Replaces load_mfdataset for LPJ-GUESS plain-text output. Reads all
    period directories matching the input pattern, parses the
    whitespace-delimited Lon/Lat/Year/Jan..Dec format, and returns an
    xarray Dataset with dimensions (time, ncells).

    Expects rule.inputs[0].path to point to the lpj_guess outdata directory.
    The files are at {path}/{period}/run1/<filename>.out.
    """
    import cftime
    import pandas as pd

    input_collection = rule.inputs[0]
    base_path = input_collection.path
    pattern_str = input_collection.pattern_str

    # Glob for all matching files across period subdirectories
    files = _lpjguess_files_for_years(sorted(base_path.glob(pattern_str)), rule)
    if not files:
        raise FileNotFoundError(f"No LPJ-GUESS files found matching {base_path}/{pattern_str}")
    logger.info(f"Loading {len(files)} LPJ-GUESS .out files from {base_path}")

    months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

    frames = []
    for f in files:
        logger.info(f"  * {f}")
        df = pd.read_csv(f, sep=r"\s+")
        frames.append(df)

    df_all = pd.concat(frames, ignore_index=True)

    # Year filter: pycmor's --year-start/--year-end CLI flags propagate
    # to rule.year_start / rule.year_end via core/overrides.py. LPJ-GUESS
    # .out files hold every year inline, so filtering at the dataframe
    # level here is the only way to keep cmorized output from leaking
    # non-requested years (cli57 emitted 152 monthly files per year of
    # source data). No-op when neither bound is set.
    _ys = getattr(rule, "year_start", None)
    _ye = getattr(rule, "year_end", None)
    if _ys is not None or _ye is not None:
        _lo = _ys if _ys is not None else int(df_all["Year"].min())
        _hi = _ye if _ye is not None else int(df_all["Year"].max())
        df_all = df_all[(df_all["Year"] >= _lo) & (df_all["Year"] <= _hi)].reset_index(drop=True)
        if df_all.empty:
            raise ValueError(f"LPJ-GUESS loader: no rows in [{_lo}, {_hi}] for rule {getattr(rule, 'name', '?')}")

    # Detect PFT-breakdown format: has 'Mth' column instead of Jan..Dec.
    # Sum all non-coordinate columns to produce a per-cell/per-month total.
    is_pft_format = "Mth" in df_all.columns and "Jan" not in df_all.columns
    # Opt-in per rule: landCoverFrac wants the PFTs resolved onto the CMIP7
    # vegtype axis, every other PFT-format rule still wants the plain total.
    to_vegtype = is_pft_format and bool(rule.get("pft_to_vegtype", False))
    vegtype_map = None
    if to_vegtype:
        coord_cols = {"Lon", "Lat", "Year", "Mth"}
        present = set(df_all.columns) - coord_cols
        vegtype_map = [(label, [c for c in cols if c in present]) for label, cols in _LPJG_VEGTYPE_PFTS]
        empty = [label for label, cols in vegtype_map if not cols]
        if empty:
            raise ValueError(
                f"LPJ-GUESS vegtype mapping: no source PFT column for {empty} in the .out "
                f"file for rule {getattr(rule, 'name', '?')}; found {sorted(present)}"
            )
        # Anything the tables do not account for is a PFT set change in the
        # instruction files, and silently dropping it would understate the
        # published cover fractions.
        accounted = {c for _, cols in _LPJG_VEGTYPE_PFTS for c in cols}
        accounted.update(_LPJG_VEGTYPE_UNMAPPED)
        unknown = sorted(present - accounted)
        if unknown:
            raise ValueError(
                f"LPJ-GUESS vegtype mapping: unclassified PFT column(s) {unknown}. Add them "
                "to _LPJG_VEGTYPE_PFTS or _LPJG_VEGTYPE_UNMAPPED in custom_steps.py."
            )
    elif is_pft_format:
        coord_cols = {"Lon", "Lat", "Year", "Mth"}
        pft_cols = [c for c in df_all.columns if c not in coord_cols]
        df_all["_total"] = df_all[pft_cols].sum(axis=1)

    # Get sorted unique years
    years = np.sort(df_all["Year"].unique())

    # Build a cell index from (lon, lat) pairs, preserving the grid order
    coords_df = df_all[["Lon", "Lat"]].drop_duplicates()
    coords_df = coords_df.sort_values(["Lat", "Lon"], ascending=[False, True])
    coords_df = coords_df.reset_index(drop=True)
    ncells = len(coords_df)
    lon_vals = coords_df["Lon"].values
    lat_vals = coords_df["Lat"].values

    # Build time coordinate
    times = []
    for yr in years:
        for m in range(1, 13):
            times.append(cftime.DatetimeProlepticGregorian(int(yr), m, 15))

    # Allocate output array
    n_times = len(times)
    if to_vegtype:
        values = np.full((n_times, len(vegtype_map), ncells), np.nan, dtype=np.float64)
    else:
        values = np.full((n_times, ncells), np.nan, dtype=np.float64)

    # Vectorized cell-index lookup via pandas merge. The earlier
    # df_all.iterrows() Python loop held the GIL for several minutes
    # at HR resolution, which prevented the dask worker thread from
    # heartbeating to its own LocalCluster scheduler — the scheduler
    # disconnected the worker after 30s, manifesting as
    # ``OSError: Timed out trying to connect to tcp://127.0.0.1:...``
    # in every cli3X veg_land run. Vectorizing drops the load from
    # minutes to seconds; the GIL is held only inside numpy C code.
    coords_df_with_idx = coords_df.copy()
    coords_df_with_idx["_cell_idx"] = np.arange(len(coords_df_with_idx))
    df_merged = df_all.merge(coords_df_with_idx[["Lon", "Lat", "_cell_idx"]], on=["Lon", "Lat"], how="left")
    cell_idx_arr = df_merged["_cell_idx"].values
    valid = ~np.isnan(cell_idx_arr)
    cell_idx_int = cell_idx_arr[valid].astype(np.int64)
    yr_idx_arr = np.searchsorted(years, df_merged["Year"].values[valid])

    # Fill values — Jan..Dec columns ARE the monthly data for all LPJ-GUESS .out files
    model_variable = rule.get("model_variable", "Total")
    if to_vegtype:
        m_idx = df_merged["Mth"].values[valid].astype(np.int64) - 1
        t_idx_arr = yr_idx_arr * 12 + m_idx
        for vi, (_, cols) in enumerate(vegtype_map):
            values[t_idx_arr, vi, cell_idx_int] = df_merged[cols].sum(axis=1).values[valid]
    elif is_pft_format:
        m_idx = df_merged["Mth"].values[valid].astype(np.int64) - 1
        t_idx_arr = yr_idx_arr * 12 + m_idx
        values[t_idx_arr, cell_idx_int] = df_merged["_total"].values[valid]
    else:
        # 12 monthly columns assigned per row → broadcast across months.
        for m_idx, month in enumerate(months):
            t_idx_arr = yr_idx_arr * 12 + m_idx
            values[t_idx_arr, cell_idx_int] = df_merged[month].values[valid]

    # Create xarray Dataset
    da = xr.DataArray(
        values,
        # CMIP7 CV out_name for the vegtype axis is "type", and for character
        # coordinates the out_name is the dimension name (DKRZ review; published
        # MPI-ESM1-2-LR Lmon.landCoverFrac has char sector(type, strlen)).
        dims=["time", "type", "ncells"] if to_vegtype else ["time", "ncells"],
        coords={
            "time": times,
            "lon": ("ncells", lon_vals),
            "lat": ("ncells", lat_vals),
        },
        name=model_variable,
    )
    if to_vegtype:
        da = _attach_label_axis(
            da,
            "type",
            "sector",
            [label for label, _ in vegtype_map],
            "Vegetation or Land Cover Type",
        )
        da.attrs["comment"] = _LPJG_VEGTYPE_COMMENT
    da.attrs["units"] = rule.get("source_units", "kg m-2 s-1")

    ds = da.to_dataset()
    return _stamp_lpjguess_time_epoch(ds, base_path)


def compute_fire_emission(data, rule):
    """
    Convert total fire carbon flux to species-specific emission flux.

    Reads rule.emission_species to select the emission factor from
    Andreae (2019) Table 1 (savanna/grassland). Converts from
    kg C m-2 s-1 to kg species m-2 s-1.

    Conversion: flux_species = flux_C * EF / (C_frac * 1000)
      where EF is in g/kgDM and C_frac = 0.45 kgC/kgDM.
    """
    species = rule.get("emission_species")
    if species is None:
        raise ValueError("Rule must specify 'emission_species' for compute_fire_emission")

    ef = _FIRE_EMISSION_FACTORS_G_PER_KG_DM.get(species)
    if ef is None:
        raise ValueError(
            f"Unknown emission species '{species}'. " f"Available: {list(_FIRE_EMISSION_FACTORS_G_PER_KG_DM.keys())}"
        )

    # g/kgDM -> kg_species/kgC: divide by 1000 (g->kg) and by C_frac (kgDM->kgC)
    conversion_factor = ef / (_CARBON_FRACTION * 1000.0)

    model_variable = rule.get("model_variable", "Total")
    da = data[model_variable]

    da_species = da * conversion_factor
    da_species.attrs = da.attrs.copy()
    da_species.attrs["units"] = "kg m-2 s-1"
    da_species.name = model_variable

    ds = da_species.to_dataset()
    # Carry over coordinates
    for coord in data.coords:
        if coord not in ds.coords:
            ds.coords[coord] = data.coords[coord]

    logger.info(
        f"Applied emission factor for '{species}': "
        f"EF={ef} g/kgDM, conversion={conversion_factor:.6e} kg_species/kgC"
    )
    return ds


# ============================================================
# LPJ-GUESS loaders for yearly and Lut file formats
# ============================================================


def load_lpjguess_yearly(data, rule):
    """
    Load LPJ-GUESS yearly .out files (Lon/Lat/Year/Total format).

    Returns an xarray Dataset with dimensions (time, ncells) where time
    has one entry per year (mid-year: July 1).
    """
    import cftime
    import pandas as pd

    input_collection = rule.inputs[0]
    base_path = input_collection.path
    pattern_str = input_collection.pattern_str

    files = _lpjguess_files_for_years(sorted(base_path.glob(pattern_str)), rule)
    if not files:
        raise FileNotFoundError(f"No LPJ-GUESS files found matching {base_path}/{pattern_str}")
    logger.info(f"Loading {len(files)} LPJ-GUESS yearly .out files from {base_path}")

    frames = []
    for f in files:
        logger.info(f"  * {f}")
        df = pd.read_csv(f, sep=r"\s+")
        frames.append(df)

    df_all = pd.concat(frames, ignore_index=True)

    # Year filter: pycmor's --year-start/--year-end CLI flags propagate
    # to rule.year_start / rule.year_end via core/overrides.py. LPJ-GUESS
    # .out files hold every year inline, so filtering at the dataframe
    # level here is the only way to keep cmorized output from leaking
    # non-requested years (cli57 emitted 152 monthly files per year of
    # source data). No-op when neither bound is set.
    _ys = getattr(rule, "year_start", None)
    _ye = getattr(rule, "year_end", None)
    if _ys is not None or _ye is not None:
        _lo = _ys if _ys is not None else int(df_all["Year"].min())
        _hi = _ye if _ye is not None else int(df_all["Year"].max())
        df_all = df_all[(df_all["Year"] >= _lo) & (df_all["Year"] <= _hi)].reset_index(drop=True)
        if df_all.empty:
            raise ValueError(f"LPJ-GUESS loader: no rows in [{_lo}, {_hi}] for rule {getattr(rule, 'name', '?')}")

    years = np.sort(df_all["Year"].unique())

    # Build cell index
    coords_df = df_all[["Lon", "Lat"]].drop_duplicates()
    coords_df = coords_df.sort_values(["Lat", "Lon"], ascending=[False, True]).reset_index(drop=True)
    lon_vals = coords_df["Lon"].values
    lat_vals = coords_df["Lat"].values
    ncells = len(coords_df)

    # Time coordinate: one per year (mid-year)
    times = [cftime.DatetimeProlepticGregorian(int(yr), 7, 1) for yr in years]

    model_variable = rule.get("model_variable", "Total")
    values = np.full((len(times), ncells), np.nan, dtype=np.float64)

    # Vectorized cell + year indexing. The earlier iterrows() Python
    # loop held the GIL long enough to break dask's LocalCluster
    # heartbeat (cf. load_lpjguess_monthly for the full rationale).
    coords_df_with_idx = coords_df.copy()
    coords_df_with_idx["_cell_idx"] = np.arange(len(coords_df_with_idx))
    df_merged = df_all.merge(coords_df_with_idx[["Lon", "Lat", "_cell_idx"]], on=["Lon", "Lat"], how="left")
    cell_idx_arr = df_merged["_cell_idx"].values
    valid = ~np.isnan(cell_idx_arr)
    cell_idx_int = cell_idx_arr[valid].astype(np.int64)
    yr_idx_arr = np.searchsorted(years, df_merged["Year"].values[valid])
    values[yr_idx_arr, cell_idx_int] = df_merged[model_variable].values[valid]

    da = xr.DataArray(
        values,
        dims=["time", "ncells"],
        coords={"time": times, "lon": ("ncells", lon_vals), "lat": ("ncells", lat_vals)},
        name=model_variable,
    )
    source_units = rule.get("source_units")
    if source_units:
        da.attrs["units"] = source_units
    return _stamp_lpjguess_time_epoch(da.to_dataset(), base_path)


class _LpjgSibling:
    """The rule with its first input pointed at another .out file in the same period directories."""

    def __init__(self, rule, filename):
        from types import SimpleNamespace

        first = rule.inputs[0]
        pattern = first.pattern_str.rsplit("/", 1)
        pattern = filename if len(pattern) == 1 else f"{pattern[0]}/{filename}"
        self._rule = rule
        self.inputs = [SimpleNamespace(path=first.path, pattern_str=pattern)]

    def get(self, key, default=None):
        return self._rule.get(key, default)

    def __getattr__(self, key):
        return getattr(self._rule, key)


def subtract_lpjguess_cwd(data, rule):
    """Take the coarse woody debris out of an LPJ-GUESS litter pool.

    CMIPoutput.cpp adds the coarse woody debris to cLitter, cLitterSurf and
    cLitterCwd alike (nLitter, nLitterSurf and nLitterCwd for nitrogen), but
    CMIP7 litter "is distinct from coarse wood debris". This subtracts the
    table in ``cwd_file`` (e.g. cLitterCwd_monthly.out) of the same periods,
    after load_lpjguess_monthly. Values below zero by more than the table
    rounding are an error; the rounding itself is set to zero.
    """
    filename = rule.get("cwd_file")
    if not filename:
        raise ValueError("subtract_lpjguess_cwd: the rule needs cwd_file, e.g. cLitterCwd_monthly.out")
    cwd = load_lpjguess_monthly(None, _LpjgSibling(rule, filename))
    name = rule.get("model_variable", "Total")
    litter, debris = data[name], cwd[name]
    if litter.shape != debris.shape or not (
        np.array_equal(litter["lon"].values, debris["lon"].values)
        and np.array_equal(litter["lat"].values, debris["lat"].values)
        and np.array_equal(litter["time"].values, debris["time"].values)
    ):
        raise ValueError(f"subtract_lpjguess_cwd: {filename} does not cover the same cells and months")
    new = litter - debris.values
    lowest = float(new.min())
    # The tables carry 4 decimals for carbon and 6 for nitrogen.
    rounding = 1.5e-6 if pathlib.Path(filename).name.startswith("n") else 1.5e-4
    if lowest < -rounding:
        raise ValueError(f"subtract_lpjguess_cwd: litter minus {filename} down to {lowest:.4g}")
    out = data.copy()
    out[name] = new.clip(min=0.0)
    out[name].attrs = dict(litter.attrs)
    return out


def add_lpjguess_tables(data, rule):
    """Add other LPJ-GUESS monthly tables to the loaded one.

    For totals that CMIPoutput.cpp writes with a term missing or counted twice
    (nVeg, nLand, fNloss). ``add_files`` lists the other tables, e.g.
    [nRoot_monthly.out, nStem_monthly.out]; they are read from the same periods
    and must hold the same cells and months.
    """
    filenames = rule.get("add_files")
    if not filenames or isinstance(filenames, str):
        raise ValueError("add_lpjguess_tables: the rule needs add_files, a list of .out tables")
    name = rule.get("model_variable", "Total")
    first = data[name]
    total = first
    for filename in filenames:
        other = load_lpjguess_monthly(None, _LpjgSibling(rule, filename))[name]
        if first.shape != other.shape or not all(
            np.array_equal(first[c].values, other[c].values) for c in ("lon", "lat", "time")
        ):
            raise ValueError(f"add_lpjguess_tables: {filename} does not cover the same cells and months")
        total = total + other.values
    out = data.copy()
    out[name] = total
    out[name].attrs = dict(first.attrs)
    return out


def clip_small_negatives(data, rule):
    """
    Set explicitly selected tiny negative roundoff values to zero.

    Clears tiny-negative numerical noise (~1e-12 to 1e-10) that the
    underlying model produces and that propagates through the pipeline
    untouched. Threshold defaults to 1e-10; override via rule.clip_threshold.

    Positive values and missingness are always preserved. In particular,
    nitrogen deposition commonly has a valid signal below 1e-10 in SI units.
    The reviewed LR profile preserves all native small values, including
    signed fluxes; generic clipping is not a scientific unit conversion.
    """
    threshold = float(rule.get("clip_threshold", 1e-10))
    if rule.get('preserve_native_small_values',False):
        return data
    for var_name in list(data.data_vars):
        da = data[var_name]
        data[var_name] = xr.where((da<0)&(da>=-threshold),0.0,da,keep_attrs=True)
    return data


def clip_floor_zero(data, rule):
    """
    Floor all values at zero (one-sided clip).

    Used for variables whose physical floor is 0 (soil moisture content,
    heterotrophic respiration efflux) but whose pycmor pipeline introduces
    negative values not present in the raw model output. Reviewer claim
    (Laszlo): for mrsol / rhSoil, raw .out has nneg == 0 but cmor has
    real negatives — the pycmor rule is introducing them and the cmor
    convention is non-negative.
    """
    for var_name in list(data.data_vars):
        da = data[var_name]
        data[var_name] = da.where((da >= 0.0) | da.isnull(), 0.0)
    return data


def broadcast_yearly_to_monthly(data, rule):
    """
    Broadcast a yearly LPJ-GUESS-loaded Dataset to monthly cadence.

    Each yearly sample is repeated 12 times with mid-month timestamps
    (day 15). Used for CMIP7 Emon variables whose authoritative source
    is the LPJ-GUESS yearly stand-area file (e.g. treeFrac_yearly.out):
    the native monthly file is LAI/phenology weighted and incorrectly
    imparts an annual cycle. See HANDOFF_d4_treeFrac_per_pft.md.
    """
    import cftime

    var_name = list(data.data_vars)[0]
    da = data[var_name]

    years = [int(t.year) for t in da.time.values]
    new_times = [cftime.DatetimeProlepticGregorian(yr, m, 15) for yr in years for m in range(1, 13)]
    new_values = np.repeat(da.values, 12, axis=0)

    new_coords = {"time": new_times}
    for coord_name in ("lon", "lat"):
        if coord_name in da.coords:
            new_coords[coord_name] = da.coords[coord_name]

    new_da = xr.DataArray(
        new_values,
        dims=da.dims,
        coords=new_coords,
        name=var_name,
        attrs=da.attrs,
    )
    return new_da.to_dataset()


def load_lpjguess_yearly_lut(data, rule):
    """
    Load LPJ-GUESS yearly Lut .out files (Lon/Lat/Year/psl/crp/pst/urb format).

    Returns an xarray Dataset with dimensions (time, ncells). Reads the
    column specified by rule.model_variable (typically 'psl').
    """
    import cftime
    import pandas as pd

    input_collection = rule.inputs[0]
    base_path = input_collection.path
    pattern_str = input_collection.pattern_str

    files = _lpjguess_files_for_years(sorted(base_path.glob(pattern_str)), rule)
    if not files:
        raise FileNotFoundError(f"No LPJ-GUESS files found matching {base_path}/{pattern_str}")
    logger.info(f"Loading {len(files)} LPJ-GUESS yearly Lut .out files from {base_path}")

    frames = []
    for f in files:
        logger.info(f"  * {f}")
        df = pd.read_csv(f, sep=r"\s+")
        frames.append(df)

    df_all = pd.concat(frames, ignore_index=True)

    # Year filter: pycmor's --year-start/--year-end CLI flags propagate
    # to rule.year_start / rule.year_end via core/overrides.py. LPJ-GUESS
    # .out files hold every year inline, so filtering at the dataframe
    # level here is the only way to keep cmorized output from leaking
    # non-requested years (cli57 emitted 152 monthly files per year of
    # source data). No-op when neither bound is set.
    _ys = getattr(rule, "year_start", None)
    _ye = getattr(rule, "year_end", None)
    if _ys is not None or _ye is not None:
        _lo = _ys if _ys is not None else int(df_all["Year"].min())
        _hi = _ye if _ye is not None else int(df_all["Year"].max())
        df_all = df_all[(df_all["Year"] >= _lo) & (df_all["Year"] <= _hi)].reset_index(drop=True)
        if df_all.empty:
            raise ValueError(f"LPJ-GUESS loader: no rows in [{_lo}, {_hi}] for rule {getattr(rule, 'name', '?')}")

    years = np.sort(df_all["Year"].unique())

    coords_df = df_all[["Lon", "Lat"]].drop_duplicates()
    coords_df = coords_df.sort_values(["Lat", "Lon"], ascending=[False, True]).reset_index(drop=True)
    lon_vals = coords_df["Lon"].values
    lat_vals = coords_df["Lat"].values
    ncells = len(coords_df)

    times = [cftime.DatetimeProlepticGregorian(int(yr), 7, 1) for yr in years]

    model_variable = rule.get("model_variable", "psl")
    lu_map = _lut_column_map(df_all.columns, rule)
    values = np.full((len(times), len(lu_map), ncells), np.nan, dtype=np.float64)

    # Vectorized cell + year indexing (cf. load_lpjguess_monthly for rationale).
    coords_df_with_idx = coords_df.copy()
    coords_df_with_idx["_cell_idx"] = np.arange(len(coords_df_with_idx))
    df_merged = df_all.merge(coords_df_with_idx[["Lon", "Lat", "_cell_idx"]], on=["Lon", "Lat"], how="left")
    cell_idx_arr = df_merged["_cell_idx"].values
    valid = ~np.isnan(cell_idx_arr)
    cell_idx_int = cell_idx_arr[valid].astype(np.int64)
    yr_idx_arr = np.searchsorted(years, df_merged["Year"].values[valid])
    for li, (_, column) in enumerate(lu_map):
        values[yr_idx_arr, li, cell_idx_int] = df_merged[column].values[valid]

    da = xr.DataArray(
        values,
        dims=["time", "landuse", "ncells"],
        coords={"time": times, "lon": ("ncells", lon_vals), "lat": ("ncells", lat_vals)},
        name=model_variable,
    )
    da = _attach_label_axis(da, "landuse", "sector", [label for label, _ in lu_map], "Land use type")
    source_units = rule.get("source_units")
    if source_units:
        da.attrs["units"] = source_units
    return _stamp_lpjguess_time_epoch(da.to_dataset(), base_path)


def load_lpjguess_monthly_lut(data, rule):
    """
    Load LPJ-GUESS monthly Lut .out files (Lon/Lat/Year/Mth/psl/crp/pst/urb format).

    Returns an xarray Dataset with dimensions (time, ncells). Each row
    in the .out file is one (gridpoint, year, month) tuple.
    """
    import cftime
    import pandas as pd

    input_collection = rule.inputs[0]
    base_path = input_collection.path
    pattern_str = input_collection.pattern_str

    files = _lpjguess_files_for_years(sorted(base_path.glob(pattern_str)), rule)
    if not files:
        raise FileNotFoundError(f"No LPJ-GUESS files found matching {base_path}/{pattern_str}")
    logger.info(f"Loading {len(files)} LPJ-GUESS monthly Lut .out files from {base_path}")

    frames = []
    for f in files:
        logger.info(f"  * {f}")
        df = pd.read_csv(f, sep=r"\s+")
        frames.append(df)

    df_all = pd.concat(frames, ignore_index=True)

    # Year filter: pycmor's --year-start/--year-end CLI flags propagate
    # to rule.year_start / rule.year_end via core/overrides.py. LPJ-GUESS
    # .out files hold every year inline, so filtering at the dataframe
    # level here is the only way to keep cmorized output from leaking
    # non-requested years (cli57 emitted 152 monthly files per year of
    # source data). No-op when neither bound is set.
    _ys = getattr(rule, "year_start", None)
    _ye = getattr(rule, "year_end", None)
    if _ys is not None or _ye is not None:
        _lo = _ys if _ys is not None else int(df_all["Year"].min())
        _hi = _ye if _ye is not None else int(df_all["Year"].max())
        df_all = df_all[(df_all["Year"] >= _lo) & (df_all["Year"] <= _hi)].reset_index(drop=True)
        if df_all.empty:
            raise ValueError(f"LPJ-GUESS loader: no rows in [{_lo}, {_hi}] for rule {getattr(rule, 'name', '?')}")

    years = np.sort(df_all["Year"].unique())

    coords_df = df_all[["Lon", "Lat"]].drop_duplicates()
    coords_df = coords_df.sort_values(["Lat", "Lon"], ascending=[False, True]).reset_index(drop=True)
    lon_vals = coords_df["Lon"].values
    lat_vals = coords_df["Lat"].values
    ncells = len(coords_df)

    # Build time axis: one per (year, month)
    times = []
    for yr in years:
        for m in range(1, 13):
            times.append(cftime.DatetimeProlepticGregorian(int(yr), m, 15))

    model_variable = rule.get("model_variable", "psl")
    lu_map = _lut_column_map(df_all.columns, rule)
    n_times = len(times)
    values = np.full((n_times, len(lu_map), ncells), np.nan, dtype=np.float64)

    # Vectorized cell + (year, month) indexing (cf. load_lpjguess_monthly for rationale).
    coords_df_with_idx = coords_df.copy()
    coords_df_with_idx["_cell_idx"] = np.arange(len(coords_df_with_idx))
    df_merged = df_all.merge(coords_df_with_idx[["Lon", "Lat", "_cell_idx"]], on=["Lon", "Lat"], how="left")
    cell_idx_arr = df_merged["_cell_idx"].values
    valid = ~np.isnan(cell_idx_arr)
    cell_idx_int = cell_idx_arr[valid].astype(np.int64)
    yr_idx_arr = np.searchsorted(years, df_merged["Year"].values[valid])
    m_idx_arr = df_merged["Mth"].values[valid].astype(np.int64) - 1
    t_idx_arr = yr_idx_arr * 12 + m_idx_arr
    for li, (_, column) in enumerate(lu_map):
        values[t_idx_arr, li, cell_idx_int] = df_merged[column].values[valid]

    da = xr.DataArray(
        values,
        dims=["time", "landuse", "ncells"],
        coords={"time": times, "lon": ("ncells", lon_vals), "lat": ("ncells", lat_vals)},
        name=model_variable,
    )
    da = _attach_label_axis(da, "landuse", "sector", [label for label, _ in lu_map], "Land use type")
    source_units = rule.get("source_units")
    if source_units:
        da.attrs["units"] = source_units
    return _stamp_lpjguess_time_epoch(da.to_dataset(), base_path)


# ============================================================
# IFS land custom computation steps
# ============================================================


def _previous_day_storage(data, rule, names):
    """The previous year's last record of the storage fields ``names``, or None.

    One cmorization year reads only its own ``<stream>_<Y>-<Y>.nc`` files, so
    a difference taken within them has no value for January 1 and every year
    had 364 (365) days, a gap at each New Year in the dataset (esgf-qa, HR
    1pctCO2, 2026-11-26). The previous day sits in ``<stream>_<Y-1>-<Y-1>.nc``
    next to it. Returns None, and the year keeps its first day missing, when
    that file does not exist (the first year of a run) or the inputs are not
    named by year.
    """
    year = rule.get("year", rule.get("year_start"))
    if year is None or "time" not in data.dims or not data.sizes["time"]:
        return None
    year = int(year)
    tag, previous_tag = f"_{year}-{year}.nc", f"_{year - 1}-{year - 1}.nc"
    files = [pathlib.Path(f) for collection in rule.inputs for f in collection.files]
    previous = []
    for f in files:
        if not f.name.endswith(tag):
            logger.warning(f"compute_temporal_diff: {f.name} is not named by year {year}; January 1 stays missing")
            return None
        p = f.with_name(f.name[: -len(tag)] + previous_tag)
        if not p.is_file():
            logger.warning(f"compute_temporal_diff: no {p.name}; January 1 {year} stays missing")
            return None
        previous.append(p)
    parts = []
    for p in previous:
        with xr.open_dataset(p, use_cftime=True) as source:
            name = next((n for n in ("time", "time_counter") if n in source.dims), None)
            if name is None:
                raise ValueError(f"compute_temporal_diff: {p} has no time axis")
            part = source.isel({name: [-1]}).load()
        if name != "time":
            part = part.rename({name: "time"})
        parts.append(part[[v for v in names if v in part.data_vars]])
    before = xr.merge(parts, compat="override", join="override")
    missing = [v for v in names if v not in before.data_vars]
    if missing:
        raise ValueError(f"compute_temporal_diff: previous-year inputs lack {missing}")
    elapsed = data.time.values[0] - before.time.values[0]
    if abs(elapsed.total_seconds() - 86400.0) > 1e-6:
        raise ValueError(
            f"compute_temporal_diff: previous record {before.time.values[0]} is not one day before {data.time.values[0]}"
        )
    return before


def compute_temporal_diff(data, rule):
    """
    Compute temporal difference of a variable (for dgw, dsn, dsw).

    For dgw: diff of swvl4 * layer_thickness * 1000
    For dsn: diff of sd * scale_factor
    For dsw: diff of total water storage

    January 1 uses the previous year's December 31 (see
    ``_previous_day_storage``), so a year has all its days.
    """
    model_variable = rule.get("model_variable")
    scale_factor = rule.get("scale_factor", 1.0)
    layer_thickness = rule.get("layer_thickness", 1.0)

    names = {
        "total_water": ["swvl1", "swvl2", "swvl3", "swvl4", "sd", "src"],
        "skin_reservoir": ["src"],
        "soil_moisture": ["swvl1", "swvl2", "swvl3", "swvl4"],
    }.get(model_variable, [model_variable])
    before = _previous_day_storage(data, rule, names)
    if before is not None:
        # Only the stored fields and the time index take part; XIOS's
        # time_centered/time_instant coordinates would not concatenate cleanly.
        current = data[names]
        current = current.drop_vars([c for c in current.coords if c != "time" and "time" in current[c].dims])
        before = before.drop_vars([c for c in before.coords if c != "time" and "time" in before[c].dims])
        for c in list(before.coords):
            if c != "time" and c in current.coords:
                before = before.assign_coords({c: current[c]})
        data = xr.concat([before, current], dim="time", data_vars="all", coords="minimal", compat="override")

    if model_variable == "total_water":
        # Compute total water storage: soil moisture + snow + skin reservoir
        da = (
            1000.0 * (data["swvl1"] * 0.07 + data["swvl2"] * 0.21 + data["swvl3"] * 0.72 + data["swvl4"] * 1.89)
            + data["sd"] * 1000.0
            + data["src"] * 1000.0
        )
    elif model_variable == "skin_reservoir":
        # dcw: change in canopy interception storage (src in m → kg/m2)
        da = data["src"] * 1000.0
    elif model_variable == "soil_moisture":
        # dslw: change in total soil moisture (all 4 HTESSEL layers)
        da = 1000.0 * (data["swvl1"] * 0.07 + data["swvl2"] * 0.21 + data["swvl3"] * 0.72 + data["swvl4"] * 1.89)
    else:
        da = data[model_variable] * float(layer_thickness) * 1000.0 * float(scale_factor)

    diff = da.diff(dim="time")
    diff.attrs["units"] = "kg m-2"
    diff.name = model_variable

    ds = diff.to_dataset()
    for coord in data.coords:
        if coord not in ds.coords and coord != "time":
            ds.coords[coord] = data.coords[coord]
    return ds


def compute_mrtws(data, rule):
    """
    Compute terrestrial water storage (mrtws).

    Sum of all water stores: soil moisture (4 layers) + snow + skin reservoir.
    HTESSEL layer thicknesses: 0.07, 0.21, 0.72, 1.89 m.
    """
    mrtws = (
        1000.0 * (data["swvl1"] * 0.07 + data["swvl2"] * 0.21 + data["swvl3"] * 0.72 + data["swvl4"] * 1.89)
        + data["sd"] * 1000.0
        + data["src"] * 1000.0
    )
    mrtws.attrs["units"] = "kg m-2"
    mrtws.name = rule.model_variable

    ds = mrtws.to_dataset()
    for coord in data.coords:
        if coord not in ds.coords:
            ds.coords[coord] = data.coords[coord]
    return ds


def compute_snd(data, rule):
    """
    Compute physical snow depth from SWE and snow density.

    snd = sd * 1000 / rsn  (SWE in m water equiv → physical depth in m)
    Where rsn = 0, snd = 0 (no snow).

    Both inputs are 12-monthly OIFS-remapped FESOM fields with the same
    structure, but XIOS sometimes writes ``time_centered`` values that
    differ at the millisecond level between separate output files,
    which trips xarray's default ``join='exact'`` and raises
    ``AlignmentError``. Force coord-equality with ``join='override'``
    before the arithmetic so the time axis takes from ``sd``.
    """
    if isinstance(data, xr.Dataset):
        sd = data["sd"]
    else:
        sd = data
    rsn = _load_secondary_mf(rule, "second_input_path", "second_input_pattern", "second_variable")
    sd, rsn = xr.align(sd, rsn, join="override")

    snd = xr.where(rsn > 0, sd * 1000.0 / rsn, 0.0)
    snd.attrs["units"] = "m"
    snd.name = rule.model_variable

    ds = snd.to_dataset()
    for coord in sd.coords:
        if coord not in ds.coords:
            ds.coords[coord] = sd.coords[coord]
    return ds


def sum_lpjguess_monthly_files(data, rule):
    """
    Load and sum multiple LPJ-GUESS monthly .out files.

    For variables like c3PftFrac that are the sum of multiple output files
    (grassFracC3 + treeFracBdlDcd + treeFracBdlEvg + treeFracNdlDcd + treeFracNdlEvg).

    Primary input (data) is already loaded (first file).
    Rule attributes:
      - additional_files: comma-separated list of additional .out filenames
        e.g. "treeFracBdlDcd_monthly.out,treeFracBdlEvg_monthly.out,..."
      - lpjg_data_path: base path to LPJ-GUESS output
      - additional_pattern_prefix: glob prefix for period dirs (default: "*/run1/")
    """
    lpjg_path = rule.get("lpjg_data_path")
    additional = rule.get("additional_files", "")
    prefix = rule.get("additional_pattern_prefix", "*/run1/")

    if not additional or not lpjg_path:
        return data

    # data is an xr.Dataset from load_lpjguess_monthly; extract the single variable
    var_names = [v for v in data.data_vars if v not in data.coords]
    result = data[var_names[0]]

    import cftime
    import pandas as pd

    for filename in additional.split(","):
        filename = filename.strip()
        if not filename:
            continue
        file_pattern = _os.path.join(lpjg_path, prefix, filename)
        files = _lpjguess_files_for_years(sorted(_glob.glob(file_pattern)), rule)
        if not files:
            logger.warning(f"No files matching {file_pattern}, skipping")
            continue
        # Read with the same logic as load_lpjguess_monthly
        frames = []
        for f in files:
            df = pd.read_csv(f, sep=r"\s+")
            frames.append(df)
        df_all = pd.concat(frames, ignore_index=True)

    # Year filter: pycmor's --year-start/--year-end CLI flags propagate
    # to rule.year_start / rule.year_end via core/overrides.py. LPJ-GUESS
    # .out files hold every year inline, so filtering at the dataframe
    # level here is the only way to keep cmorized output from leaking
    # non-requested years (cli57 emitted 152 monthly files per year of
    # source data). No-op when neither bound is set.
    _ys = getattr(rule, "year_start", None)
    _ye = getattr(rule, "year_end", None)
    if _ys is not None or _ye is not None:
        _lo = _ys if _ys is not None else int(df_all["Year"].min())
        _hi = _ye if _ye is not None else int(df_all["Year"].max())
        df_all = df_all[(df_all["Year"] >= _lo) & (df_all["Year"] <= _hi)].reset_index(drop=True)
        if df_all.empty:
            raise ValueError(f"LPJ-GUESS loader: no rows in [{_lo}, {_hi}] for rule {getattr(rule, 'name', '?')}")

        years = sorted(df_all["Year"].unique())
        month_cols = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
        time_vals = []
        data_list = []
        for yr in years:
            yr_df = df_all[df_all["Year"] == yr].sort_values(["Lat", "Lon"], ascending=[False, True])
            for mi, mcol in enumerate(month_cols):
                time_vals.append(cftime.DatetimeProlepticGregorian(int(yr), mi + 1, 15))
                data_list.append(yr_df[mcol].values)
        arr = np.array(data_list)
        da = xr.DataArray(
            arr,
            dims=["time", "ncells"],
            coords={"time": time_vals},
        )
        result = result + da

    out_name = rule.get("output_variable", var_names[0])
    result.attrs = data[var_names[0]].attrs.copy()
    result.name = out_name
    ds_out = result.to_dataset()
    for coord in data.coords:
        if coord not in ds_out.coords:
            ds_out.coords[coord] = data.coords[coord]
    return ds_out


def compute_mrsow(data, rule):
    """
    Compute total soil wetness as fraction of saturation.

    mrsow = (swvl1*d1 + swvl2*d2 + swvl3*d3 + swvl4*d4) /
            (porosity * (d1 + d2 + d3 + d4))

    HTESSEL layer thicknesses: d1=0.07, d2=0.21, d3=0.72, d4=1.89 m.
    HTESSEL porosity varies by soil type but a representative global
    average is ~0.472 (loam).

    Rule attributes:
      - porosity: soil porosity (default: 0.472, HTESSEL loam)
    """
    porosity = float(rule.get("porosity", 0.472))
    d1, d2, d3, d4 = 0.07, 0.21, 0.72, 1.89
    total_depth = d1 + d2 + d3 + d4

    # Weighted average volumetric soil moisture
    swvl_avg = (data["swvl1"] * d1 + data["swvl2"] * d2 + data["swvl3"] * d3 + data["swvl4"] * d4) / total_depth

    result = swvl_avg / porosity
    # Clip to [0, 1]
    result = result.clip(0.0, 1.0)
    result.attrs = {"units": "1", "long_name": "Total Soil Wetness"}
    result.name = rule.model_variable

    ds = result.to_dataset()
    for coord in data.coords:
        if coord not in ds.coords:
            ds.coords[coord] = data.coords[coord]
    return ds


def select_southern_hemisphere(data, rule):
    """
    Select Southern Hemisphere subset (south of 30S).

    For CMIP7 variables with region=30S-90S (e.g., orogSouth30, tasSouth30).
    Selects latitudes <= -30.
    """
    lat_name = None
    for name in ["lat", "latitude", "nav_lat"]:
        if name in data.coords:
            lat_name = name
            break
    if lat_name is None:
        raise ValueError("Cannot find latitude coordinate in data")
    lat = data[lat_name]
    if lat.ndim == 1:
        # On a reduced/unstructured grid latitude is lat(cell), not an
        # indexed dimension. Label selection on "lat" then fails (and must
        # not select longitude independently from its paired latitude).
        dim = lat.dims[0]
        return data.isel({dim: np.asarray(lat.values <= -30.0)})
    if lat.ndim == 2:
        # A curvilinear mask is not necessarily rectangular. Keep its
        # geometry and mask out-of-region cells rather than invent points.
        return data.where(lat <= -30.0, drop=True)
    raise ValueError(f"Expected one- or two-dimensional latitude, got {lat.dims}")


def compute_sftgif(data, rule):
    """
    Compute glacier fraction from IFS vegetation type fields.

    IFS vegetation type 12 = "Ice Caps and Glaciers" (BATS classification).
    sftgif = cvl * (tvl == 12) * 100 + cvh * (tvh == 12) * 100

    Input data should contain tvl, tvh, cvl, cvh fields.
    """
    tvl = data["tvl"]
    tvh = data["tvh"]
    cvl = data["cvl"]
    cvh = data["cvh"]

    # Vegetation type 12 = Ice Caps and Glaciers
    glacier = cvl * (tvl == 12).astype(float) + cvh * (tvh == 12).astype(float)
    result = glacier * 100.0  # fraction → percent

    result.attrs = {"units": "%", "long_name": "Fraction of Grid Cell Covered with Glacier"}
    result.name = rule.model_variable

    ds = result.to_dataset()
    for coord in data.coords:
        if coord not in ds.coords:
            ds.coords[coord] = data.coords[coord]
    return ds


# HTESSEL field capacity lookup table (Van Genuchten parameters per soil type)
# Soil types 1-7 from IFS documentation, field capacity as volumetric fraction
# Legacy approximate table. Reviewed LR recipes supply the actual model-derived
# Van Genuchten field capacity instead of using these generic values.
_HTESSEL_FIELD_CAPACITY = {
    1: 0.242,  # Coarse (sand)
    2: 0.346,  # Medium (loam)
    3: 0.382,  # Medium fine (clay loam)
    4: 0.448,  # Fine (clay)
    5: 0.310,  # Very fine (silty clay)
    6: 0.370,  # Organic
    7: 0.420,  # Tropical organic
}


def compute_mrsofc(data, rule):
    """
    Compute soil field capacity from IFS soil type.

    Reviewed LR recipes supply field-capacity fractions reconstructed from
    the active HTESSEL parameters, plus the actual soil-column depth.
    Categorical soil types must remain integers. Other recipes retain the
    legacy approximate lookup until their model parameters are reviewed.

    mrsofc = theta_fc * total_depth * rho_water
           = theta_fc * 2.89 * 1000 (kg m-2)

    Input data should contain 'slt' (soil type, integer 1-7).
    """
    slt = data["slt"]
    total_depth = float(rule.get("soil_column_depth_m",0.07 + 0.21 + 0.72 + 1.89))
    reviewed=rule.get("field_capacity_theta_by_soil_type")
    table=({int(k):float(v) for k,v in reviewed.items()} if reviewed is not None else _HTESSEL_FIELD_CAPACITY)
    if reviewed is not None:
        if bool((slt.notnull() & (abs(slt-np.round(slt))>1e-6)).any()):
            raise ValueError("Categorical soil types were interpolated; field capacity cannot be reconstructed by rounding")
        if bool((slt.notnull() & ~np.round(slt).isin(list(table))).any()):
            raise ValueError("Unreviewed soil type in field-capacity source")

    # Map soil type to field capacity
    theta_fc = xr.full_like(slt,np.nan,dtype=float) if reviewed is not None else xr.zeros_like(slt,dtype=float)
    for stype, fc in table.items():
        theta_fc = xr.where(np.round(slt) == stype, fc, theta_fc)

    result = theta_fc * total_depth * 1000.0  # m3/m3 * m * kg/m3 → kg/m2

    result.attrs = {
        "units": "kg m-2",
        "long_name": "Soil Moisture at Field Capacity",
    }
    result.name = rule.model_variable

    ds = result.to_dataset()
    for coord in data.coords:
        if coord not in ds.coords:
            ds.coords[coord] = data.coords[coord]
    return ds


# HTESSEL root fractions (srfrootfr_mod.F90, Zeng et al. 1998 table). Types
# 8, 12, 14, 15 and 20 are redefined to root in soil layer 1 only; every other
# type gets PROOTF(4) = 1 - sum(layers 1-3) > 0, so its roots reach the bottom
# of soil layer 4. The four layers are 0.07, 0.21, 0.72 and 1.89 m thick
# (sussoil_mod.F90).
_HTESSEL_TOP_LAYER_ONLY_TYPES = (8, 12, 14, 15, 20)
_HTESSEL_TOP_LAYER_DEPTH = 0.07
_HTESSEL_SOIL_COLUMN_DEPTH = 0.07 + 0.21 + 0.72 + 1.89


def compute_rootd(data, rule):
    """
    Maximum depth from which HTESSEL roots extract soil water.

    HTESSEL takes transpiration from the low- and high-vegetation tiles
    through the root fractions of their vegetation types. A vegetated type
    has a nonzero root fraction in soil layer 4, so its roots reach the
    bottom of the column at 2.89 m. Types 8, 12, 14, 15 and 20 root in layer 1
    only (0.07 m), which is also the only layer the bare-soil tile evaporates
    from.

    A cell gets 2.89 m when, in any time step of the input, its low or high
    vegetation tile has nonzero cover and a type other than those five; it
    gets 0.07 m otherwise. Type 0 means the tile has no vegetation type. In
    AWI-ESM3 LPJ-GUESS updates tvl/tvh/cvl/cvh during the run, so the fx
    value is the maximum over the input year, and a monthly mean type that
    is not an integer (the type changed within the month) counts as rooted
    in layer 4 unless it equals one of the five top-layer types.

    With ``slt`` in the input, cells without HTESSEL soil (slt == 0) are
    missing, as the "where land" cell method asks.

    Input data should contain tvl, tvh, cvl, cvh fields, optionally slt.
    """
    tvl = data["tvl"]
    time_dims = [d for d in tvl.dims if d.startswith("time")]

    def _rooted_to_layer4(vtype, cover):
        top_only = xr.zeros_like(vtype, dtype=bool)
        for t in _HTESSEL_TOP_LAYER_ONLY_TYPES:
            top_only = top_only | (abs(vtype - t) < 1e-3)
        return (cover > 0) & (vtype >= 0.5) & ~top_only

    deep = _rooted_to_layer4(tvl, data["cvl"]) | _rooted_to_layer4(data["tvh"], data["cvh"])
    if time_dims:
        deep = deep.any(time_dims)
    result = xr.where(deep, _HTESSEL_SOIL_COLUMN_DEPTH, _HTESSEL_TOP_LAYER_DEPTH)
    if "slt" in data:
        soil = data["slt"].max(time_dims) if time_dims else data["slt"]
        result = result.where(soil > 0)
    # Every time step carries the same fx value; the save takes the first.
    result = result.broadcast_like(tvl).transpose(*tvl.dims)

    result.attrs = {"units": "m", "long_name": "Maximum Root Depth"}
    result.name = rule.model_variable

    ds = result.to_dataset()
    for coord in data.coords:
        if coord not in ds.coords:
            ds.coords[coord] = data.coords[coord]
    return ds


# ============================================================
# CAP7 atmosphere steps
# ============================================================


def compute_rtmt(data, rule):
    """
    Compute net downward radiative flux at top of model.

    rtmt = rsdt - rsut - rlut

    where:
      rsdt = downwelling shortwave at TOA
      rsut = upwelling shortwave at TOA
      rlut = outgoing longwave at TOA (OLR)

    The earlier formula ``(rsdt - rsut) + (rlds - rlus)`` mixed TOA
    shortwave with surface longwave, which is not physically the TOA
    radiation balance. CMIP variable definition for ``rtmt`` is the
    standard TOA net flux given by the formula above. ``rlut`` is
    available in OIFS XIOS output (atmos_{day,mon}_rlut_*.nc).

    Primary input (data) should be a Dataset containing rsdt, rsut,
    and rlut from the monthly XIOS output.
    """
    rsdt = data["rsdt"]
    rsut = data["rsut"]
    rlut = data["rlut"]

    result = rsdt - rsut - rlut
    result.attrs = {
        "units": "W m-2",
        "standard_name": "net_downward_radiative_flux_at_top_of_atmosphere_model",
        "long_name": "Net Downward Radiative Flux at Top of Model",
    }
    result.name = rule.model_variable
    return result.to_dataset()


def regrid_oifs_to_fesom(data, rule):
    """
    Interpolate OIFS data from a reduced-Gaussian grid (flat 1D lat/lon
    where each (lat[i], lon[i]) is one node) onto FESOM unstructured nodes
    via nearest-neighbor on the unit sphere.

    Both source and target are unstructured — there is no rectilinear lat/lon
    intermediate. We build a KDTree on the source-grid Cartesian (x,y,z)
    points and query nearest-neighbor for each FESOM node. KDTree indices
    are cached via joblib (one set per (source-grid-id, mesh-id) pair) so
    repeated rules pay the build cost once.

    Suitable for smooth fields (radiation fluxes, sublimation, etc.). For
    fields with sharp gradients consider a barycentric/linear interpolant.

    Rule attributes:
      - grid_file: path to FESOM mesh.nc (required; contains 'lon'/'lat' node coords)
      - fesom_node_dim: name of node dimension in output (default: 'nod2')
      - regrid_cache_dir: dir to cache KDTree indices (optional)
    """
    import hashlib
    import os.path as _osp

    import joblib as _joblib
    from scipy.spatial import cKDTree as _cKDTree

    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError("Rule must specify 'grid_file' for regrid_oifs_to_fesom")

    node_dim = rule.get("fesom_node_dim", "nod2")
    cache_dir = rule.get("regrid_cache_dir")

    mesh = xr.open_dataset(grid_file)
    fesom_lon = mesh[next(n for n in ("lon", "longitude") if n in mesh)].values
    fesom_lat = mesh[next(n for n in ("lat", "latitude") if n in mesh)].values
    mesh.close()

    src_lat = data.coords[next(n for n in ("lat", "latitude") if n in data.coords)].values
    src_lon = data.coords[next(n for n in ("lon", "longitude") if n in data.coords)].values
    if src_lat.shape != src_lon.shape:
        raise ValueError(
            f"regrid_oifs_to_fesom expects flat src lat/lon of equal length "
            f"(reduced-Gaussian style); got lat={src_lat.shape} lon={src_lon.shape}"
        )

    # Cartesian unit-sphere coords for KDTree (avoids longitude wrap pathology)
    def _to_xyz(lon_deg, lat_deg):
        lon = np.radians(lon_deg)
        lat = np.radians(lat_deg)
        return np.stack([np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)], axis=-1)

    inds = None
    if cache_dir:
        key = hashlib.md5(
            (str(src_lat.shape) + str(grid_file) + f"{src_lat[0]:.4f}_{src_lat[-1]:.4f}").encode()
        ).hexdigest()
        cache_file = _osp.join(cache_dir, f"oifs_to_fesom_inds_{key}.joblib")
        if _osp.exists(cache_file):
            inds = _joblib.load(cache_file)
    if inds is None:
        tree = _cKDTree(_to_xyz(src_lon, src_lat))
        _, inds = tree.query(_to_xyz(fesom_lon, fesom_lat), k=1)
        if cache_dir:
            _os.makedirs(cache_dir, exist_ok=True)
            _joblib.dump(inds, cache_file)

    # OIFS-via-XIOS files use ``time_counter`` (and sometimes ``time_centered``)
    # rather than ``time``; accept any of the conventional names so callers
    # don't have to declare ``time_dimname:`` for every regrid rule.
    time_dim = next(
        (n for n in ("time", "time_counter", "time_centered", "valid_time", "t") if n in data.dims),
        None,
    )
    # Identify the source spatial dimension (the one we're gathering along).
    # OIFS XIOS uses ``cell``; older flatten-only paths might have ``ncells``.
    source_dim = next(
        (n for n in data.dims if n not in (time_dim,) and data.sizes[n] == src_lat.shape[0]),
        None,
    )
    if source_dim is None:
        # Fallback: use the trailing dim, the same axis the legacy
        # ``data.values[..., inds]`` indexed.
        source_dim = data.dims[-1]
    # Lazy gather via xarray-style fancy indexing — returns a dask-backed
    # DataArray when ``data`` is dask-backed (typical for load_mfdataset). The
    # earlier ``data.values[..., inds]`` materialised the full (T, N_fesom)
    # output up-front (~110 GB for hourly TCo319 → DARS 3.1M nodes), reliably
    # OOM-ing 16 GB workers. Streaming via isel keeps memory at one chunk's
    # worth.
    indexer = xr.DataArray(inds, dims=[node_dim])
    result = data.isel({source_dim: indexer})
    if time_dim is not None and time_dim in result.dims:
        result = result.transpose(time_dim, node_dim)
        # Force ``chunk({time: 1})`` after the regrid so downstream steps
        # (mask_where_no_seaice + timeavg + save_dataset) operate on
        # ~12 MB chunks instead of the inherited ~300 MB chunks. Without
        # this, two concurrent OIFS-regrid rules amplify chunk size
        # through ``where(mask)`` and timeavg accumulation buffers to
        # tens of GB per worker, OOM-ing the 256 GB cgroup. Per-timestep
        # chunking caps peak memory and stays dask-lazy (no algorithmic
        # change). cli26 lrcs_seaice_02 OOM motivated this.
        if hasattr(result, "chunks") and result.chunks is not None:
            result = result.chunk({time_dim: 1})
    result.name = data.name
    # ``isel`` preserves attrs, but be explicit in case of edge cases.
    if not result.attrs:
        result.attrs = dict(data.attrs)
    # The isel above drops the source-grid lat/lon coords (they were on
    # the now-removed ``source_dim``). Attach the FESOM target lat/lon
    # on the new node_dim so the written file has lat(nod2)/lon(nod2)
    # — matching the pure-FESOM hxy-si siblings (simass etc.) and the
    # CMIP7 ``dimensions: longitude latitude time`` requirement. Without
    # this, external tools (ushow, Panoply, ncview) can't render the
    # field, and per-file sanity-check maps fall back to the
    # _find_sibling_latlon workaround.
    result = result.assign_coords(
        {
            "lat": (node_dim, fesom_lat),
            "lon": (node_dim, fesom_lon),
        }
    )
    # Drop OIFS auxiliary time coords. XIOS files carry ``time_centered`` /
    # ``time_instant`` (plus their *_bounds twins) alongside the renamed
    # ``time`` (== old time_counter). Both reference dim ``time`` but with
    # different label values (HH:30 vs HH:00). Downstream xarray alignment
    # walks all coords sharing the dim and trips on the apparent duplicate
    # index. The legacy materialise-via-.values path implicitly dropped
    # them; the lazy-isel path preserves them, so we drop explicitly.
    for aux in (
        "time_centered",
        "time_instant",
        "time_centered_bounds",
        "time_instant_bounds",
        "time_counter_bounds",
        "time_bounds",
    ):
        if aux in result.coords or aux in getattr(result, "variables", {}):
            result = result.drop_vars(aux, errors="ignore")
    return result


def regrid_regular_to_fesom(data, rule):
    """
    Interpolate data from a regular lat/lon grid onto FESOM unstructured nodes.

    Reads FESOM node coordinates from rule.grid_file and uses bilinear
    interpolation (scipy RegularGridInterpolator) to map each timestep.

    Rule attributes:
      - grid_file: path to FESOM mesh.nc (required, contains 'lon'/'lat' node coords)
      - fesom_node_dim: name of node dimension in output (default: 'nod2')
    """
    from scipy.interpolate import RegularGridInterpolator

    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError("Rule must specify 'grid_file' for regrid_regular_to_fesom")

    node_dim = rule.get("fesom_node_dim", "nod2")

    # Read FESOM node coordinates from mesh.nc
    mesh = xr.open_dataset(grid_file)
    fesom_lon = None
    fesom_lat = None
    for name in ["lon", "longitude"]:
        if name in mesh:
            fesom_lon = mesh[name].values
            break
    for name in ["lat", "latitude"]:
        if name in mesh:
            fesom_lat = mesh[name].values
            break
    mesh.close()
    if fesom_lon is None or fesom_lat is None:
        raise ValueError(f"Cannot find lon/lat in grid_file: {grid_file}")

    # Identify source grid coordinate names and dims
    src_lat = src_lon = src_lat_dim = src_lon_dim = None
    for name in ["lat", "latitude"]:
        if name in data.coords:
            src_lat = data.coords[name].values
            src_lat_dim = name
            break
    for name in ["lon", "longitude"]:
        if name in data.coords:
            src_lon = data.coords[name].values
            src_lon_dim = name
            break
    if src_lat is None or src_lon is None:
        raise ValueError(f"Cannot find lat/lon coords in data. Available: {list(data.coords)}")

    # Normalise FESOM lons to match the source grid range
    if src_lon.max() > 180:
        # source is 0..360
        fesom_lon_q = fesom_lon % 360.0
    else:
        # source is -180..180
        fesom_lon_q = ((fesom_lon + 180.0) % 360.0) - 180.0

    query_pts = np.column_stack([fesom_lat, fesom_lon_q])

    def _interp_timestep(arr2d):
        interp = RegularGridInterpolator(
            (src_lat, src_lon),
            arr2d,
            method="linear",
            bounds_error=False,
            fill_value=np.nan,
        )
        return interp(query_pts).astype(np.float32)

    # Apply interpolation over time. Accept conventional time-dim aliases (XIOS
    # ``time_counter`` etc.) so the step doesn't silently broadcast against the
    # source grid when the rule omits ``time_dimname:``.
    time_dim = next(
        (n for n in ("time", "time_counter", "time_centered", "valid_time", "t") if n in data.dims),
        None,
    )
    if time_dim is None:
        result_np = _interp_timestep(data.values)
        result = xr.DataArray(result_np, dims=[node_dim], attrs=data.attrs)
    else:
        slices = [_interp_timestep(data.isel({time_dim: t}).values) for t in range(len(data[time_dim]))]
        result = xr.DataArray(
            np.array(slices),
            dims=[time_dim, node_dim],
            coords={time_dim: data[time_dim]},
            attrs=data.attrs,
        )

    result.name = data.name
    return result


def mask_where_no_seaice(data, rule):
    """
    Mask data to NaN wherever there is no sea ice (a_ice == 0).

    Loads FESOM sea ice concentration via the standard path/pattern
    triplet and sets data values to NaN at all FESOM nodes where a_ice
    is zero, matching by time coordinate.

    Rule attributes:
      - aice_path: directory containing a_ice files
      - aice_pattern: regex matching FESOM a_ice filenames
        (e.g. ``a_ice\\.fesom\\..*\\.nc``)
      - aice_variable: variable name (default: 'a_ice')
      - fesom_node_dim: name of node dimension (default: 'nod2')
    """
    node_dim = rule.get("fesom_node_dim", "nod2")
    a_ice = _load_secondary_mf(rule, "aice_path", "aice_pattern", "aice_variable")

    # Align time coordinates: broadcast a_ice onto data's time grid via
    # nearest-neighbour. Use `reindex` rather than `sel`: `sel(..., method=
    # 'nearest')` keeps the *source*'s time values on the result, so
    # querying 8760 hourly timestamps against 365 daily a_ice rows produces
    # 8760 rows with the original 365 daily timestamps repeated 24x — i.e.
    # a_ice.time becomes non-unique, and the subsequent `data.where(mask)`
    # internal align fails with "(pandas) index has duplicate values".
    # Same mechanism collapses 12 monthly data + 12 sel'd-daily a_ice down
    # to 7 in the inner-join when the timestamps don't bit-match (sbl_seaice).
    # `reindex` rewrites the time coord to the requested values, so the
    # post-alignment a_ice.time is identical to data.time and `where` is a
    # no-op on the time axis. (DESIGN_PROPOSAL_recipe_failures_post_cli.md
    # §3.4 / §3.5: F4 + F5)
    time_dim = "time"
    if time_dim in data.dims and time_dim in a_ice.dims:
        a_ice = a_ice.reindex({time_dim: data[time_dim]}, method="nearest")
        # Match a_ice's time chunks to data's so the subsequent `where()` is
        # element-wise per chunk and stays dask-lazy. Without this, reindex
        # onto an 8760-hour grid produces a single big chunk for a_ice; when
        # `where` then broadcasts data (chunked) against a_ice (one chunk),
        # dask materializes an 8760 x N_nodes intermediate per worker — at
        # HR (3.15M nodes) that's ~100 GB across 9 concurrent F4 rules,
        # which spills, IO-contends on scratch, and live-locks all 4
        # workers. Chunk-matched `where` keeps peak ~chunk-sized.
        if hasattr(data, "chunks") and data.chunks is not None and time_dim in data.dims:
            time_idx = data.dims.index(time_dim)
            time_chunks = data.chunks[time_idx]
            if time_chunks:
                a_ice = a_ice.chunk({time_dim: time_chunks})

    # F4 instrumentation (DESIGN_PROPOSAL_recipe_failures_post_cli.md §3.4):
    # the duplicate-pandas-index error from data.where(mask) below has an
    # under-evidenced root cause hypothesis (OIFS aux time coords promoted
    # to indexes). Log indexes + uniqueness so the next run definitively
    # confirms or rejects. Drop these prints once F4 is closed.
    rule_name = rule.get("name", "?") if hasattr(rule, "get") else "?"
    try:
        data_t_unique = data[time_dim].to_index().is_unique if time_dim in data.coords else "no-coord"
        a_ice_t_unique = a_ice[time_dim].to_index().is_unique if time_dim in a_ice.coords else "no-coord"
        # Use logger.warning so it shows up in the user-facing log even with
        # the stdlib logging default WARNING level (custom_steps.py uses
        # stdlib `logging`, not loguru — INFO would be filtered).
        logger.warning(
            f"F4-INSTRUMENT mask_where_no_seaice [{rule_name}]: "
            f"data.indexes={list(data.indexes)} "
            f"data.coords={list(data.coords)} "
            f"data.{time_dim}.size={data.sizes.get(time_dim, '?')} "
            f"data.{time_dim}.is_unique={data_t_unique} "
            f"a_ice.{time_dim}.size={a_ice.sizes.get(time_dim, '?')} "
            f"a_ice.{time_dim}.is_unique={a_ice_t_unique}"
        )
    except Exception as _exc:
        logger.warning(f"F4-INSTRUMENT mask_where_no_seaice [{rule_name}]: instrumentation failed: {_exc}")

    # Mask: set to NaN where a_ice == 0 (no sea ice)
    mask = a_ice > 0  # True where sea ice present
    if hasattr(data, "name"):
        result = data.where(mask)
        result.name = data.name
    else:
        result = data.where(mask)

    return result


_YEAR_FILE = _re.compile(r"_(\d{4})-(\d{4})\.nc$")


def _sibling_stream(rule, stream):
    """``<dir>/<stream>_<Y>-<Y>.nc`` next to the rule's first OpenIFS input.

    OpenIFS XIOS writes one file per stream and year into one directory, so a
    mask stream of the same year sits next to the product's own input.
    """
    for collection in rule.inputs:
        for f in collection.files:
            f = pathlib.Path(f)
            m = _YEAR_FILE.search(f.name)
            if m:
                path = f.with_name(f"{stream}_{m[1]}-{m[2]}.nc")
                if not path.is_file():
                    raise FileNotFoundError(f"{rule.get('name')}: mask stream {path} is missing")
                return path
    raise ValueError(f"{rule.get('name')}: no OpenIFS input named <stream>_<year>-<year>.nc to find {stream} next to")


def _on_horizontal(data, mask):
    """``data`` where ``mask``; the mask's shape picks the horizontal dimension(s)."""
    mask = np.asarray(mask, dtype=bool)
    sample = data if isinstance(data, xr.DataArray) else data[max(data.data_vars, key=lambda k: data[k].ndim)]
    if mask.ndim == 1:
        dims = [d for d in sample.dims if sample.sizes[d] == mask.size]
    else:
        dims = list(sample.dims[-mask.ndim :])
        if tuple(sample.sizes[d] for d in dims) != mask.shape:
            dims = []
    if len(dims) != mask.ndim:
        raise ValueError(f"A mask of shape {mask.shape} does not fit dimensions {dict(sample.sizes)}")
    keep = xr.DataArray(mask, dims=dims)
    if isinstance(data, xr.Dataset):
        # time_bnds and the other variables without these dimensions stay as they are
        return data.assign({k: v.where(keep) for k, v in data.data_vars.items() if set(dims) <= set(v.dims)})
    result = data.where(keep)
    result.name = data.name
    return result


def openifs_land(rule, shape):
    """OpenIFS land as a boolean array of ``shape`` (the horizontal shape of the data).

    Native TCo cells: soil type ``slt`` > 0, which is exactly ``lsm > 0.5`` (checked on
    TCo319: all 421120 cells agree with ICMGGawi3INIT). Resolved lakes with
    ``lsm <= 0.5`` (44 cells) are not land, as in the published sftlf. Regular grid:
    the remapped ``lsm`` > 0.5, the field sftlf is made from.
    """
    if len(shape) == 2:
        path, name, test = _sibling_stream(rule, "atm_remapped_1m_lsm"), "lsm", lambda a: a > 0.5
    else:
        path, name, test = _sibling_stream(rule, "atmos_mon_land_static_slt"), "slt", lambda a: a > 0
    with xr.open_dataset(path, decode_times=False) as ds:
        field = ds[name].values
    field = field[0] if field.ndim > len(shape) else field
    if field.shape != tuple(shape):
        raise ValueError(f"{path.name}: {name} has shape {field.shape}, the data {tuple(shape)}")
    return test(np.nan_to_num(field.astype(np.float64), nan=0.0))


def mask_to_openifs_land(data, rule):
    """Missing outside OpenIFS land for products requested ``where land`` (branding ``*-lnd``).

    The OpenIFS land streams cover every cell, mostly with zeros over the sea, but
    the request is ``area: mean where land`` (LR review F64, 2026-11-30). Values on
    land are not changed. Other brandings pass through, so the step can sit in a
    pipeline shared with them.
    """
    parts = str(rule.get("compound_name", "")).split(".")
    if len(parts) < 3 or not parts[2].endswith("-lnd"):
        return data
    sample = data if isinstance(data, xr.DataArray) else data[max(data.data_vars, key=lambda k: data[k].ndim)]
    if "lat" in sample.dims and "lon" in sample.dims:
        shape = (sample.sizes["lat"], sample.sizes["lon"])
    else:
        horizontal = [d for d in sample.dims if d not in ("time", "time_counter") and sample.sizes[d] > 1000]
        if len(horizontal) != 1:
            raise ValueError(f"{rule.get('name')}: cannot tell the horizontal dimension of {dict(sample.sizes)}")
        shape = (sample.sizes[horizontal[0]],)
    return _on_horizontal(data, openifs_land(rule, shape))


def mask_where_no_snow(data, rule):
    """Missing on days without snow (``area: time: mean where snow``), for ``snow_mask_stream`` rules.

    The daily OpenIFS snow water equivalent of the same year decides: a day counts
    as snow-covered where its mean is positive (LR review F65). Without this, tsn
    and ts on land held 273.16 K on snow-free land. Values on snow are not changed.
    """
    stream = rule.get("snow_mask_stream")
    if not stream:
        return data
    path = _sibling_stream(rule, stream)
    with xr.open_dataset(path, use_cftime=True) as ds:
        name = rule.get("snow_mask_variable", "sd")
        snow = ds[name].load()
    time = next(d for d in snow.dims if d.startswith("time"))
    if "time" not in data.dims or data.sizes["time"] != snow.sizes[time]:
        raise ValueError(f"{path.name} has {snow.sizes[time]} days; the data {dict(data.sizes)}")

    def ymd(values):
        import pandas as pd

        return [
            (t.year, t.month, t.day) for t in (pd.Timestamp(v) if isinstance(v, np.datetime64) else v for v in values)
        ]

    days, have = ymd(snow[time].values), ymd(data["time"].values)
    if days != have:
        raise ValueError(f"{path.name}: days {days[0]}..{days[-1]} do not match the data {have[0]}..{have[-1]}")
    horizontal = [d for d in snow.dims if d != time]
    sample = data if isinstance(data, xr.DataArray) else data[max(data.data_vars, key=lambda k: data[k].ndim)]
    target = [d for d in sample.dims if d != "time" and sample.sizes[d] == snow.sizes[horizontal[0]]]
    if len(horizontal) != 1 or len(target) != 1:
        raise ValueError(f"A snow field of {dict(snow.sizes)} does not fit {dict(sample.sizes)}")
    # OpenIFS keeps a numerical residue of snow on most land: on HR TCo319 in
    # 1953, sd <= 1e-8 m on about 320000 of every 435000 land cell-days, and
    # tsns holds its 273.16 K placeholder on 99.8-100 % of them. Above 1e-8 m
    # the placeholder share drops (60-84 %, then 5 % beyond 1 mm, thin snow
    # melting at 0 C). HR sets snow_mask_threshold: 1.0e-8 (m water equivalent).
    threshold = float(rule.get("snow_mask_threshold", 0.0))
    keep = xr.DataArray(np.nan_to_num(snow.values, nan=0.0) > threshold, dims=("time", target[0]))
    keep = keep.assign_coords(time=data["time"].values)
    if isinstance(data, xr.Dataset):
        return data.assign({k: v.where(keep) for k, v in data.data_vars.items() if set(keep.dims) <= set(v.dims)})
    result = data.where(keep)
    result.name = data.name
    return result


def _mean_on_time_axis_of(field, target, time_dim="time"):
    """Average ``field`` over each record period of ``target`` (daily a_ice onto monthly data).

    Records are matched by calendar month (monthly target) or day (daily
    target). A target record with no source record raises; nothing is filled.
    """
    if field.sizes.get(time_dim) == target.sizes.get(time_dim) and np.array_equal(
        field[time_dim].values, target[time_dim].values
    ):
        return field
    monthly = target.sizes[time_dim] <= 12 * len(set(target[time_dim].dt.year.values.tolist()))

    def key(da):
        year, month = da[time_dim].dt.year, da[time_dim].dt.month
        return year * 100 + month if monthly else (year * 100 + month) * 100 + da[time_dim].dt.day

    reduced = field.assign_coords(_period=key(field)).groupby("_period").mean(time_dim)
    wanted = key(target).values
    missing = set(wanted.tolist()) - set(reduced["_period"].values.tolist())
    if missing:
        raise ValueError(f"No sea-ice concentration for records {sorted(missing)[:3]}")
    reduced = reduced.sel(_period=wanted).rename({"_period": time_dim})
    return reduced.assign_coords({time_dim: target[time_dim].values})


def combine_with_ice_concentration(data, rule):
    """Multiply or divide a field by sea-ice concentration on the field's own time axis.

    ``ice_concentration_operation``:
      - ``multiply``: grid-cell mean of a flux that acts on the ice-covered part
        only (snowfall onto ice, ``prec_snow * A``).
      - ``divide``: fraction of the ice surface from a grid-cell fraction
        (melt-pond area ``apnd / A``); NaN where A is 0.
    With ``ice_concentration_mask`` the result is NaN where the period-mean A is
    0 (cell_methods ``where sea_ice``). a_ice is read from ``aice_path`` /
    ``aice_pattern`` and averaged to the field's records first, so a monthly
    field is combined with the monthly mean of daily concentration.
    """
    op = rule.get("ice_concentration_operation")
    # Days without ice are missing in a_ice and count as 0 in its mean.
    a_ice = _load_secondary_mf(rule, "aice_path", "aice_pattern", "aice_variable").fillna(0.0)
    a_ice = _mean_on_time_axis_of(a_ice, data)
    if op == "multiply":
        result = data * a_ice
    elif op == "divide":
        result = data / a_ice.where(a_ice > 0)
    else:
        raise ValueError(f"ice_concentration_operation must be multiply or divide, not {op!r}")
    if rule.get("ice_concentration_mask", False):
        result = result.where(a_ice > 0)
    result.attrs = data.attrs.copy()
    result.attrs["processing_note"] = (
        "multiplied by sea-ice concentration averaged to the same records; the product of two "
        "means differs from the mean of the product by their covariance"
        if op == "multiply"
        else "divided by sea-ice concentration averaged to the same records: the ice-area weighted "
        "mean of the per-ice fraction, sum(A*x/A)/sum(A) = mean(x)/mean(A)"
    )
    result.name = data.name
    return result


def reduce_to_ice_concentration_records(data, rule):
    """Average a sub-daily field onto the (daily) records of the a_ice stream.

    Used before regridding, so the averaging runs on the small source grid.
    The result carries the a_ice timestamps.
    """
    a_ice = _load_secondary_mf(rule, "aice_path", "aice_pattern", "aice_variable")
    result = _mean_on_time_axis_of(data, a_ice)
    result.attrs = data.attrs.copy()
    result.name = data.name
    return result


def open_water_weighted_monthly_mean(data, rule):
    """Monthly mean over the ice-free part of the cell: sum((1-A)*x)/sum(1-A).

    For cell_methods ``area: time: mean where ice_free_sea over sea``. ``data``
    must be on the records of the a_ice stream (see
    reduce_to_ice_concentration_records); NaN where the month never had open
    water. One record per month, stamped with the month's middle record.
    """
    a_ice = _load_secondary_mf(rule, "aice_path", "aice_pattern", "aice_variable")
    if not np.array_equal(a_ice["time"].values, data["time"].values):
        raise ValueError("open_water_weighted_monthly_mean: data is not on the a_ice records")
    open_water = (1.0 - a_ice.drop_vars([c for c in a_ice.coords if c not in a_ice.dims])).clip(0.0, 1.0)
    month = data["time"].dt.year * 100 + data["time"].dt.month
    weight = open_water.assign_coords(_month=month).groupby("_month").sum("time")
    total = (data * open_water).assign_coords(_month=month).groupby("_month").sum("time")
    result = (total / weight.where(weight > 0)).rename({"_month": "time"})
    keys = month.values
    stamps = [data["time"].values[np.flatnonzero(keys == k)[len(np.flatnonzero(keys == k)) // 2]]
              for k in result["time"].values]
    result = result.assign_coords(time=stamps)
    result.attrs = data.attrs.copy()
    result.attrs["processing_note"] = "monthly mean weighted by the daily open-water fraction 1 - a_ice"
    result.name = data.name
    return result


def extract_single_plevel(data, rule):
    """
    Extract a single pressure level from a multi-level dataset.

    Rule attributes:
      - model_variable: variable name in dataset (e.g. 't', 'w')
      - target_plevel: pressure level in Pa (e.g. 70000 for 700 hPa, 50000 for 500 hPa)
    """
    var = rule.model_variable
    plevel = float(rule.target_plevel)

    import xarray as xr

    da = data if isinstance(data, xr.DataArray) else data[var]
    # Find the pressure level dimension
    plev_dim = None
    for dim in da.dims:
        if "lev" in dim or "plev" in dim or "pressure" in dim:
            plev_dim = dim
            break
    if plev_dim is None:
        raise ValueError(f"Cannot find pressure level dimension in {da.dims}")

    result = da.sel({plev_dim: plevel}, method="nearest")
    result = result.drop_vars(plev_dim, errors="ignore")
    return result.to_dataset()


# ============================================================
# Basin-latitude binned diagnostics (msftmz, hfbasin, sltbasin)
# Algorithms adapted from tripyview (calc_zmoc, calc_mhflx_box_fast)
# and pyfesom2 (xmoc_data). No external dependencies required.
# ============================================================


# Internal diagnostic codes/order only, NOT a claim about IDs in a mask file.
# _load_basin_nodes decodes the file's flag_values/flag_meanings into this
# convention. In the supplied CORE3 file 10 is Southern and 11 is Arctic.
_BASIN_IDS = BASIN_IDS
_BASIN_NAMES = BASIN_NAMES
# CMIP basin axis (CMIP6_coordinate.json → 'basin') requires exactly three names.
_CMIP_BASIN_NAMES = ("atlantic_arctic_ocean", "indian_pacific_ocean", "global_ocean")
_CMIP_BASIN_AGG = {
    "atlantic_arctic_ocean": (0, 3),  # atlantic + arctic
    "indian_pacific_ocean": (1, 2),  # pacific + indian
    "global_ocean": (0, 1, 2, 3, 4),  # all
}


def _label_values(names):
    """Fixed-width bytes for a labelled axis, so xarray writes a char array.

    Python strings make xarray emit an NC_STRING variable, and the CF checker
    then reads the whole axis as one run-together string: cli109 reported
    "'atlantic_arctic_oceanindian_pacific_oceanglobal_ocean' specified by
    'basin' is not a valid region" on hfbasin and sltbasin. CMOR writes
    ``char basin(basin, strlen)``; fixed-width bytes get us the same layout.
    Worse failures are possible with NC_STRING, see ``_attach_label_axis``.
    """
    return np.array([str(n) for n in names], dtype="S")


# Subdivided basins are only meaningful north of this; south of it only global_ocean
# is reported. CMIP convention ~34°S.
_BASIN_SOUTH_CUTOFF = -34.0


def _aggregate_to_cmip_basins(binned, lat_centers, cutoff=_BASIN_SOUTH_CUTOFF):
    """Collapse 5-basin intermediate → 3 CMIP basins.

    binned: array shape (..., 5, nlat) ordered per _BASIN_NAMES.
    Returns array shape (..., 3, nlat) ordered per _CMIP_BASIN_NAMES.
    atlantic_arctic & indian_pacific → NaN south of cutoff; global_ocean untouched.
    """
    south = np.asarray(lat_centers) < cutoff
    out_shape = binned.shape[:-2] + (3, binned.shape[-1])
    out = np.zeros(out_shape, dtype=np.float64)
    for j, name in enumerate(_CMIP_BASIN_NAMES):
        idxs = list(_CMIP_BASIN_AGG[name])
        out[..., j, :] = binned[..., idxs, :].sum(axis=-2)
        if name != "global_ocean":
            out[..., j, south] = np.nan
    return out


_RHO0 = FESOM_RHO0
_CP = FESOM_VCPW / FESOM_RHO0


def _load_basin_nodes(rule):
    """Return semantic basin IDs in the diagnostic's internal convention.

    Never infer an ocean from a numeric flag alone. The mask is opened
    read-only; only the returned in-memory array is normalized.
    """
    path = rule.get("basin_mask_file")
    if path is None:
        raise ValueError("Rule must specify 'basin_mask_file'")
    with xr.open_dataset(path) as ds:
        basin = ds["basin"]
        return canonical_basin_ids(basin.values, basin.attrs.get("flag_values"), basin.attrs.get("flag_meanings"))


def _mesh_nodes(grid_file):
    """Return (lat_nodes, cell_area, depth_bnds, tri) from FESOM mesh.nc.

    tri is int64 (3, ntriags), 0-based.
    """
    m = xr.open_dataset(grid_file)
    lat = m["lat"].values
    area = m["cell_area"].values
    dbnds = m["depth_bnds"].values
    tri_raw = m["triag_nodes"].values
    m.close()
    tri = np.where(np.isfinite(tri_raw), tri_raw, 0).astype(np.int64)
    if tri.shape[0] != 3 and tri.shape[1] == 3:
        tri = tri.T
    tri = tri - 1
    return lat, area, dbnds, tri


def _elem_lat_area(lat_nodes, cell_area, tri):
    """Per-element latitude (triangle centroid), horizontal area (m²), and
    zonal width dx = area / dy_elem where dy_elem is the triangle's meridional extent (m)."""
    elem_lat = lat_nodes[tri].mean(axis=0)
    elem_area = (cell_area[tri[0]] + cell_area[tri[1]] + cell_area[tri[2]]) / 3.0
    lat_min = lat_nodes[tri].min(axis=0)
    lat_max = lat_nodes[tri].max(axis=0)
    dy_elem_m = np.maximum(np.deg2rad(lat_max - lat_min) * 6_371_000.0, 1.0)
    elem_dx = elem_area / dy_elem_m  # effective zonal width (m)
    return elem_lat, elem_area, elem_dx


def _lat_edges(dlat=1.0):
    return np.arange(-90.0, 90.0 + dlat / 2, dlat)


def _global_lat_centers(dlat=1.0):
    """Global zonal-mean latitude axis shared by msftmz, hfbasin and sltbasin.

    Cell centres sit at (k + 0.5) * dlat so the edges land on multiples of dlat
    and the bands tile -90..90 exactly: 180 bands at dlat=1.0, 360 at dlat=0.5.

    This must match tripyview's binning. calc_zmoc and calc_mhflx_box_fast use
    floor(lat/dlat)*dlat + dlat/2, so their labels fall on this same lattice and
    a reindex onto this axis aligns rather than silently producing all-NaN.
    """
    return np.arange(-90.0 + dlat / 2, 90.0, dlat)


def _basin_lat_crossing_sum(values, min_lat, max_lat, loc_basin, lat_centers, basin_ids=_BASIN_IDS):
    """Sum values over (basin, lat_bin) for elements whose [min_lat, max_lat]
    contains lat_centers[j]. Vectorized via interval-scatter + cumsum.
    values shape (..., nelem)."""
    nlat = lat_centers.size
    nb = len(basin_ids)
    lead = values.shape[:-1]
    flat_lead = int(np.prod(lead)) if lead else 1
    vals_flat = values.reshape(flat_lead, values.shape[-1])  # (L, nelem)

    # For each element, find contiguous range of lat bin indices it straddles
    lo = np.searchsorted(lat_centers, min_lat, side="left")
    hi = np.searchsorted(lat_centers, max_lat, side="right")  # exclusive
    # valid elements: lo < nlat and hi > 0 and lo < hi
    valid = (lo < nlat) & (hi > lo)

    out = np.zeros((flat_lead, nb, nlat), dtype=np.float64)
    for bi, bid in enumerate(basin_ids):
        sel = valid & (loc_basin == bid)
        if not sel.any():
            continue
        lo_s = np.clip(lo[sel], 0, nlat)
        hi_s = np.clip(hi[sel], 0, nlat)
        vs = vals_flat[:, sel]  # (L, nsel)
        # interval scatter: add vs at lo_s, subtract at hi_s; cumsum on lat axis
        delta = np.zeros((flat_lead, nlat + 1), dtype=np.float64)
        np.add.at(delta, (slice(None), lo_s), vs)
        np.add.at(delta, (slice(None), hi_s), -vs)
        out[:, bi, :] = np.cumsum(delta[:, :nlat], axis=1)
    return out.reshape(lead + (nb, nlat))


def _basin_lat_sum(values, loc_lat, loc_basin, lat_edges, basin_ids=_BASIN_IDS):
    """Sum values over (basin, lat_bin). values shape (..., nloc).

    Returns array shape (..., n_basins, n_lat_bins-1) with leading dims preserved.
    """
    nlat = lat_edges.size - 1
    nb = len(basin_ids)
    lat_idx = np.clip(np.searchsorted(lat_edges, loc_lat, side="right") - 1, 0, nlat - 1)
    lead = values.shape[:-1]
    flat_lead = int(np.prod(lead)) if lead else 1
    vals_flat = values.reshape(flat_lead, values.shape[-1])  # (L, nloc)
    out = np.zeros((flat_lead, nb, nlat), dtype=np.float64)
    for bi, bid in enumerate(basin_ids):
        sel = loc_basin == bid
        if not sel.any():
            continue
        sub_vals = vals_flat[:, sel]  # (L, nsel)
        sub_lat = lat_idx[sel]  # (nsel,)
        # accumulate column-wise into out[:, bi, sub_lat]
        # np.add.at with (row_idx, col_idx) broadcasts shapes
        rows = np.arange(flat_lead)[:, None]
        cols = sub_lat[None, :]
        np.add.at(out[:, bi, :], (rows, cols), sub_vals)
    return out.reshape(lead + (nb, nlat))


def compute_msftmz(data, rule):
    """
    Ocean meridional overturning mass streamfunction (CMIP msftmz), kg s-1.

    Wraps tripyview's calc_zmoc for the three CMIP basin options:
      atlantic_arctic_ocean → 'aamoc'
      indian_pacific_ocean  → 'ipmoc'
      global_ocean          → 'gmoc'

    Each basin call returns ψ on its own basin-specific lat grid (shapefile-based);
    here we align them onto a single 1°-dlat global latitude axis and fill missing
    lat bands with NaN (already CMIP-compliant: subdivided basins NaN south of ~34°S).

    Inputs:
      data: xr.Dataset with 'w' (time, nz, nod2) — 3D vertical velocity on nodes.
      rule.mesh_path: FESOM mesh directory (for tpv.load_mesh_fesom2).
      Optional rule.diag_file: path to fesom.mesh.diag.nc; else inferred from mesh_path.
    Output: DataArray (time, lev, basin, lat) in kg s-1 (tripyview returns Sv;
    we scale by ρ₀·10⁹ to get kg s-1).
    """
    import tripyview as tpv

    mesh_path = rule.get("mesh_path")
    if mesh_path is None:
        raise ValueError("compute_msftmz requires 'mesh_path' (FESOM mesh directory)")
    diagpath = rule.get("diag_file", f"{mesh_path}/fesom.mesh.diag.nc")

    mesh = tpv.load_mesh_fesom2(mesh_path, do_info=False)
    w = data[["w"]] if isinstance(data, xr.Dataset) else data.to_dataset()
    if "time" not in w.dims:
        w = w.expand_dims("time")
    # tripyview propagates data.chunksizes onto mesh-area arrays (dims 'nz','nod2'),
    # which fails if w has a 'time' chunk. Drop chunks by loading into memory.
    w = w.load()
    w = w.assign_coords(lat=("nod2", mesh.n_y), lon=("nod2", mesh.n_x))

    # Align w's vertical dim to whatever tripyview's nod_area uses. tripyview
    # renames nl->nz and nl1->nz1 in the diag file's 'nod_area'; if the diag
    # file stores nod_area on half-levels (nl1), the product w*nod_area ends
    # up with both 'nz' (from w) and 'nz1' (from nod_area), which breaks the
    # final transpose to ('time','nz1','lat'). Detect the diag vertical dim
    # and rename w's vertical dim to match so only one vertical dim survives.
    try:
        import os as _os

        if _os.path.isfile(diagpath):
            with xr.open_dataset(diagpath) as _diag:
                _na_dims = set(_diag["nod_area"].dims)
            _diag_vdim = None
            for _src, _dst in (("nl", "nz"), ("nl1", "nz1"), ("nz", "nz"), ("nz1", "nz1")):
                if _src in _na_dims:
                    _diag_vdim = _dst
                    break
            if _diag_vdim is not None:
                # w typically has 'nz'; rename to the diag file's vertical dim
                for _wv in ("nz", "nz1"):
                    if _wv in w.dims and _wv != _diag_vdim:
                        w = w.rename({_wv: _diag_vdim})
                        break
    except Exception:
        # Best-effort alignment; fall through and let tripyview raise if needed.
        pass

    basin_to_key = {
        "atlantic_arctic_ocean": "aamoc",
        "indian_pacific_ocean": "ipmoc",
        "global_ocean": "gmoc",
    }

    # Global 1° lat grid. Cell centres on half degrees so the 180 bands tile
    # -90..90 exactly; the old np.arange(-90, 91, 1) gave 181 whole-degree
    # points, which is a degree more latitude than the sphere has and left the
    # polar bands half width. Registered in EMD as the zonal mean grid cell.
    dlat = 1.0
    lat_centers = _global_lat_centers(dlat)  # -89.5, -88.5, ..., 89.5

    per_basin = {}
    for name, key in basin_to_key.items():
        moc = tpv.calc_zmoc(mesh, w, dlat=dlat, which_moc=key, diagpath=diagpath, do_info=False, do_compute=True)
        # moc['zmoc']: dims (nz, lat) or (time, nz, lat) if time dim was kept
        per_basin[name] = moc["zmoc"]

    # Figure out time + nz from the first basin result
    first = next(iter(per_basin.values()))
    has_time = "time" in first.dims
    # tripyview may emit either 'nz' or 'nz1' as the vertical dim depending on
    # the diag file's nod_area level convention.
    _zdim = "nz" if "nz" in first.dims else ("nz1" if "nz1" in first.dims else None)
    if _zdim is None:
        raise ValueError(f"compute_msftmz: zmoc result has no vertical dim (dims={first.dims})")
    nz = first.sizes[_zdim]
    ntime = first.sizes["time"] if has_time else 1

    # Match target nz=nz from tripyview; use interface depths from mesh.
    # FESOM mesh ships zlev as negative-down. CMIP convention with
    # ``positive=down`` requires positive depth values, increasing with
    # depth (wcrp VAR005 monotonicity + VAR012 bounds-value consistency
    # both trip otherwise). Flip the sign here so the on-disk coord is
    # 0, 5, 10, ..., 6250 instead of 0, -5, -10, ..., -6250.
    lev = -np.asarray(mesh.zlev[:nz])  # positive-down (CMIP convention), in metres

    out = np.full((ntime, nz, 3, lat_centers.size), np.nan, dtype=np.float64)
    for j, name in enumerate(_CMIP_BASIN_NAMES):
        da = per_basin[name]
        # Align to target lat grid via reindex (NaN outside basin extent)
        da = da.reindex(lat=lat_centers)
        vals = da.values  # (nz,nlat) or (time,nz,nlat)
        if vals.ndim == 2:
            out[0, :, j, :] = vals
        else:
            out[:, :, j, :] = vals

    # 1 Sv is 1e6 m3 s-1; use the explicitly reviewed model reference density.
    out_kg = out * (1.0e6 * float(rule.get("overturning_reference_density", 1000.0)))

    time_coord = data["time"].values if isinstance(data, xr.Dataset) and "time" in data.coords else np.arange(ntime)
    # If tripyview collapsed the time dim (because input had none), use 1-element
    if not has_time and ntime == 1 and isinstance(time_coord, np.ndarray) and time_coord.size != 1:
        time_coord = time_coord[:1]

    da_out = xr.DataArray(
        out_kg,
        dims=("time", "lev", "basin", "lat"),
        coords={
            "time": time_coord,
            "lev": lev,
            "sector": ("basin", _label_values(_CMIP_BASIN_NAMES)),
            "lat": lat_centers,
        },
        name=rule.model_variable,
        attrs={"units": "kg s-1", "long_name": "Ocean Meridional Overturning Mass Streamfunction"},
    )
    return da_out.to_dataset()


def compute_hfbasin(data, rule):
    """
    Northward ocean heat transport by basin (CMIP hfbasin), W.

    From element-based vtemp (= v·T) produced by FESOM with ldiag_trflx=.true.:
      HT(basin, lat) = ρ₀ · cp · Σ_elems[basin, lat_bin] vtemp · dz · element_area^{1/2}

    This is a zonally-integrated, latitude-binned meridional heat transport.
    Element basin assignment: majority of its 3 node-basins (first non-zero).

    Inputs:
      data: xr.Dataset or DataArray with vtemp (time, nz1, elem)
      rule.grid_file: mesh.nc (for elem lat, area, triangle indices)
      rule.basin_mask_file: node-basin mask
    Output: DataArray (time, basin, lat) in W.
    """
    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError("compute_hfbasin requires 'grid_file'")
    vt = data["vtemp"] if isinstance(data, xr.Dataset) and "vtemp" in data else data
    # Force canonical dim order (time, nz, elem). FESOM 2.7 writes vtemp as
    # (time, elem, nz); transposing here keeps the per-timestep math below
    # (vt_t * weight_1d) shape-aligned regardless of the on-disk order.
    nz_dim = next((n for n in ("nz", "nz1", "lev", "depth") if n in vt.dims), None)
    elem_dim = next((n for n in ("elem", "ncells", "elem2D") if n in vt.dims), None)
    if nz_dim and elem_dim and "time" in vt.dims:
        vt = vt.transpose("time", nz_dim, elem_dim)
    ntime = vt.shape[0]
    nz1 = vt.shape[1]

    lat_nodes, area_nodes, depth_bnds, tri = _mesh_nodes(grid_file)
    dz = np.diff(depth_bnds)[:nz1]
    elem_lat, elem_area, elem_dx = _elem_lat_area(lat_nodes, area_nodes, tri)
    min_lat = lat_nodes[tri].min(axis=0)
    max_lat = lat_nodes[tri].max(axis=0)
    basin_nodes = _load_basin_nodes(rule)
    elem_basin = basin_nodes[tri[0]]
    weight_1d = dz[:, None] * elem_dx[None, :] * (_RHO0 * _CP)  # (nz1, elem)

    # stream time-by-time → per-element depth-summed flux, then crossing-sum
    lat_edges = _lat_edges(1.0)
    lat_centers = 0.5 * (lat_edges[:-1] + lat_edges[1:])
    flux2d = np.empty((ntime, tri.shape[1]), dtype=np.float64)
    for t in range(ntime):
        vt_t = np.asarray(vt.isel(time=t).values)  # (nz1, elem)
        vt_t = np.where(np.isfinite(vt_t), vt_t, 0.0)
        flux2d[t] = (vt_t * weight_1d).sum(axis=0)
    binned = _basin_lat_crossing_sum(flux2d, min_lat, max_lat, elem_basin, lat_centers)
    binned = _aggregate_to_cmip_basins(binned, lat_centers)

    out = xr.DataArray(
        binned,
        dims=("time", "basin", "lat"),
        coords={
            "time": vt["time"].values if "time" in vt.coords else np.arange(binned.shape[0]),
            "sector": ("basin", _label_values(_CMIP_BASIN_NAMES)),
            "lat": lat_centers,
        },
        name=rule.model_variable,
        attrs={"units": "W", "long_name": "Northward Ocean Heat Transport by Basin"},
    )
    return out.to_dataset()


def _build_tripyview_mdiag(mesh, mesh_diag_path, edge_frame="rotated"):
    """Translate native FESOM 2.x ``fesom.mesh.diag.nc`` into the variant
    `tripyview.sub_transp.calc_mhflx_box_fast_lessmem` expects.

    Maps the (4, edg_n) ``edge_cross_dxdy`` packed array (FESOM convention:
    [dx_l, dy_l, dx_r, dy_r], "distance from element centroid to edge mid"
    per gen_modules_diag.F90:1491) into the (2, edg_n) ``edge_dx_lr`` and
    ``edge_dy_lr`` tripyview expects, and derives ``edge_x``/``edge_y`` from
    ``edge_nodes`` plus the mesh node coordinates. Boundary edges where the
    second element is NaN get mapped to a -1 sentinel (tripyview masks those
    via ``edge_tri[1,:] < 0``).

    ``edge_cross_dxdy`` is stored in FESOM's rotated frame. Velocities that are
    in the same frame (XIOS output of HR) can be used with it as it is. LR
    output is geographic; then ``edge_frame="geographic"`` turns each vector
    with the angle at the centroid of its element, as FESOM turns the
    velocities themselves, so that u*dy - v*dx stays what the model computes.
    """
    if edge_frame not in ("rotated", "geographic"):
        raise ValueError(f"edge_frame must be rotated or geographic, not {edge_frame!r}")
    raw = xr.open_dataset(mesh_diag_path)
    ecdx = raw["edge_cross_dxdy"].values
    edges_arr = (raw["edge_nodes"].values - 1).astype(np.int64)
    et_f = raw["edge_face_links"].values
    edge_tri = np.where(np.isfinite(et_f), et_f, 0).astype(np.int64) - 1
    if edge_frame == "geographic":
        faces = raw["face_nodes"].values.astype(np.int64)
        coeffs = _fesom_vector_r2g_coeffs(
            *_spherical_centroids(raw["lon"].values, raw["lat"].values, faces - faces.min())
        )
        turned = np.array(ecdx, dtype=np.float64)
        for side in (0, 1):
            has = edge_tri[side] >= 0
            here = [c[edge_tri[side][has]] for c in coeffs]
            turned[2 * side][has], turned[2 * side + 1][has] = _rotate_pair(
                ecdx[2 * side][has], ecdx[2 * side + 1][has], here
            )
        ecdx = turned
    raw.close()
    return xr.Dataset(
        {
            "edge_x": (("n2", "edg_n"), np.stack([mesh.n_x[edges_arr[0]], mesh.n_x[edges_arr[1]]])),
            "edge_y": (("n2", "edg_n"), np.stack([mesh.n_y[edges_arr[0]], mesh.n_y[edges_arr[1]]])),
            "edge_dx_lr": (("n2", "edg_n"), np.stack([ecdx[0], ecdx[2]])),
            "edge_dy_lr": (("n2", "edg_n"), np.stack([ecdx[1], ecdx[3]])),
            "edge_tri": (("n2", "edg_n"), edge_tri),
            "edges": (("n2", "edg_n"), edges_arr),
        }
    )


def compute_hfbasin_tripyview(data, rule):
    """Northward Ocean Heat Transport per basin via tripyview's edge-crossing
    integration. Replaces the per-element-area approximation in
    ``compute_hfbasin`` which violates discrete mass conservation (giving
    ±60 PW on HR FESOM vs Trenberth's ±2 PW).

    Uses tripyview's ``calc_mhflx_box_fast_lessmem`` (Scholz, FESOM/tripyview)
    which integrates the heat flux along the edges actually intersected by
    each latitude line — the path-integral discretisation Griffies / CMIP6
    require. Validation on Test_06_cli_y1587_v7 January 1587 gives Atlantic
    24.5°N = +1.26 PW, exactly matching RAPID (1.20 ± 0.12 PW).

    Rule attributes:
      - mesh_path: dir containing FESOM mesh files + ``fesom.mesh.diag.nc``
      - grid_file: path to mesh.nc (for depth_bnds → dz)
      - utemp_path / utemp_pattern / utemp_variable: secondary input for
        ``utemp.fesom.*.nc`` (needed in addition to ``vtemp``).

    Input ``data`` must be the Dataset loaded from the primary input pattern
    (``vtemp.fesom.*.nc``).

    Output: Dataset with ``hfbasin(time, basin, lat)`` in W, basin coord
    ``['atlantic_arctic_ocean', 'indian_pacific_ocean', 'global_ocean']``.
    """
    import os as _os

    import shapefile as _shp
    import tripyview as _tpv

    mesh_path = rule.get("mesh_path")
    if mesh_path is None:
        raise ValueError("compute_hfbasin_tripyview requires 'mesh_path' (FESOM mesh directory)")
    grid_file = rule.get("grid_file") or _os.path.join(mesh_path, "mesh.nc")
    mesh_diag_path = _os.path.join(mesh_path, "fesom.mesh.diag.nc")
    if not _os.path.exists(mesh_diag_path):
        raise FileNotFoundError(f"compute_hfbasin_tripyview needs fesom.mesh.diag.nc at {mesh_diag_path}")

    mesh = _tpv.load_mesh_fesom2(mesh_path, do_pickle=True, do_info=False)
    mdiag = _build_tripyview_mdiag(mesh, mesh_diag_path, rule.get("edge_frame", "rotated"))

    # Primary input: vtemp (or utemp/vtemp combined)
    if isinstance(data, xr.Dataset) and "vtemp" in data.data_vars:
        v_da = data["vtemp"]
    else:
        v_da = data if not isinstance(data, xr.Dataset) else data[list(data.data_vars)[0]]

    # Secondary input: utemp
    ut_da = _load_secondary_mf(rule, "utemp_path", "utemp_pattern", "utemp_variable")

    # Layer thickness from mesh.nc
    m = xr.open_dataset(grid_file)
    nz1 = v_da.sizes.get("nz") or v_da.sizes.get("nz1")
    if nz1 is None:
        raise ValueError(f"vtemp has no nz/nz1 dimension; dims={v_da.dims}")
    dz = np.diff(m["depth_bnds"].values)[:nz1].astype(np.float64)
    m.close()

    # Rename nz->nz1 to match tripyview convention. Tripyview's
    # sub_transp.py:526 does ``data_latbin[vnameu][1, mask, :] = 0`` —
    # in-place numpy assignment which breaks on lazy dask arrays. So
    # the data passed to ``calc_mhflx_box_fast_lessmem`` must be eager.
    # We used to ``.load()`` the full vtemp+utemp here (24 GB for HR
    # monthly), which left the worker oscillating at the 75% pause
    # threshold for the whole loop. Per-timestep ``.load()`` inside
    # the loop caps peak input memory at ~2 GB instead.
    if "nz" in v_da.dims:
        v_da = v_da.rename({"nz": "nz1"})
    if "nz" in ut_da.dims:
        ut_da = ut_da.rename({"nz": "nz1"})

    # CMIP basin definitions: atlantic_arctic, indo-pacific, global.
    # tripyview ships Atlantic_MOC and IndoPacific_MOC shapefiles whose
    # boundaries follow the CMIP6 AWI-CM publication.
    shp_dir = rule.get("basin_shapefile_dir") or _os.path.join(
        _os.path.dirname(_tpv.__file__), "shapefiles", "moc_basins"
    )
    basins = [
        ("atlantic_arctic_ocean", _shp.Reader(_os.path.join(shp_dir, "Atlantic_MOC.shp"))),
        ("indian_pacific_ocean", _shp.Reader(_os.path.join(shp_dir, "IndoPacific_MOC.shp"))),
        ("global_ocean", "global"),
    ]

    # Loop over time explicitly: tripyview's sum_over_latbin indexes data via
    # ``data_latbin[vnameu][1, mask, :] = 0`` (sub_transp.py:526) which
    # only works when no time dim is present in `data` (or time>1 and the
    # caller handles it). Looping per-timestep is cleanest and matches the
    # validated POC.
    has_time = "time" in v_da.dims
    if has_time:
        time_vals = v_da["time"].values
        ntime = v_da.sizes["time"]
    else:
        time_vals = None
        ntime = 1

    # Pre-build per-basin output arrays
    per_basin_results = {n: [] for n, _ in basins}
    for t in range(ntime):
        # Eager-load only the current timestep — 2 GB peak instead of 24 GB.
        if has_time:
            v_t = v_da.isel(time=t).load()
            ut_t = ut_da.isel(time=t).load()
        else:
            v_t = v_da.load()
            ut_t = ut_da.load()
        packed = xr.Dataset({"u": ut_t, "v": v_t})
        packed["dz"] = (("nz1",), dz)
        packed.attrs["proj"] = "index+xy"
        if "nz1" in packed.coords:
            packed = packed.drop_vars("nz1")
        for name, box in basins:
            out_list = _tpv.sub_transp.calc_mhflx_box_fast_lessmem(
                mesh,
                packed,
                None,
                mdiag,
                [box],
                dlat=1.0,
                do_info=False,
                do_load=True,
            )
            out = out_list[0]
            per_basin_results[name].append(out)
        # Release this iteration's loaded data before the next loop.
        del v_t, ut_t, packed

    # Pad onto the full global axis rather than shipping tripyview's data-driven
    # range. tripyview trims to where the mesh has ocean (166 bands, -77.5..87.5
    # on DARS2), which is a different grid from the one msftmz writes and would
    # need its own EMD registration. Same lattice, so the reindex below aligns.
    glob_lat = _global_lat_centers(1.0)

    # Two kinds of gap, and they do not mean the same thing:
    #   * inside the model's ocean but outside a basin -> transport really is
    #     zero there (the Atlantic does not reach 70S), so fill 0.0 as before;
    #   * outside the model's ocean altogether -> nothing was computed, so fill
    #     missing. Writing 0.0 there would claim a transport the model never
    #     produced, and a reader could not tell it from a real zero.
    # The global basin's own axis is exactly where this mesh has ocean.
    _ocean_lat = per_basin_results["global_ocean"][0]["lat"].values
    _outside_ocean = ~np.isin(glob_lat, _ocean_lat)

    # Stack: (time, basin, lat) in W
    if has_time:
        stacked = np.full((ntime, 3, glob_lat.size), np.nan, dtype=np.float64)
    else:
        stacked = np.full((3, glob_lat.size), np.nan, dtype=np.float64)

    # tripyview scales by its own rho0*cp = 1030*3850 and returns PW; rescale
    # to the rho*cp FESOM converts heat with (vcpw = 4.2e6), so the transport
    # is consistent with the model's surface heat fluxes.
    to_watts = 1.0e15 * FESOM_VCPW / (1030.0 * 3850.0)
    basin_names = [n for n, _ in basins]
    for bi, name in enumerate(basin_names):
        for t, out in enumerate(per_basin_results[name]):
            mh = out["mhflx"].reindex(lat=glob_lat, fill_value=0.0) * to_watts
            mh = mh.where(~_outside_ocean)
            if has_time:
                stacked[t, bi, :] = mh.values
            else:
                stacked[bi, :] = mh.values

    if has_time:
        coords = {"time": time_vals, "sector": ("basin", _label_values(basin_names)), "lat": glob_lat}
        dims = ("time", "basin", "lat")
    else:
        coords = {"sector": ("basin", _label_values(basin_names)), "lat": glob_lat}
        dims = ("basin", "lat")

    hfbasin = xr.DataArray(
        stacked,
        dims=dims,
        coords=coords,
        name=rule.model_variable,
        attrs={
            "units": "W",
            "standard_name": "northward_ocean_heat_transport",
            "long_name": "Northward Ocean Heat Transport",
            "cell_methods": "longitude: sum (comment: basin sum [along zig-zag grid path]) depth: sum time: mean",
            "comment": "Edge-crossing integration via tripyview "
            "(calc_mhflx_box_fast_lessmem). Replaces the broken "
            "per-element-area approximation; see "
            "tools/sanity_check/reports/hfbasin_research_plan.md.",
        },
    )
    # Attach CF attrs to the lat coord so the written file has a usable
    # coordinate variable (was previously a bare numeric coord — cli37
    # review: "flawed coordinate variable").
    hfbasin["lat"].attrs.update(
        {
            "standard_name": "latitude",
            "long_name": "Latitude",
            "units": "degrees_north",
            "axis": "Y",
        }
    )
    # wcrp ATTR001 requires the basin sector axis to declare
    # standard_name=region. Pycmor's set_coordinates step doesn't know
    # about the basin coord since it's not a spatiotemporal axis; attach
    # the CMIP/CF attrs here at construction.
    hfbasin["sector"].attrs.update(
        {
            "standard_name": "region",
            "long_name": "Ocean Basin",
        }
    )
    return hfbasin.to_dataset()


def _basin_edges_and_nodes(mesh, mdiag, box):
    """Edge mask and node latitudes of a basin, as tripyview selects them (with a buffer layer)."""
    import tripyview as _tpv

    edges = mdiag["edges"].values
    if isinstance(box, str):
        return np.ones(edges.shape[1], dtype=bool), mesh.n_y
    e_in = _tpv.sub_utility.do_boxmask(mesh, box, do_elem=True)
    nodes = np.zeros(mesh.n2dn, dtype=bool)
    nodes[np.unique(mesh.e_i[e_in, :])] = True
    buffered = nodes.copy()
    buffered[np.unique(mesh.e_i[nodes[mesh.e_i].max(axis=1), :])] = True
    return buffered[edges].any(axis=0), mesh.n_y[nodes]


def _basin_section_edges(mdiag, inside, lat):
    """Edges cut by the latitude line ``lat`` inside a basin, with tripyview's signs.

    Same selection and orientation as tripyview calc_mhflx_box_fast_lessmem
    (edge direction flipped where the first node lies south of the line;
    cross-edge vectors turned into normals), so a transport summed here
    equals the one hfbasin integrates.
    Returns (edge_tri (2, ne), dx (2, ne), dy (2, ne)) or None.
    """
    y = mdiag["edge_y"].values
    cut = inside & ((y[0] - lat) * (y[1] - lat) <= 0.0)
    if not cut.any():
        return None
    dx = mdiag["edge_dx_lr"].values[:, cut].copy()
    dy = mdiag["edge_dy_lr"].values[:, cut].copy()
    south = y[0, cut] <= lat
    dx[:, south] *= -1.0
    dy[:, south] *= -1.0
    dx[0] *= -1.0
    dy[1] *= -1.0
    return mdiag["edge_tri"].values[:, cut], dx, dy


def compute_basin_transport_component(data, rule):
    """Overturning, gyre or GM-bolus part of the northward basin transport of heat or salt.

    On each latitude line of each CMIP basin (the edge path hfbasin uses),
    with per-layer transports F_s(z) = (u_s dy_s + v_s dx_s) dz of the two
    element halves s of every cut edge:

      - overturning: sum_z V(z) [T](z), V(z) = sum_s F_s(z) with the resolved
        plus GM bolus velocity, [T](z) the zonal mean of the element tracer
        along the path (weights |dx_s|, wet halves only);
      - gyre: total minus overturning, the total being the online u*T, v*T
        streams (utemp/vtemp or usalt/vsalt, which FESOM builds from
        UV + fer_UV, gen_modules_diag.F90:429) integrated the same way, so
        overturning + gyre = hfbasin / sltbasin;
      - bolus: the GM bolus velocity times the element tracer.

    Monthly means are used for v and T, so the overturning and bolus parts
    miss their sub-monthly covariance (it ends up in the gyre part). Element
    tracer = mean of its three nodes, as FESOM forms u*T. Heat uses FESOM's
    rho0*cp (vcpw = 4.2e6, as hfbasin does) with tripyview's sign (northward
    positive), salt rho0*1e-3 with rho0 = 1030.

    Rule attributes: transport_component (overturning|gyre|bolus),
    transport_tracer (temp|salt), mesh_path, grid_file, and *_path/*_pattern/
    *_variable for u, v, bolus_u, bolus_v and (gyre) tracer_u, tracer_v.
    The primary input is the tracer on nodes (temp or salt).
    """
    import os as _os
    import shapefile as _shp
    import tripyview as _tpv

    component = rule.get("transport_component")
    tracer_name = rule.get("transport_tracer", "temp")
    if component not in ("overturning", "gyre", "bolus"):
        raise ValueError(f"transport_component must be overturning, gyre or bolus, not {component!r}")
    factor = -FESOM_VCPW if tracer_name == "temp" else -FESOM_RHO0 * 1e-3
    mesh_path = rule.get("mesh_path")
    mesh = _tpv.load_mesh_fesom2(mesh_path, do_pickle=True, do_info=False)
    mdiag = _build_tripyview_mdiag(
        mesh, _os.path.join(mesh_path, "fesom.mesh.diag.nc"), rule.get("edge_frame", "rotated")
    )
    mdiag["edge_y"] = (("n2", "edg_n"), mesh.n_y[mdiag["edges"].values])
    tri = np.asarray(mesh.e_i, dtype=np.int64)

    tracer = data if isinstance(data, xr.DataArray) else data[rule.model_variable]
    level = next(d for d in ("nz", "nz1") if d in tracer.dims)
    tracer = tracer.transpose("time", next(d for d in tracer.dims if d not in ("time", level)), level)
    with xr.open_dataset(rule.get("grid_file") or _os.path.join(mesh_path, "mesh.nc")) as m:
        dz = np.diff(np.asarray(m["depth_bnds"].values, dtype=float))[: tracer.sizes[level]]

    def element_field(key):
        da = _load_secondary_mf(rule, f"{key}_path", f"{key}_pattern", f"{key}_variable")
        return da.transpose("time", "elem", ...)

    fields = {}
    if component in ("overturning", "gyre"):
        fields.update(u=element_field("u"), v=element_field("v"))
    fields.update(bu=element_field("bolus_u"), bv=element_field("bolus_v"))
    if component == "gyre":
        fields.update(tu=element_field("tracer_u"), tv=element_field("tracer_v"))

    shp_dir = rule.get("basin_shapefile_dir") or _os.path.join(
        _os.path.dirname(_tpv.__file__), "shapefiles", "moc_basins"
    )
    basins = [
        ("atlantic_arctic_ocean", _shp.Reader(_os.path.join(shp_dir, "Atlantic_MOC.shp"))),
        ("indian_pacific_ocean", _shp.Reader(_os.path.join(shp_dir, "IndoPacific_MOC.shp"))),
        ("global_ocean", "global"),
    ]
    glob_lat = _global_lat_centers(1.0)
    sections = {}
    ocean_lat = None
    for name, box in basins:
        inside, lat_nodes = _basin_edges_and_nodes(mesh, mdiag, box)
        lats = np.arange(np.ceil(lat_nodes.min()) + 0.5, np.floor(lat_nodes.max()) - 0.5, 1.0)
        sections[name] = {j: _basin_section_edges(mdiag, inside, lat) for j, lat in
                          ((int(np.argmin(np.abs(glob_lat - lat))), lat) for lat in lats)}
        if isinstance(box, str):
            ocean_lat = np.zeros(glob_lat.size, dtype=bool)
            ocean_lat[list(sections[name])] = True

    out = np.full((tracer.sizes["time"], len(basins), glob_lat.size), np.nan)
    for t in range(tracer.sizes["time"]):
        node_tracer = np.asarray(tracer.isel(time=t).values, dtype=float)
        elem_tracer = node_tracer[tri].mean(axis=1)  # (elem, nz), NaN below the bottom
        f = {k: np.asarray(v.isel(time=t).values, dtype=float) for k, v in fields.items()}
        for bi, (name, _) in enumerate(basins):
            out[t, bi, ocean_lat] = 0.0
            for j, section in sections[name].items():
                if section is None:
                    continue
                etri, dx, dy = section
                right = etri[1] >= 0
                idx = np.where(right, etri, 0)
                idx[0] = etri[0]

                def halves(field):
                    values = np.nan_to_num(field[idx])  # (2, ne, nz)
                    values[1, ~right] = 0.0
                    return values

                def transport(fx, fy):
                    return (halves(fx) * dy[..., None] + halves(fy) * dx[..., None]) * dz[None, None, :]

                trc = elem_tracer[idx]
                if component == "bolus":
                    value = np.nansum(transport(f["bu"], f["bv"]) * np.nan_to_num(trc))
                else:
                    flux = transport(f["u"] + f["bu"], f["v"] + f["bv"])
                    weight = np.abs(dx)[..., None] * np.isfinite(trc)
                    weight[1, ~right] = 0.0
                    wsum = weight.sum(axis=(0, 1))
                    mean_tracer = np.where(wsum > 0, np.nansum(weight * np.nan_to_num(trc), axis=(0, 1))
                                           / np.where(wsum > 0, wsum, 1.0), 0.0)
                    value = np.sum(flux.sum(axis=(0, 1)) * mean_tracer)
                    if component == "gyre":
                        value = np.sum(transport(f["tu"], f["tv"])) - value
                out[t, bi, j] = factor * value
        logger.info(f"{rule.model_variable}: {component} {tracer_name} transport for record {t + 1}")

    result = xr.DataArray(
        out,
        dims=("time", "basin", "lat"),
        coords={"time": tracer["time"].values, "sector": ("basin", _label_values([n for n, _ in basins])),
                "lat": glob_lat},
        name=rule.model_variable,
        attrs={"units": "W" if tracer_name == "temp" else "kg s-1",
               "processing_note": f"{component} part of the basin {tracer_name} transport from monthly means "
                                  "along the hfbasin edge path"},
    )
    result["lat"].attrs.update(standard_name="latitude", long_name="Latitude", units="degrees_north", axis="Y")
    result["sector"].attrs.update(standard_name="region", long_name="Ocean Basin")
    return result.to_dataset()

def compute_sltbasin_tripyview(data, rule):
    """Northward Ocean Salt Transport per basin via tripyview's edge-crossing
    integration. Sibling of ``compute_hfbasin_tripyview``; replaces
    ``compute_sltbasin`` which used the same per-element-area approximation
    that gave ±60 PW on hfbasin (here it gave ±45 GgN/s on sltbasin).

    FESOM emits ``usalt``/``vsalt`` = v·S (m/s × psu), analogous to
    ``utemp``/``vtemp`` = v·T (m/s × degC) — same edge-crossing physics,
    different scalar field. We reuse tripyview's
    ``calc_mhflx_box_fast_lessmem`` with usalt/vsalt as the u/v inputs,
    then post-process to land in CMIP ``kg s-1``:

      tripyview output (using salt as if it were heat):
        Q_PW = rho0 * cp * 1e-15 * (-1) * ∫∫ vsalt·dz·dx

      we want CMIP sltbasin:
        Q_kg_s = rho0 * 1e-3 * (-1) * ∫∫ vsalt·dz·dx  (psu → mass fraction)

      The (-1) is tripyview's edge orientation, the same one that makes
      hfbasin northward-positive (Atlantic 26.5N matches RAPID), so it has
      to stay. Until 2026-11-17 it was dropped here, which flipped the sign
      of sltbasin against hfbasin.

      ratio: Q_kg_s / Q_PW = 1e-3 / (cp * 1e-15) = +1e+12 / 3850
                            ≈ +2.5974e+8 kg/s per PW

    Rule attributes:
      - mesh_path: dir containing FESOM mesh + ``fesom.mesh.diag.nc``
      - grid_file: path to mesh.nc (for depth_bnds)
      - usalt_path / usalt_pattern / usalt_variable: secondary input

    Primary input ``data`` is the Dataset from the ``vsalt.fesom.*.nc``
    pattern.

    Output: Dataset with ``sltbasin(time, basin, lat)`` in kg s-1, basin
    coord ``['atlantic_arctic_ocean', 'indian_pacific_ocean', 'global_ocean']``.

    See PLAN/research at tools/sanity_check/reports/hfbasin_research_plan.md
    for the underlying tripyview/Griffies path-integral discretisation.
    """
    import os as _os

    import shapefile as _shp
    import tripyview as _tpv

    mesh_path = rule.get("mesh_path")
    if mesh_path is None:
        raise ValueError("compute_sltbasin_tripyview requires 'mesh_path'")
    grid_file = rule.get("grid_file") or _os.path.join(mesh_path, "mesh.nc")
    mesh_diag_path = _os.path.join(mesh_path, "fesom.mesh.diag.nc")
    if not _os.path.exists(mesh_diag_path):
        raise FileNotFoundError(f"compute_sltbasin_tripyview needs fesom.mesh.diag.nc at {mesh_diag_path}")

    mesh = _tpv.load_mesh_fesom2(mesh_path, do_pickle=True, do_info=False)
    mdiag = _build_tripyview_mdiag(mesh, mesh_diag_path, rule.get("edge_frame", "rotated"))

    # Primary input: vsalt
    if isinstance(data, xr.Dataset) and "vsalt" in data.data_vars:
        v_da = data["vsalt"]
    else:
        v_da = data if not isinstance(data, xr.Dataset) else data[list(data.data_vars)[0]]

    # Secondary input: usalt
    ut_da = _load_secondary_mf(rule, "usalt_path", "usalt_pattern", "usalt_variable")

    m = xr.open_dataset(grid_file)
    nz1 = v_da.sizes.get("nz") or v_da.sizes.get("nz1")
    if nz1 is None:
        raise ValueError(f"vsalt has no nz/nz1 dimension; dims={v_da.dims}")
    dz = np.diff(m["depth_bnds"].values)[:nz1].astype(np.float64)
    m.close()

    # Per-timestep eager load (mirror of compute_hfbasin_tripyview fix):
    # full vsalt+usalt is 24 GB for HR monthly; loading all at once made
    # the worker oscillate at the 75% pause threshold. Per-iteration
    # ``.load()`` caps peak input memory at ~2 GB.
    if "nz" in v_da.dims:
        v_da = v_da.rename({"nz": "nz1"})
    if "nz" in ut_da.dims:
        ut_da = ut_da.rename({"nz": "nz1"})

    shp_dir = rule.get("basin_shapefile_dir") or _os.path.join(
        _os.path.dirname(_tpv.__file__), "shapefiles", "moc_basins"
    )
    basins = [
        ("atlantic_arctic_ocean", _shp.Reader(_os.path.join(shp_dir, "Atlantic_MOC.shp"))),
        ("indian_pacific_ocean", _shp.Reader(_os.path.join(shp_dir, "IndoPacific_MOC.shp"))),
        ("global_ocean", "global"),
    ]

    has_time = "time" in v_da.dims
    if has_time:
        time_vals = v_da["time"].values
        ntime = v_da.sizes["time"]
    else:
        time_vals = None
        ntime = 1

    per_basin_results = {n: [] for n, _ in basins}
    for t in range(ntime):
        if has_time:
            v_t = v_da.isel(time=t).load()
            ut_t = ut_da.isel(time=t).load()
        else:
            v_t = v_da.load()
            ut_t = ut_da.load()
        packed = xr.Dataset({"u": ut_t, "v": v_t})
        packed["dz"] = (("nz1",), dz)
        packed.attrs["proj"] = "index+xy"
        if "nz1" in packed.coords:
            packed = packed.drop_vars("nz1")
        for name, box in basins:
            out_list = _tpv.sub_transp.calc_mhflx_box_fast_lessmem(
                mesh,
                packed,
                None,
                mdiag,
                [box],
                dlat=1.0,
                do_info=False,
                do_load=True,
            )
            out = out_list[0]
            per_basin_results[name].append(out)
        del v_t, ut_t, packed

    # Pad onto the full global axis rather than shipping tripyview's data-driven
    # range. tripyview trims to where the mesh has ocean (166 bands, -77.5..87.5
    # on DARS2), which is a different grid from the one msftmz writes and would
    # need its own EMD registration. Same lattice, so the reindex below aligns.
    glob_lat = _global_lat_centers(1.0)

    # Two kinds of gap, and they do not mean the same thing:
    #   * inside the model's ocean but outside a basin -> transport really is
    #     zero there (the Atlantic does not reach 70S), so fill 0.0 as before;
    #   * outside the model's ocean altogether -> nothing was computed, so fill
    #     missing. Writing 0.0 there would claim a transport the model never
    #     produced, and a reader could not tell it from a real zero.
    # The global basin's own axis is exactly where this mesh has ocean.
    _ocean_lat = per_basin_results["global_ocean"][0]["lat"].values
    _outside_ocean = ~np.isin(glob_lat, _ocean_lat)

    # Post-process: tripyview returned PW-as-if-heat. Convert to kg/s salt.
    # See docstring for the derivation: factor = +1e+12 / cp = +2.5974e+8,
    # with tripyview's own cp (3850); its rho0 (1030) is already FESOM's.
    _CP = 3850.0
    factor = 1e12 / _CP

    if has_time:
        stacked = np.full((ntime, 3, glob_lat.size), np.nan, dtype=np.float64)
    else:
        stacked = np.full((3, glob_lat.size), np.nan, dtype=np.float64)

    basin_names = [n for n, _ in basins]
    for bi, name in enumerate(basin_names):
        for t, out in enumerate(per_basin_results[name]):
            mh = out["mhflx"].reindex(lat=glob_lat, fill_value=0.0) * factor
            mh = mh.where(~_outside_ocean)
            if has_time:
                stacked[t, bi, :] = mh.values
            else:
                stacked[bi, :] = mh.values

    if has_time:
        coords = {"time": time_vals, "sector": ("basin", _label_values(basin_names)), "lat": glob_lat}
        dims = ("time", "basin", "lat")
    else:
        coords = {"sector": ("basin", _label_values(basin_names)), "lat": glob_lat}
        dims = ("basin", "lat")

    sltbasin = xr.DataArray(
        stacked,
        dims=dims,
        coords=coords,
        name=rule.model_variable,
        attrs={
            "units": "kg s-1",
            "standard_name": "northward_ocean_salt_transport",
            "long_name": "Northward Ocean Salt Transport",
            "cell_methods": "longitude: sum (comment: basin sum [along zig-zag grid path]) depth: sum time: mean",
            "comment": "Edge-crossing integration via tripyview "
            "(calc_mhflx_box_fast_lessmem with vsalt/usalt). "
            "Replaces the broken per-element-area approximation; "
            "see tools/sanity_check/reports/hfbasin_research_plan.md.",
        },
    )
    sltbasin["lat"].attrs.update(
        {
            "standard_name": "latitude",
            "long_name": "Latitude",
            "units": "degrees_north",
            "axis": "Y",
        }
    )
    # wcrp ATTR001 requires the basin sector axis to declare
    # standard_name=region (see compute_hfbasin_tripyview for context).
    sltbasin["sector"].attrs.update(
        {
            "standard_name": "region",
            "long_name": "Ocean Basin",
        }
    )
    return sltbasin.to_dataset()


def compute_sltbasin(data, rule):
    """Northward ocean salt transport by basin (CMIP sltbasin), kg s-1.

    Same structure as compute_hfbasin but using usalt/vsalt = v·S (g/kg·m/s).
    Output: ρ₀ · Σ_elems vsalt · dz · edge  [g/s], scaled to kg/s.
    """
    grid_file = rule.get("grid_file")
    if grid_file is None:
        raise ValueError("compute_sltbasin requires 'grid_file'")
    vs = data["vsalt"] if isinstance(data, xr.Dataset) and "vsalt" in data else data
    # Same canonical-order transpose as compute_hfbasin — FESOM writes
    # (time, elem, nz); the math below assumes (time, nz, elem).
    nz_dim = next((n for n in ("nz", "nz1", "lev", "depth") if n in vs.dims), None)
    elem_dim = next((n for n in ("elem", "ncells", "elem2D") if n in vs.dims), None)
    if nz_dim and elem_dim and "time" in vs.dims:
        vs = vs.transpose("time", nz_dim, elem_dim)
    ntime = vs.shape[0]
    nz1 = vs.shape[1]

    lat_nodes, area_nodes, depth_bnds, tri = _mesh_nodes(grid_file)
    dz = np.diff(depth_bnds)[:nz1]
    elem_lat, elem_area, elem_dx = _elem_lat_area(lat_nodes, area_nodes, tri)
    min_lat = lat_nodes[tri].min(axis=0)
    max_lat = lat_nodes[tri].max(axis=0)
    basin_nodes = _load_basin_nodes(rule)
    elem_basin = basin_nodes[tri[0]]
    # vsalt in psu·m/s = g/kg·m/s; ρ₀·dx·dz·v·S → g/s; /1000 → kg/s
    weight_1d = dz[:, None] * elem_dx[None, :] * _RHO0 / 1000.0

    lat_edges = _lat_edges(1.0)
    lat_centers = 0.5 * (lat_edges[:-1] + lat_edges[1:])
    flux2d = np.empty((ntime, tri.shape[1]), dtype=np.float64)
    for t in range(ntime):
        vs_t = np.asarray(vs.isel(time=t).values)
        vs_t = np.where(np.isfinite(vs_t), vs_t, 0.0)
        flux2d[t] = (vs_t * weight_1d).sum(axis=0)
    binned = _basin_lat_crossing_sum(flux2d, min_lat, max_lat, elem_basin, lat_centers)
    binned = _aggregate_to_cmip_basins(binned, lat_centers)

    out = xr.DataArray(
        binned,
        dims=("time", "basin", "lat"),
        coords={
            "time": vs["time"].values if "time" in vs.coords else np.arange(binned.shape[0]),
            "sector": ("basin", _label_values(_CMIP_BASIN_NAMES)),
            "lat": lat_centers,
        },
        name=rule.model_variable,
        attrs={"units": "kg s-1", "long_name": "Northward Ocean Salt Transport by Basin"},
    )
    return out.to_dataset()


# Default sigma2 density bins from FESOM 2.7 (gen_modules_diag.F90:55-66).
# 89 levels, finer resolution around dense water classes. Override via the
# rule attribute ``std_dens`` if your FESOM version uses a different array.
_FESOM2_STD_DENS = np.array(
    [
        0.0,
        30.0,
        30.55556,
        31.11111,
        31.36,
        31.66667,
        31.91,
        32.22222,
        32.46,
        32.77778,
        33.01,
        33.33333,
        33.56,
        33.88889,
        34.11,
        34.44444,
        34.62,
        35.00000,
        35.05,
        35.10622,
        35.20319,
        35.29239,
        35.37498,
        35.41300,
        35.45187,
        35.52380,
        35.59136,
        35.65506,
        35.71531,
        35.77247,
        35.82685,
        35.87869,
        35.92823,
        35.97566,
        35.98,
        36.02115,
        36.06487,
        36.10692,
        36.14746,
        36.18656,
        36.22434,
        36.26089,
        36.29626,
        36.33056,
        36.36383,
        36.39613,
        36.42753,
        36.45806,
        36.48778,
        36.51674,
        36.54495,
        36.57246,
        36.59500,
        36.59932,
        36.62555,
        36.65117,
        36.67621,
        36.68000,
        36.70071,
        36.72467,
        36.74813,
        36.75200,
        36.77111,
        36.79363,
        36.81570,
        36.83733,
        36.85857,
        36.87500,
        36.87940,
        36.89985,
        36.91993,
        36.93965,
        36.95904,
        36.97808,
        36.99682,
        37.01524,
        37.03336,
        37.05119,
        37.06874,
        37.08602,
        37.10303,
        37.11979,
        37.13630,
        37.15257,
        37.16861,
        37.18441,
        37.50000,
        37.75000,
        40.00000,
    ],
    dtype=np.float64,
)


def _zmoc_basin_loop(mesh, w, diagpath):
    """Run tpv.calc_zmoc for the three CMIP basins; return dict basin → ψ DataArray (Sv)."""
    import tripyview as tpv

    basin_to_key = {
        "atlantic_arctic_ocean": "aamoc",
        "indian_pacific_ocean": "ipmoc",
        "global_ocean": "gmoc",
    }
    out = {}
    for name, key in basin_to_key.items():
        moc = tpv.calc_zmoc(
            mesh,
            w,
            dlat=1.0,
            which_moc=key,
            diagpath=diagpath,
            do_info=False,
            do_compute=True,
        )
        out[name] = moc["zmoc"]
    return out


def _align_zmoc_to_cmip(per_basin, mesh, time_coord_source):
    """Pack per-basin ψ(time, nz, lat) onto a CMIP (time, lev, basin, lat) grid.

    Returns DataArray (in Sv — caller multiplies by 1e9 for kg/s).
    """
    first = next(iter(per_basin.values()))
    has_time = "time" in first.dims
    zdim = "nz" if "nz" in first.dims else ("nz1" if "nz1" in first.dims else None)
    if zdim is None:
        raise ValueError(f"zmoc has no vertical dim (dims={first.dims})")
    nz = first.sizes[zdim]
    ntime = first.sizes["time"] if has_time else 1
    # Flip sign to positive-down (CMIP convention). See compute_msftmz for
    # the rationale (wcrp VAR005 + VAR012 trip on negative depths under
    # ``positive=down``).
    lev = -np.asarray(mesh.zlev[:nz])

    # Same half-degree axis as compute_msftmz. The whole-degree
    # np.arange(-90, 91, 1) used here before matched none of tripyview's
    # floor(lat/dlat)*dlat + dlat/2 labels, so the reindex below returned
    # all NaN (LR msftmmpa_depth, January 1850 test, every value missing).
    dlat = 1.0
    lat_centers = _global_lat_centers(dlat)
    out = np.full((ntime, nz, 3, lat_centers.size), np.nan, dtype=np.float64)
    for j, name in enumerate(_CMIP_BASIN_NAMES):
        da = per_basin[name].reindex(lat=lat_centers)
        vals = np.asarray(da.values)
        if vals.ndim == 2:
            out[0, :, j, :] = vals
        else:
            out[:, :, j, :] = vals

    if has_time and "time" in first.coords:
        time_coord = first["time"].values
    elif isinstance(time_coord_source, xr.Dataset) and "time" in time_coord_source.coords:
        time_coord = time_coord_source["time"].values
    else:
        time_coord = np.arange(ntime)
    if not has_time and ntime == 1 and isinstance(time_coord, np.ndarray) and time_coord.size != 1:
        time_coord = time_coord[:1]

    return xr.DataArray(
        out,
        dims=("time", "lev", "basin", "lat"),
        coords={
            "time": time_coord,
            "lev": lev,
            "sector": ("basin", _label_values(_CMIP_BASIN_NAMES)),
            "lat": lat_centers,
        },
    )


def _align_v_w_for_zmoc(w, mesh, diagpath):
    """Apply the same lat/lon-coord and vertical-dim alignment that compute_msftmz uses."""
    if "time" not in w.dims:
        w = w.expand_dims("time")
    w = w.load()
    w = w.assign_coords(lat=("nod2", mesh.n_y), lon=("nod2", mesh.n_x))
    try:
        if _os.path.isfile(diagpath):
            with xr.open_dataset(diagpath) as _diag:
                _na_dims = set(_diag["nod_area"].dims)
            _diag_vdim = None
            for _src, _dst in (("nl", "nz"), ("nl1", "nz1"), ("nz", "nz"), ("nz1", "nz1")):
                if _src in _na_dims:
                    _diag_vdim = _dst
                    break
            if _diag_vdim is not None:
                for _wv in ("nz", "nz1"):
                    if _wv in w.dims and _wv != _diag_vdim:
                        w = w.rename({_wv: _diag_vdim})
                        break
    except Exception:
        pass
    return w


def compute_msftmmpa_depth(data, rule):
    """
    Ocean meridional overturning mass streamfunction due to parameterized
    mesoscale advection, depth-space (CMIP msftmmpa with branding
    tavg-ol-hyb-sea, a.k.a. msftmzmpa), kg s-1.

    Mirrors :func:`compute_msftmz` but feeds FESOM's vertical *bolus*
    velocity (``bolus_w``, GM scheme) into tripyview's calc_zmoc. The bolus
    streamfunction is exactly the contribution of parameterized mesoscale
    advection to the depth-space MOC.

    Inputs:
      data: xr.Dataset with 'bolus_w' (time, nz, nod2). Loaded by
            ``pycmor.core.gather_inputs.load_mfdataset`` from
            ``bolus_w.fesom.*.nc``.
      rule.mesh_path: FESOM mesh directory.
      rule.diag_file (optional): path to fesom.mesh.diag.nc.
    Output: DataArray (time, lev, basin, lat) in kg s-1.
    """
    import tripyview as tpv

    mesh_path = rule.get("mesh_path")
    if mesh_path is None:
        raise ValueError("compute_msftmmpa_depth requires 'mesh_path'")
    diagpath = rule.get("diag_file", f"{mesh_path}/fesom.mesh.diag.nc")

    mesh = tpv.load_mesh_fesom2(mesh_path, do_info=False)
    if isinstance(data, xr.Dataset):
        if "bolus_w" not in data.data_vars:
            raise ValueError(f"compute_msftmmpa_depth expects 'bolus_w' in data; got {list(data.data_vars)}")
        w = data[["bolus_w"]].rename({"bolus_w": "w"})
    else:
        w = data.to_dataset().rename({data.name: "w"})

    w = _align_v_w_for_zmoc(w, mesh, diagpath)
    per_basin = _zmoc_basin_loop(mesh, w, diagpath)
    da_sv = _align_zmoc_to_cmip(per_basin, mesh, time_coord_source=data)
    da_out = (
        (da_sv * (1.0e6 * float(rule.get("overturning_reference_density", 1000.0))))
        .rename(rule.model_variable)
        .assign_attrs(
            units="kg s-1",
            long_name="Ocean Meridional Overturning Mass Streamfunction Due to Parameterized Mesoscale Advection",
        )
    )
    return da_out.to_dataset()


def _open_fesom_year_files(data_path, vname, years=None):
    """Open <vname>.fesom.YYYY.nc files (optionally year-filtered) into one Dataset.

    Returns ``None`` if no files match (so the caller can decide whether the
    absence is fatal).
    """
    pat = _re.compile(rf"{_re.escape(vname)}\.fesom\.(\d{{4}})\.nc$")
    paths = []
    for fn in sorted(_os.listdir(data_path)):
        m = pat.match(fn)
        if m and (years is None or int(m.group(1)) in years):
            paths.append(_os.path.join(data_path, fn))
    if not paths:
        return None
    return xr.open_mfdataset(
        paths,
        combine="by_coords",
        parallel=False,
        decode_times=True,
        use_cftime=True,
        chunks={"time": 1},
    )


def _msftm_density_streamfunction(div_da, lat_nodes, basin_nodes):
    """Bin density-class divergence → ψ(time, dens, basin, lat).

    Accepts ``div_da`` with dims that include ``time`` (optional), ``ndens``,
    and ``nod2`` in any order. Cumulative sum is taken N→S over lat. Returns
    volume streamfunction (m³/s) on (ntime, ndens, 3, nlat). Caller scales to mass.

    Implementation: per time step, scatter (ndens × nod2) values into
    (ndens × nbasin × nlat) bins via a single ``np.bincount`` — orders of
    magnitude faster than per-basin ``np.add.at`` for HR-mesh-sized inputs.
    """
    has_time = "time" in div_da.dims
    target_dims = (("time",) if has_time else ()) + ("ndens", "nod2")
    div_da = div_da.transpose(*target_dims)

    ntime = div_da.sizes.get("time", 1)
    ndens_n = div_da.sizes["ndens"]
    lat_edges = _lat_edges(1.0)
    lat_centers = 0.5 * (lat_edges[:-1] + lat_edges[1:])
    nlat = lat_centers.size
    basin_ids = _BASIN_IDS
    nb = len(basin_ids)

    # Precompute per-node bin index in a flat (basin × lat) space; -1 for nodes
    # outside any tracked basin.
    lat_idx_all = np.clip(np.searchsorted(lat_edges, lat_nodes, side="right") - 1, 0, nlat - 1)
    bin_idx = np.full(lat_nodes.size, -1, dtype=np.int64)
    for bi, bid in enumerate(basin_ids):
        sel = basin_nodes == bid
        bin_idx[sel] = bi * nlat + lat_idx_all[sel]
    valid = bin_idx >= 0
    bin_idx_v = bin_idx[valid]
    nvalid = bin_idx_v.size
    nbins5 = nb * nlat

    # Full (ndens, nvalid) flat-bin index: dens-stride is nbins5.
    dens_offset = (np.arange(ndens_n, dtype=np.int64) * nbins5)[:, None]
    flat_idx = (dens_offset + bin_idx_v[None, :]).ravel()

    binned3_all = np.zeros((ntime, ndens_n, 3, nlat), dtype=np.float64)
    for t in range(ntime):
        slab = div_da.isel(time=t).values if has_time else div_da.values  # (ndens, nod2)
        slab_v = slab[:, valid]
        slab_v = np.where(np.isfinite(slab_v), slab_v, 0.0).astype(np.float64)
        binned = np.bincount(flat_idx, weights=slab_v.ravel(), minlength=ndens_n * nbins5)
        binned5_t = binned.reshape(ndens_n, nb, nlat)
        binned3_all[t] = _aggregate_to_cmip_basins(binned5_t, lat_centers)

    # Per-class meridional flux at latitude j: ψ_class(ρ_c, j) = -Σ_{φ' ≥ φ} divergence
    # (Gauss: cumsum N→S of horizontal divergence gives north flux at φ with this sign.)
    psi_class = -np.flip(np.flip(binned3_all, axis=-1).cumsum(axis=-1), axis=-1)

    # CMIP msftmrho convention: streamfunction is the cumulative integral over
    # density. Match tripyview's calc_dmoc orientation — cumsum from densest to
    # lightest (so ψ at ρ_max = ψ_class(ρ_max), ψ at ρ_min = total ≈ 0 by mass
    # conservation). For a typical AMOC this gives ψ_max > 0 at the NADW
    # interface (representing the upper-limb northward transport above ρ_c).
    psi = np.flip(np.flip(psi_class, axis=-3).cumsum(axis=-3), axis=-3)
    return psi, lat_centers


def _normalize_dmoc_dim(da):
    """Rename schema-variant dimension names to a canonical ('time', 'ndens', 'nod2')."""
    rename = {}
    if "std_dens" in da.dims:
        rename["std_dens"] = "ndens"
    if rename:
        da = da.rename(rename)
    return da


def _resolve_rho_axis(div_da, rule_std_dens):
    """Pick the rho coordinate values from rule.std_dens, then file coord, then default."""
    if rule_std_dens is not None:
        return np.asarray(rule_std_dens, dtype=np.float64)
    for coord_name in ("std_dens", "ndens"):
        if coord_name in div_da.coords:
            vals = np.asarray(div_da[coord_name].values)
            if np.issubdtype(vals.dtype, np.floating):
                return vals.astype(np.float64)
    return _FESOM2_STD_DENS.copy()


def compute_msftm_density(data, rule):
    """
    Ocean meridional overturning mass streamfunction in density space
    (CMIP msftm with branding tavg-rho-hyb-sea, a.k.a. msftmrho), kg s-1.

    Total advective transport: cumulative-summed (lat) integrated divergence
    of the resolved velocity (FESOM ``std_dens_DIV``), plus the GM bolus
    contribution (``std_dens_DIVbolus``). If ``msftm_bolus_file`` is supplied,
    that exact, required secondary input is used. Otherwise legacy no-bolus
    configurations (HR with ``Fer_GM=.false.``) remain supported — bolus files
    are detected in ``data_path`` and omitted if absent.

    Pipeline shape: prepend ``pycmor.core.gather_inputs.load_mfdataset`` so
    pycmor handles year-filtering of the primary ``std_dens_DIV`` files via
    the rule's input pattern. The bolus addend (``std_dens_DIVbolus``) is
    either pinned explicitly or discovered in ``data_path`` using the year
    range of the loaded data. Resolved and bolus coordinates must match exactly.

    Required rule attributes:
      data_path: FESOM output directory
      mesh_path: directory holding mesh.nc (or full mesh.nc path)
      basin_mask_file: path to basin_mask.nc with ``basin`` (per-node id)

    Output: DataArray (time, rho, basin, lat) in kg s-1.
    """
    if not isinstance(data, xr.Dataset) or "std_dens_DIV" not in data.data_vars:
        raise ValueError(
            "compute_msftm_density expects 'std_dens_DIV' in input data; got "
            f"{list(data.data_vars) if isinstance(data, xr.Dataset) else type(data)}"
        )
    div = _normalize_dmoc_dim(data["std_dens_DIV"])  # (time, ndens, nod2)

    data_path = rule.get("data_path")
    mesh_path = rule.get("mesh_path")
    basin_mask_file = rule.get("basin_mask_file")
    if not all([data_path, mesh_path, basin_mask_file]):
        raise ValueError("compute_msftm_density requires 'data_path', 'mesh_path', 'basin_mask_file' on the rule")

    # Add GM bolus divergence if available, matched on the resolved div's year range.
    if "time" in div.coords:
        years = sorted({int(t.year) for t in div["time"].values}) if div.sizes.get("time", 0) else None
    else:
        years = None
    pinned_bolus = rule.get("msftm_bolus_file")
    if pinned_bolus is not None:
        # The full LR workflow freezes and fingerprints this secondary input.
        # Missing files are fatal; never silently change total into resolved-only.
        bolus_ds = xr.open_dataset(pinned_bolus, decode_times=True, use_cftime=True, chunks={"time": 1})
    else:
        # Legacy rules without a frozen secondary still support configurations
        # that do not produce GM bolus output (e.g. HR with Fer_GM=false).
        bolus_ds = _open_fesom_year_files(data_path, "std_dens_DIVbolus", years)

    # Mesh + basin info
    grid_file = mesh_path if _os.path.isfile(mesh_path) else _os.path.join(mesh_path, "mesh.nc")
    with xr.open_dataset(grid_file) as m:
        lat_nodes = m["lat"].values
    basin_nodes = _load_basin_nodes(rule)

    try:
        if bolus_ds is not None:
            bolus = _normalize_dmoc_dim(bolus_ds["std_dens_DIVbolus"])
            if set(bolus.dims) != set(div.dims) or any(bolus.sizes[dim] != div.sizes[dim] for dim in div.dims):
                raise ValueError("Resolved and bolus density divergence dimensions differ")
            # Inexact reindexing used to fill mismatched samples with NaN;
            # downstream binning could then silently treat them as zero.
            div, bolus = xr.align(div, bolus, join="exact", copy=False)
            div = div + bolus
        psi, lat_centers = _msftm_density_streamfunction(div, lat_nodes, basin_nodes)
    finally:
        if bolus_ds is not None:
            bolus_ds.close()
    psi_kg = psi * _RHO0  # m³/s × kg/m³ → kg/s

    rho_coord = _resolve_rho_axis(div, rule.get("std_dens"))
    time_coord = div["time"].values if "time" in div.coords else np.arange(psi_kg.shape[0])

    da_out = xr.DataArray(
        psi_kg,
        dims=("time", "rho", "basin", "lat"),
        coords={
            "time": time_coord,
            "rho": rho_coord,
            "sector": ("basin", _label_values(_CMIP_BASIN_NAMES)),
            "lat": lat_centers,
        },
        name=rule.model_variable,
        attrs={
            "units": "kg s-1",
            "long_name": "Ocean Meridional Overturning Mass Streamfunction",
        },
    )
    return da_out.to_dataset()


def compute_msftmmpa_density(data, rule):
    """
    Ocean meridional overturning mass streamfunction due to parameterized
    mesoscale advection in density space (CMIP msftmmpa with branding
    tavg-rho-hyb-sea, a.k.a. msftmrhompa), kg s-1.

    Bolus-only contribution: identical pipeline to :func:`compute_msftm_density`
    but driven by ``std_dens_DIVbolus`` (GM bolus density-class divergence).
    Only run when ``Fer_GM=.true.`` produced bolus output; otherwise the
    rule's input pattern won't match and the rule is skipped.

    Required rule attributes: same as :func:`compute_msftm_density`.
    Output: DataArray (time, rho, basin, lat) in kg s-1.
    """
    if not isinstance(data, xr.Dataset) or "std_dens_DIVbolus" not in data.data_vars:
        raise ValueError(
            "compute_msftmmpa_density expects 'std_dens_DIVbolus' in input data; got "
            f"{list(data.data_vars) if isinstance(data, xr.Dataset) else type(data)}"
        )
    div = _normalize_dmoc_dim(data["std_dens_DIVbolus"])

    mesh_path = rule.get("mesh_path")
    basin_mask_file = rule.get("basin_mask_file")
    if not all([mesh_path, basin_mask_file]):
        raise ValueError("compute_msftmmpa_density requires 'mesh_path' and 'basin_mask_file' on the rule")

    grid_file = mesh_path if _os.path.isfile(mesh_path) else _os.path.join(mesh_path, "mesh.nc")
    with xr.open_dataset(grid_file) as m:
        lat_nodes = m["lat"].values
    basin_nodes = _load_basin_nodes(rule)

    psi, lat_centers = _msftm_density_streamfunction(div, lat_nodes, basin_nodes)
    psi_kg = psi * _RHO0

    rho_coord = _resolve_rho_axis(div, rule.get("std_dens"))
    time_coord = div["time"].values if "time" in div.coords else np.arange(psi_kg.shape[0])

    da_out = xr.DataArray(
        psi_kg,
        dims=("time", "rho", "basin", "lat"),
        coords={
            "time": time_coord,
            "rho": rho_coord,
            "sector": ("basin", _label_values(_CMIP_BASIN_NAMES)),
            "lat": lat_centers,
        },
        name=rule.model_variable,
        attrs={
            "units": "kg s-1",
            "long_name": "Ocean Meridional Overturning Mass Streamfunction Due to Parameterized Mesoscale Advection",
        },
    )
    return da_out.to_dataset()


def rechunk_time(data, rule):
    """Rechunk the dask array along the time dim to a larger block.

    Used for write-perf benches: fewer, larger netCDF chunks reduce
    per-chunk HDF5 metadata overhead during save_dataset. Controlled
    by the ``time_chunk_size`` rule attribute (integer number of time
    steps per chunk). No-op if unset or if the data has no time dim.
    """
    n = rule.get("time_chunk_size") if hasattr(rule, "get") else None
    if not n:
        return data
    n = int(n)
    time_dim = None
    for candidate in ("time", "time_counter"):
        if hasattr(data, "dims") and candidate in data.dims:
            time_dim = candidate
            break
    if time_dim is None:
        return data
    return data.chunk({time_dim: n})


# ===========================================================================
# added by LASZLO - 29.04.2026
# LPJ-GUESS depth-layered and pool loaders (mrsll, mrsol, tsl, cSoilPools)
# ===========================================================================

# LPJ-GUESS soil depth layer boundaries (in metres)
# Columns: Depth0.1, Depth0.2, ..., Depth1.5
# These represent the bottom of each 10 cm layer
_DEPTH_LAYER_BOTTOMS = np.array([0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0, 1.1, 1.2, 1.3, 1.4, 1.5])
_DEPTH_LAYER_TOPS = np.concatenate(([0.0], _DEPTH_LAYER_BOTTOMS[:-1]))
_DEPTH_LAYER_CENTRES = (_DEPTH_LAYER_TOPS + _DEPTH_LAYER_BOTTOMS) / 2.0

# Column names as they appear in the .out file header
_DEPTH_COLS = [
    "Depth0.1",
    "Depth0.2",
    "Depth0.3",
    "Depth0.4",
    "Depth0.5",
    "Depth0.6",
    "Depth0.7",
    "Depth0.8",
    "Depth0.9",
    "Depth1",
    "Depth1.1",
    "Depth1.2",
    "Depth1.3",
    "Depth1.4",
    "Depth1.5",
]

# cSoilPools pool names
_POOL_NAMES = ["Fast", "Medium", "Slow"]


def load_lpjguess_monthly_depth(data, rule):
    """
    Load LPJ-GUESS monthly depth-layered .out files.

    Format: Lon / Lat / Year / Mth / Depth0.1 / ... / Depth1.5
    Returns xr.Dataset with dims (time, sdepth, ncells).
    """
    import cftime
    import pandas as pd

    input_collection = rule.inputs[0]
    base_path = input_collection.path
    pattern_str = input_collection.pattern_str

    files = _lpjguess_files_for_years(sorted(base_path.glob(pattern_str)), rule)
    if not files:
        raise FileNotFoundError(f"No LPJ-GUESS depth files found matching {base_path}/{pattern_str}")
    logger.info(f"Loading {len(files)} LPJ-GUESS monthly depth .out files")

    frames = []
    for f in files:
        logger.info(f"  * {f}")
        df = pd.read_csv(f, sep=r"\s+")
        frames.append(df)
    df_all = pd.concat(frames, ignore_index=True)

    # Year filter: pycmor's --year-start/--year-end CLI flags propagate
    # to rule.year_start / rule.year_end via core/overrides.py. LPJ-GUESS
    # .out files hold every year inline, so filtering at the dataframe
    # level here is the only way to keep cmorized output from leaking
    # non-requested years (cli57 emitted 152 monthly files per year of
    # source data). No-op when neither bound is set.
    _ys = getattr(rule, "year_start", None)
    _ye = getattr(rule, "year_end", None)
    if _ys is not None or _ye is not None:
        _lo = _ys if _ys is not None else int(df_all["Year"].min())
        _hi = _ye if _ye is not None else int(df_all["Year"].max())
        df_all = df_all[(df_all["Year"] >= _lo) & (df_all["Year"] <= _hi)].reset_index(drop=True)
        if df_all.empty:
            raise ValueError(f"LPJ-GUESS loader: no rows in [{_lo}, {_hi}] for rule {getattr(rule, 'name', '?')}")

    years = np.sort(df_all["Year"].unique())

    # Build cell index
    coords_df = df_all[["Lon", "Lat"]].drop_duplicates()
    coords_df = coords_df.sort_values(["Lat", "Lon"], ascending=[False, True]).reset_index(drop=True)
    lon_vals = coords_df["Lon"].values
    lat_vals = coords_df["Lat"].values
    ncells = len(coords_df)

    # Time axis
    times = []
    for yr in years:
        for m in range(1, 13):
            times.append(cftime.DatetimeProlepticGregorian(int(yr), m, 15))

    n_times = len(times)
    n_depths = len(_DEPTH_COLS)
    values = np.full((n_times, n_depths, ncells), np.nan, dtype=np.float64)

    # Vectorized cell + (year, month, depth) indexing
    # (cf. load_lpjguess_monthly for rationale — iterrows held the GIL
    # long enough to break the dask LocalCluster heartbeat).
    coords_df_with_idx = coords_df.copy()
    coords_df_with_idx["_cell_idx"] = np.arange(len(coords_df_with_idx))
    df_merged = df_all.merge(coords_df_with_idx[["Lon", "Lat", "_cell_idx"]], on=["Lon", "Lat"], how="left")
    cell_idx_arr = df_merged["_cell_idx"].values
    valid = ~np.isnan(cell_idx_arr)
    cell_idx_int = cell_idx_arr[valid].astype(np.int64)
    yr_idx_arr = np.searchsorted(years, df_merged["Year"].values[valid])
    m_idx_arr = df_merged["Mth"].values[valid].astype(np.int64) - 1
    t_idx_arr = yr_idx_arr * 12 + m_idx_arr
    for d_idx, dcol in enumerate(_DEPTH_COLS):
        values[t_idx_arr, d_idx, cell_idx_int] = df_merged[dcol].values[valid]

    model_variable = rule.get("model_variable", "Total")

    # sdepth coordinate = layer centre depths (metres)
    # sdepth_bnds = layer top/bottom boundaries
    sdepth_bnds = np.column_stack([_DEPTH_LAYER_TOPS, _DEPTH_LAYER_BOTTOMS])

    da = xr.DataArray(
        values,
        dims=["time", "sdepth", "ncells"],
        coords={
            "time": times,
            "sdepth": _DEPTH_LAYER_CENTRES,
            "lon": ("ncells", lon_vals),
            "lat": ("ncells", lat_vals),
        },
        name=model_variable,
    )
    ds = da.to_dataset()

    # Add depth bounds. CF §7.1: bounds variables MUST NOT carry
    # boundary-related attrs of their own (long_name, units, standard_name,
    # axis, positive, ...). They inherit those from the parent coord at
    # read time. Setting them here trips cf §7.1 with "non matching
    # boundary related attributes: ['long_name']" against sdepth.
    ds["sdepth_bnds"] = xr.DataArray(
        sdepth_bnds,
        dims=["sdepth", "bnds"],
        attrs={},
    )
    ds["sdepth"].attrs = {
        "axis": "Z",
        "positive": "down",
        "long_name": "depth",
        "units": "m",
        "bounds": "sdepth_bnds",
    }

    source_units = rule.get("source_units")
    if source_units:
        ds[model_variable].attrs["units"] = source_units

    return _stamp_lpjguess_time_epoch(ds, base_path)


def load_lpjguess_monthly_pool(data, rule):
    """
    Load LPJ-GUESS monthly pool .out files (e.g. cSoilPools).

    Format: Lon / Lat / Year / Mth / Fast / Medium / Slow
    Returns xr.Dataset with dims (time, soilCpool, ncells).
    The soilCpool dimension has 3 values: Fast, Medium, Slow.
    """
    import cftime
    import pandas as pd

    input_collection = rule.inputs[0]
    base_path = input_collection.path
    pattern_str = input_collection.pattern_str

    files = _lpjguess_files_for_years(sorted(base_path.glob(pattern_str)), rule)
    if not files:
        raise FileNotFoundError(f"No LPJ-GUESS pool files found matching {base_path}/{pattern_str}")
    logger.info(f"Loading {len(files)} LPJ-GUESS monthly pool .out files")

    frames = []
    for f in files:
        logger.info(f"  * {f}")
        df = pd.read_csv(f, sep=r"\s+")
        frames.append(df)
    df_all = pd.concat(frames, ignore_index=True)

    # Year filter: pycmor's --year-start/--year-end CLI flags propagate
    # to rule.year_start / rule.year_end via core/overrides.py. LPJ-GUESS
    # .out files hold every year inline, so filtering at the dataframe
    # level here is the only way to keep cmorized output from leaking
    # non-requested years (cli57 emitted 152 monthly files per year of
    # source data). No-op when neither bound is set.
    _ys = getattr(rule, "year_start", None)
    _ye = getattr(rule, "year_end", None)
    if _ys is not None or _ye is not None:
        _lo = _ys if _ys is not None else int(df_all["Year"].min())
        _hi = _ye if _ye is not None else int(df_all["Year"].max())
        df_all = df_all[(df_all["Year"] >= _lo) & (df_all["Year"] <= _hi)].reset_index(drop=True)
        if df_all.empty:
            raise ValueError(f"LPJ-GUESS loader: no rows in [{_lo}, {_hi}] for rule {getattr(rule, 'name', '?')}")

    years = np.sort(df_all["Year"].unique())

    coords_df = df_all[["Lon", "Lat"]].drop_duplicates()
    coords_df = coords_df.sort_values(["Lat", "Lon"], ascending=[False, True]).reset_index(drop=True)
    lon_vals = coords_df["Lon"].values
    lat_vals = coords_df["Lat"].values
    ncells = len(coords_df)

    times = []
    for yr in years:
        for m in range(1, 13):
            times.append(cftime.DatetimeProlepticGregorian(int(yr), m, 15))

    n_times = len(times)
    n_pools = len(_POOL_NAMES)
    values = np.full((n_times, n_pools, ncells), np.nan, dtype=np.float64)

    # Vectorized cell + (year, month, pool) indexing
    # (cf. load_lpjguess_monthly for rationale).
    coords_df_with_idx = coords_df.copy()
    coords_df_with_idx["_cell_idx"] = np.arange(len(coords_df_with_idx))
    df_merged = df_all.merge(coords_df_with_idx[["Lon", "Lat", "_cell_idx"]], on=["Lon", "Lat"], how="left")
    cell_idx_arr = df_merged["_cell_idx"].values
    valid = ~np.isnan(cell_idx_arr)
    cell_idx_int = cell_idx_arr[valid].astype(np.int64)
    yr_idx_arr = np.searchsorted(years, df_merged["Year"].values[valid])
    m_idx_arr = df_merged["Mth"].values[valid].astype(np.int64) - 1
    t_idx_arr = yr_idx_arr * 12 + m_idx_arr
    for p_idx, pool in enumerate(_POOL_NAMES):
        values[t_idx_arr, p_idx, cell_idx_int] = df_merged[pool].values[valid]

    model_variable = rule.get("model_variable", "Total")

    # Character axis: the CMIP7 CV entry ``soilpools`` has out_name "type", and
    # for character coordinates the out_name becomes the *dimension* name while
    # the coordinate variable is called "sector" (DKRZ review; confirmed against
    # published MPI-ESM1-2-LR Emon.cSoilPools, char sector(type, strlen)).
    # This previously wrote string soilCpool(soilCpool) with units
    # "dimensionless", which was wrong on all three counts.
    da = xr.DataArray(
        values,
        dims=["time", "type", "ncells"],
        coords={
            "time": times,
            "lon": ("ncells", lon_vals),
            "lat": ("ncells", lat_vals),
        },
        name=model_variable,
    )
    da = _attach_label_axis(da, "type", "sector", _POOL_NAMES, "Soil Pools", standard_name=None)
    ds = da.to_dataset()

    source_units = rule.get("source_units")
    if source_units:
        ds[model_variable].attrs["units"] = source_units

    return _stamp_lpjguess_time_epoch(ds, base_path)


def clip_positive_to_zero(data, rule):
    """Values above 0 become 0; missing values stay missing (loss terms such as LR ``snm``)."""
    result = data.where(~(data > 0), 0.0)
    result.attrs = data.attrs.copy()
    result.name = data.name
    return result


def clip_negative_to_zero(data, rule):
    """Clip values < 0 to 0 (used for melt-only diagnostics).

    Combined with a sign-flipping `scale_factor`, this turns FESOM's net
    snow thickness change `thdgrsnw` (>0 accumulation, <0 melt) into the
    CMIP `snm` snow-melt rate convention (>0 = melting, 0 elsewhere).

    Has no rule attributes.
    """
    import xarray as xr  # noqa: WPS433

    if isinstance(data, xr.Dataset):
        out = data.copy()
        for v in out.data_vars:
            if out[v].dtype.kind in ("f", "i"):
                attrs = out[v].attrs
                out[v] = out[v].where((out[v] >= 0) | out[v].isnull(), 0)
                out[v].attrs = attrs
        return out
    attrs = data.attrs.copy()
    out = data.where((data >= 0) | data.isnull(), 0)
    out.attrs = attrs
    return out


def nan_to_zero(data, rule):
    """Replace NaN / fill-value sentinels with 0, leave finite values alone.

    Used for variables like `vsfcorr` (Virtual Salt Flux Correction) which
    CMIP7 documents as "set to zero in models which receive a real water
    flux" — AWI-CM is such a model, and FESOM emits all-fill output
    instead of zeros. Wherever the source is finite (e.g. if SSS restoring
    is later turned on), real values are preserved.

    Has no rule attributes.
    """
    import xarray as xr  # noqa: WPS433

    if isinstance(data, xr.Dataset):
        out = data.copy()
        for v in out.data_vars:
            if out[v].dtype.kind == "f":
                attrs = out[v].attrs
                out[v] = out[v].fillna(0)
                out[v].attrs = attrs
        return out
    attrs = data.attrs.copy()
    out = data.fillna(0)
    out.attrs = attrs
    return out


def nan_to_zero_over_ocean(data, rule):
    """Set NaN to 0 where a reference field says ocean; keep NaN over land.

    The gr counterpart of `nan_to_zero`. On the FESOM native mesh that
    step is unconditional, because nod2 is ocean-only and every fill
    means "physically zero here" (no sea ice, no river input). On the
    regridded 720x360 grid land exists and is stored as fill too, so the
    two are indistinguishable within a single file and an unconditional
    fillna would report 0 % sea ice over every continent.

    The ocean footprint is therefore taken from a reference variable that
    is wet everywhere the ocean is — sst, ssh or sss. Using a reference
    from the SAME XIOS regridding is the point: its coastline matches the
    data cell-for-cell, which a mask from any other interpolation or from
    an external dataset would not.

    Verified on the final gr output format
    (AWI-ESM3-VEG-HR-CMIP7-historical_1949_gr_bugfix, year 1851): of
    259200 cells, sst is fill in exactly 82431 (31.8 %) and that set is
    bit-identical at every timestep, while a_ice is fill in 220913 in
    January and 217582 in July. The land sets nest exactly — no cell has
    a_ice valid where sst says land, and no land cell is left unfilled by
    a_ice — so `a_ice fill AND ocean` isolates ice-free water (138482
    cells in January) with no coastal ambiguity.

    Because the reference is time-invariant, one timestep is read and no
    time alignment is needed; this step deliberately avoids the reindex
    and chunk-matching machinery that `mask_where_no_seaice` requires.

    2-D fields only. A surface ocean mask is wrong for a 3-D field, whose
    valid footprint shrinks with depth as bathymetry cuts levels off, so
    any extra dimension raises rather than silently broadcasting.

    Rule attributes:
      - ocean_ref_path: directory holding the reference files
      - ocean_ref_pattern: regex matching the reference filenames
        (e.g. ``sst\\.fesom\\.gr\\.1851\\.nc``)
      - ocean_ref_variable: variable name (e.g. 'sst')
      - ocean_mask_file: gr fx file; when set, its ocean replaces the
        reference (see below)
    """
    import xarray as xr  # noqa: WPS433

    name = rule.get("name", "?") if hasattr(rule, "get") else "?"

    from pycmor.std_lib.files import load_ocean_mask, ocean_mask_file

    # Runs without detect_missing_value write sst with 0 over land, so the
    # reference sees ocean everywhere (100 % in the dars2 piControl). The gr
    # fx file then holds the same footprint: its sftof is 0 on exactly the
    # 82431 cells sst is fill on in a run with fill.
    mask_path = ocean_mask_file(rule)
    if mask_path is not None:
        ref = load_ocean_mask(mask_path).where(lambda m: m)
    else:
        ref = _load_secondary_mf(rule, "ocean_ref_path", "ocean_ref_pattern", "ocean_ref_variable")
        # The cached loader hands back a shared object; never mutate it.
        ref = ref.copy(deep=False)

    time_dims = ("time", "time_counter")
    for tdim in time_dims:
        if tdim in ref.dims:
            ref = ref.isel({tdim: 0}, drop=True)
            break

    # Grid agreement. A reference on a different grid must fail loudly:
    # broadcasting it against the data would produce a plausible field
    # masked along the wrong coastline.
    extra = [d for d in data.dims if d not in set(ref.dims) | set(time_dims)]
    if extra:
        raise ValueError(
            f"nan_to_zero_over_ocean [{name}]: data has dimension(s) {extra} beyond the reference's "
            f"{tuple(ref.dims)}. A surface ocean mask is valid for 2-D fields only — a 3-D field's "
            "valid footprint shrinks with depth."
        )
    for d in ref.dims:
        if d not in data.dims:
            raise ValueError(
                f"nan_to_zero_over_ocean [{name}]: reference dimension {d!r} is absent from the data "
                f"({tuple(data.dims)}); reference and data are not on the same grid."
            )
        if data.sizes[d] != ref.sizes[d]:
            raise ValueError(
                f"nan_to_zero_over_ocean [{name}]: dimension {d!r} is {data.sizes[d]} in the data but "
                f"{ref.sizes[d]} in the reference; reference and data are not on the same grid."
            )

    ocean = ref.notnull()
    frac = float(ocean.mean())
    # logger.warning, not info: custom_steps uses stdlib logging, whose
    # default level filters INFO out of the shard logs.
    logger.warning(f"nan_to_zero_over_ocean [{name}]: ocean fraction {100 * frac:.1f}% of {ocean.size} cells")
    if not 0.30 <= frac <= 0.95:
        logger.warning(
            f"nan_to_zero_over_ocean [{name}]: ocean fraction {100 * frac:.1f}% is outside the expected "
            "range for a global ocean grid (~68 %). Check ocean_ref_variable — a reference that is "
            "itself masked (a sea-ice field, say) would give a mask that is far too small."
        )

    out = xr.where(ocean & data.isnull(), 0, data)
    out.attrs = data.attrs.copy()
    if hasattr(data, "name"):
        out.name = data.name
    return out


# ============================================================
# OIFS hybrid sigma-pressure vertical coordinate (alevel)
# ============================================================

# ECMWF vertical coefficient table for the L137 grid. DVALH holds the A
# coefficients in Pa and DVBH the dimensionless B coefficients, both on the 138
# half levels (interfaces) that bound the 137 full levels.
_OIFS_VTABLE_DEFAULT = "/work/ab0246/a270092/input/oifs-48r1/vtables/vtable_L137"

# Reference pressure for the dimensionless level index, CMOR convention.
_P0 = 100000.0


def _read_oifs_vtable(path):
    """Return the (A, B) half-level coefficient arrays from an OIFS vtable.

    The file is a Fortran namelist::

        &NAMVV1
         DVALH(0:)=0.,
           2.000365,
           ...
         DVBH(0:)=    0.0000000000,
           ...
        /
    """
    import pathlib

    text = pathlib.Path(path).read_text()

    def _grab(key):
        m = _re.search(rf"{key}\(0:\)=(.*?)(?=\bDV[A-Z]+\(0:\)=|/\s*\Z)", text, _re.S)
        if m is None:
            raise ValueError(f"{key} not found in OIFS vtable {path}")
        vals = [tok for tok in _re.split(r"[,\s]+", m.group(1)) if tok]
        return np.array([float(v.replace("D", "e").replace("d", "e")) for v in vals], dtype=np.float64)

    a_half = _grab("DVALH")
    b_half = _grab("DVBH")
    if a_half.size != b_half.size:
        raise ValueError(f"OIFS vtable {path}: DVALH has {a_half.size} values, DVBH has {b_half.size}")
    if not np.all(np.isfinite(a_half)) or not np.all(np.isfinite(b_half)):
        raise ValueError(f"OIFS vtable {path}: non-finite hybrid coefficients")
    return a_half, b_half


def _oifs_vtable_for_levels(rule, nlev):
    """Resolve an explicitly configured table; never use L137 for LR L91."""
    explicit = rule.get("oifs_vtable") or rule.get("model_level_table")
    if explicit:
        return str(explicit)
    directory = rule.get("oifs_vtable_dir")
    if directory:
        return str(pathlib.Path(directory) / f"vtable_L{nlev}")
    # Preserve the established HR default only when it really matches.
    if nlev == 137:
        return _OIFS_VTABLE_DEFAULT
    raise ValueError(
        f"No OIFS coefficient table configured for {nlev} model levels; "
        "set oifs_vtable/model_level_table or oifs_vtable_dir. "
        "The legacy L137 table must not be used for another vertical grid."
    )


def _target_time_bounds(ds, rule):
    """Time bounds of the output step, from the dataset or rebuilt from the rule.

    ``set_time_bounds`` cannot keep ``time_bnds`` on a DataArray (xarray will
    not attach the foreign ``bnds`` dimension), so in the model-level pipelines
    the data reaches ``add_hybrid_sigma_coordinate`` without them. Rebuild them
    from the time axis with the same function ``save_dataset`` uses, so the
    surface pressure is binned over exactly the interval the file declares.
    """
    bnds_name = ds["time"].attrs.get("bounds") or "time_bnds"
    if bnds_name in ds.variables:
        return ds[bnds_name].values
    if rule is None:
        return None
    from pycmor.std_lib.time_bounds import time_bounds

    probe = time_bounds(xr.Dataset(coords={"time": ds["time"]}), rule)
    name = probe["time"].attrs.get("bounds") or "time_bnds"
    if name in probe.variables and probe.sizes.get("time") == ds.sizes.get("time"):
        return probe[name].values
    return None


def _average_onto_time_axis(src, ds, rule=None):
    """Average a higher-frequency field onto the target dataset's time axis.

    The ``ps`` formula term has to sit on the same time axis as the variable it
    describes, but the only surface-pressure streams on the OIFS native mesh are
    sub-daily (1h, 3h, 6h). Bin the source over each output interval, which
    handles monthly and daily targets the same way and does not care whether
    the source is 1-hourly or 6-hourly.

    The source is returned untouched if it already matches the target axis,
    which is the 6hr tpt case. A point-in-time target with zero-width or no
    bounds takes the source sample at the same instant and fails if there is
    none. An interval without any source sample is an error, never a nearest
    sample: LR historical shipped the nearest 6-hourly instant as the monthly
    ps for that reason, 630 Pa rms off the monthly mean.
    """
    tgt = ds["time"]
    if src.sizes.get("time") == tgt.size and bool((src["time"].values == tgt.values).all()):
        return src

    b = _target_time_bounds(ds, rule)
    if b is not None and bool((b[:, 1] > b[:, 0]).all()):
        lo, hi = b[:, 0], b[:, 1]
        out, counts = [], []
        for i in range(len(lo)):
            sel = src.sel(time=slice(lo[i], hi[i]))
            # Half-open interval, so a sample landing exactly on the upper edge
            # belongs to the next window, not this one.
            if sel.sizes.get("time", 0) > 0 and sel["time"].values[-1] == hi[i]:
                sel = sel.isel(time=slice(None, -1))
            if sel.sizes.get("time", 0) == 0:
                raise ValueError(f"ps: no surface pressure sample in [{lo[i]}, {hi[i]})")
            counts.append(sel.sizes["time"])
            out.append(sel.mean(dim="time"))
        res = xr.concat(out, dim="time")
        res = res.assign_coords(time=tgt)
        logger.info(
            f"ps: averaged {src.sizes.get('time')} samples onto {tgt.size} output steps "
            f"({min(counts)}-{max(counts)} per step)"
        )
        return res

    try:
        res = src.sel(time=tgt.values)
    except KeyError as exc:
        raise ValueError(
            "ps: the target has no interval bounds and the surface pressure stream "
            "has no sample at every target instant"
        ) from exc
    return res.assign_coords(time=tgt)


def add_hybrid_sigma_coordinate(data, rule):
    """Replace the OIFS model-level index with a CF hybrid sigma-pressure axis.

    XIOS writes model-level output on a bare index axis::

        float model_levels(model_levels) ;
            model_levels:units = "-" ;
            model_levels:positive = "up" ;

    which pycmor mapped straight onto the data request's generic ``alevel``
    placeholder, so cli109 shipped ``alevel(alevel)`` with no standard_name, no
    bounds and no formula terms. The DKRZ review (Schupfner, Teil 2) asked for a
    concrete choice from ``CMIP7_coordinate.json`` plus the zfactors it needs.

    IFS uses a hybrid sigma-pressure coordinate, ``p = ap + b*ps``, which is the
    ``alternate_hybrid_sigma`` entry: out_name ``lev``, standard_name
    ``atmosphere_hybrid_sigma_pressure_coordinate``, units 1, positive down,
    ``must_have_bounds: yes``, z_factors ``ap: ap b: b ps: ps`` and
    z_bounds_factors ``ap: ap_bnds b: b_bnds ps: ps``.

    The A/B coefficients are not in the model output; they come from the ECMWF
    vertical table for the selected model grid, which is static for the vertical
    discretisation and ships with the model input. Full-level terms are the
    means of the bounding half levels, and the level index itself is the
    dimensionless ``ap/p0 + b``.

    Rule attributes:
      - ``oifs_vtable`` / ``model_level_table``: path to the matching vtable
      - ``oifs_vtable_dir``: directory containing vtable_L<N> (optional)
        The legacy L137 default is retained only for 137-level data.
      - ``ps_path`` / ``ps_pattern`` / ``ps_variable``: surface pressure source

    A field on the vtable's half levels themselves (``alevhalf``, one level
    more than the full levels, e.g. phalf) gets ``alternate_hybrid_sigma_half``:
    the same formula on the half-level ``ap`` and ``b``, without bounds.
    """
    if isinstance(data, xr.DataArray):
        ds = data.to_dataset()
        was_dataarray, da_name = True, data.name
    else:
        ds, was_dataarray, da_name = data, False, None

    level_dim = next((d for d in ("alevel", "alevhalf", "model_levels", "lev") if d in ds.dims), None)
    if level_dim is None:
        raise ValueError(f"add_hybrid_sigma_coordinate: no model-level dimension in dims={list(ds.dims)}")

    nlev = ds.sizes[level_dim]
    vtable = _oifs_vtable_for_levels(rule, nlev)
    a_half, b_half = _read_oifs_vtable(vtable)
    half_levels = a_half.size == nlev
    if a_half.size != nlev + 1 and not half_levels:
        raise ValueError(
            f"add_hybrid_sigma_coordinate: vtable has {a_half.size} half levels, "
            f"which does not bound {nlev} full levels on {level_dim!r}"
        )

    if half_levels:
        ap, b = a_half, b_half
    else:
        ap = 0.5 * (a_half[:-1] + a_half[1:])
        b = 0.5 * (b_half[:-1] + b_half[1:])
        ap_bnds = np.stack([a_half[:-1], a_half[1:]], axis=-1)
        b_bnds = np.stack([b_half[:-1], b_half[1:]], axis=-1)
        lev_bnds = ap_bnds / _P0 + b_bnds
    lev = ap / _P0 + b

    if level_dim != "lev":
        ds = ds.rename({level_dim: "lev"})

    ds = ds.assign_coords(lev=("lev", lev))
    ds["lev"].attrs = {
        "standard_name": "atmosphere_hybrid_sigma_pressure_coordinate",
        # CF Appendix D: a parametric coordinate declares what the formula
        # computes. Published CMIP6 files predate the requirement and omit it,
        # the CV does not mention it, and the cf-checker asks for it (4.3.3).
        "computed_standard_name": "air_pressure",
        "long_name": "hybrid sigma pressure coordinate",
        "units": "1",
        "positive": "down",
        "axis": "Z",
        "formula": "p = ap + b*ps",
        "formula_terms": "ap: ap b: b ps: ps",
        "bounds": "lev_bnds",
    }
    if half_levels:
        del ds["lev"].attrs["bounds"]
    else:
        ds["lev_bnds"] = xr.DataArray(lev_bnds, dims=("lev", "bnds"))
        # CMOR repeats formula/standard_name/units on the bounds; checked against
        # published MPI-ESM1-2-LR Amon.cli.
        ds["lev_bnds"].attrs = {
            "standard_name": "atmosphere_hybrid_sigma_pressure_coordinate",
            "units": "1",
            "formula": "p = ap + b*ps",
            "formula_terms": "ap: ap_bnds b: b_bnds ps: ps",
        }
    # CMIP7_formula_terms.json: the full-level terms are "ap" and "b", the
    # half-level ones (ap_half, b_half) "ap(k)" and "b(k)"; wcrp COORD004
    # checks the long_name against them.
    index = "(k)" if half_levels else ""
    ds["ap"] = xr.DataArray(
        ap, dims=("lev",), attrs={"long_name": f"vertical coordinate formula term: ap{index}", "units": "Pa"}
    )
    ds["b"] = xr.DataArray(b, dims=("lev",), attrs={"long_name": f"vertical coordinate formula term: b{index}"})
    if not half_levels:
        ds["ap_bnds"] = xr.DataArray(
            ap_bnds,
            dims=("lev", "bnds"),
            attrs={"long_name": "vertical coordinate formula term: ap(k+1/2)", "units": "Pa"},
        )
        ds["b_bnds"] = xr.DataArray(
            b_bnds, dims=("lev", "bnds"), attrs={"long_name": "vertical coordinate formula term: b(k+1/2)"}
        )

    ps = _load_secondary_mf(rule, "ps_path", "ps_pattern", "ps_variable")
    if rule.get("climatology_window") is not None:
        first, last = map(int, rule.get("climatology_window"))
        ps = ps.where((ps.time.dt.year >= first) & (ps.time.dt.year <= last), drop=True)
        ps = accumulate_monthly_climatology(ps, rule)
        if ps.sizes.get("time") != ds.sizes.get("time"):
            raise ValueError("Climatology surface pressure and primary time axes disagree")
        ps = ps.assign_coords(time=ds.time)
    else:
        ps = _average_onto_time_axis(ps, ds, rule)
    ps = ps.rename("ps")
    # surface_air_pressure is the CMIP7 value: CMIP7_formula_terms.json since
    # 2026-09-15 (cmip7-cmor-tables#153), confirmed in WCRP-universe#413. The CV
    # still carries the old "air_pressure" and wcrp COORD003 flags this until it
    # follows; aicc AICC003 flagged the old value on all nine model-level files.
    ps.attrs = {"standard_name": "surface_air_pressure", "long_name": "Surface Air Pressure", "units": "Pa"}
    ds["ps"] = ps

    # CMIP7_coordinate.json gives alternate_hybrid_sigma stored_direction
    # "decreasing". The ECMWF vtable runs top-first, so everything built above
    # comes out ascending (lev 1e-05 .. 0.9988, b 0 .. 0.9988) and cli114 was
    # flagged twice for it: the stored coordinate is not strictly decreasing,
    # and neither is the pressure profile the formula derives from it.
    #
    # Reverse the whole axis rather than just the coordinate. ``isel`` moves
    # every variable that has the level dimension, the field included, so the
    # data stays attached to the level it belongs to. Getting this wrong would
    # invert the atmosphere silently, which is why it is one operation and not
    # a per-variable flip.
    ds = ds.isel(lev=slice(None, None, -1))
    # The bounds pairs have to turn with it, otherwise each cell would still be
    # written [lower, upper] while the axis now runs downward.
    for bounds_name in ("lev_bnds", "ap_bnds", "b_bnds"):
        if bounds_name in ds.variables:
            flipped = ds[bounds_name].values[..., ::-1]
            ds[bounds_name] = xr.DataArray(flipped, dims=ds[bounds_name].dims, attrs=dict(ds[bounds_name].attrs))

    lev_out = np.asarray(ds["lev"].values)
    logger.info(
        f"hybrid sigma coordinate: {nlev} levels from "
        f"{vtable}, stored surface-first, "
        f"lev {lev_out[0]:.6g}..{lev_out[-1]:.6g} (decreasing)"
    )

    return ds[da_name] if was_dataarray and da_name in ds else ds


# ============================================================
# LR gap closure: atmosphere (notes/LR_gap_closure_design.md 4.6, 4.8, 4.9)
# ============================================================


def apply_variable_attributes(data, rule):
    """Add the rule's ``variable_attributes`` to the output variable.

    Runs after ``attributes.set_variable``, which writes the data-request
    attributes. A ``comment`` is appended to the data-request comment, other
    keys replace the attribute.

    set_variable applies ``variable_attributes`` itself now, the comment
    included, so the comment can already be there: it is not added twice
    (esm-piControl 3150-3179 o3 had "X X").
    """
    extra = dict(rule.get("variable_attributes") or {})
    if not extra:
        return data
    if isinstance(data, xr.DataArray):
        da = data
    else:
        name = getattr(rule, "cmor_variable", None)
        da = data[name if name in data else rule.model_variable]
    comment = extra.pop("comment", None)
    present = da.attrs.get("comment") or ""
    if comment and not (present == comment or present.endswith(" " + comment)):
        da.attrs["comment"] = " ".join(filter(None, [present, comment]))
    da.attrs.update(extra)
    return data


def sum_variables(data, rule):
    """Sum the variables ``summed_variables`` of a merged multi-file input.

    Rules list one input per term, so a missing term blocks the product as a
    missing input instead of silently giving a smaller sum.
    """
    names = list(rule.get("summed_variables") or [])
    if not names:
        raise ValueError("sum_variables needs summed_variables")
    missing = [n for n in names if n not in data]
    if missing:
        raise ValueError(f"sum_variables: {missing} not in input variables {list(data.data_vars)}")
    units = {data[n].attrs.get("units") for n in names}
    if len(units) != 1:
        raise ValueError(f"sum_variables: terms have different units {sorted(map(str, units))}")
    result = data[names[0]]
    for n in names[1:]:
        result = result + data[n]
    result.attrs = {"units": units.pop() or "1"}
    result.name = rule.model_variable
    return result


def oifs_pextra_tendency(data, rule):
    """Monthly-mean tendency from the OpenIFS budget fields ``pextra_NN``.

    With LBUD23 (switched on by listing a pextra field in XIOS, suxios.F90)
    callpar.F90 adds tendency x TSPHY of each process to the extra fields
    (UPDATE_FIELDS). With NAMCLDP LCLDBUD_TIMEINT=.false. callpar resets them
    at the start of every step, so each hourly send holds one step's
    increment and the XIOS monthly mean divided by the step length is the
    monthly-mean tendency. With the default LCLDBUD_TIMEINT=.true. they
    accumulate over the whole run instead, and a monthly mean of an
    accumulation does not give the month's tendency; the planner blocks that
    case before this step runs.

    Rule attributes:
      - ``pextra_terms``: grib numbers to add, e.g. [93, 95, 98, 102, 105, 109]
      - ``pextra_step_seconds``: TSPHY, the model time step (3600 s at LR)
      - ``scaled_units``: units of the tendency (K s-1 or s-1)
    """
    terms = rule.get("pextra_terms")
    seconds = rule.get("pextra_step_seconds")
    if not terms or not seconds:
        raise ValueError("oifs_pextra_tendency needs pextra_terms and pextra_step_seconds")
    names = [f"pextra_{int(t)}" for t in terms]
    missing = [n for n in names if n not in data]
    if missing:
        raise ValueError(f"oifs_pextra_tendency: {missing} not in input variables {list(data.data_vars)}")
    result = data[names[0]]
    for n in names[1:]:
        result = result + data[n]
    result = result / float(seconds)
    result.attrs = {"units": rule.get("scaled_units")}
    result.name = rule.model_variable
    return result


def select_lowest_model_level(data, rule):
    """Keep the lowest OpenIFS model level.

    XIOS writes model levels top first, so the lowest is the last index. A
    file already reduced to that level (a one-level zoom axis) keeps it.
    """
    for dim in data.dims:
        if "lev" in dim:
            return data.isel({dim: -1}, drop=True)
    return data


def select_climatology_window(data, rule):
    """Drop samples outside ``climatology_window`` (years, inclusive).

    An instantaneous OpenIFS stream ends on 1 January 00 UTC of the next
    year, so the last file of the window carries one sample of the year
    after it; accumulate_monthly_climatology needs exactly the window years.
    """
    first, last = map(int, rule.get("climatology_window"))
    tdim = "time" if "time" in data.dims else next(d for d in data.dims if d.startswith("time"))
    years = data[tdim].dt.year
    return data.where((years >= first) & (years <= last), drop=True)


def oifs_half_level_pressure(data, rule):
    """Pressure on the model half levels, ``a_k + b_k * ps``.

    ``data`` is surface pressure on the target time axis (a monthly
    climatology for phalf tclm; the formula is linear in ps, so the
    climatology of phalf is that of ps put through it). The coefficients come
    from the configured vtable (``oifs_vtable``), top first like the model
    levels; add_hybrid_sigma_coordinate turns the axis around afterwards.
    """
    ps = data if isinstance(data, xr.DataArray) else data[rule.get("ps_variable") or rule.model_variable]
    a_half, b_half = _read_oifs_vtable(_oifs_vtable_for_levels(rule, None))
    a = xr.DataArray(a_half, dims="model_levels", coords={"model_levels": np.arange(1.0, a_half.size + 1)})
    b = xr.DataArray(b_half, dims="model_levels", coords={"model_levels": np.arange(1.0, b_half.size + 1)})
    result = a + b * ps
    tdim = next(d for d in ps.dims if d.startswith("time"))
    result = result.transpose(tdim, "model_levels", ...)
    result["model_levels"].attrs = {"long_name": "vertical model half levels", "units": "-", "positive": "up"}
    result.attrs = {"units": "Pa"}
    result.name = rule.model_variable
    return result


# Mid-month anchors of the radiation gas climatology in minutes after 1
# January, and the day each month starts on (upd_ghgclim.F90 PP_MIN, PP_DAY).
_GHGCLIM_ANCHOR_MIN = np.array(
    [22320.0, 64980.0, 107640.0, 151560.0, 195480.0, 239400.0, 283320.0, 327960.0, 371880.0, 415800.0, 459720.0,
     503640.0]
)
_GHGCLIM_MONTH_START_DAY = [0.0, 31.0, 59.25, 90.25, 120.25, 151.25, 181.25, 212.25, 243.25, 273.25, 304.25, 334.25]


def _ghgclim_time_weights(year, step_minutes=60):
    """Weights (output month x climatology month) of the model's time interpolation.

    upd_ghgclim.F90 interpolates linearly between the 12 monthly fields,
    placed at the mid-month anchors, with its own minute count (February
    stretched to 29.25 days). The weights here average that interpolation
    over the model steps of each calendar month of ``year``.
    """
    import calendar

    weights = np.zeros((12, 12))
    for month in range(1, 13):
        days = calendar.monthrange(int(year), month)[1]
        row = np.zeros(12)
        count = 0
        for day in range(days):
            for minute in range(0, 1440, step_minutes):
                if month == 1:
                    zmin = day * 1440.0 + minute
                elif month == 2:
                    zmin = 44640.0 + min(day, 27) * 1452.8571 + minute
                else:
                    zmin = (_GHGCLIM_MONTH_START_DAY[month - 1] + day) * 1440.0 + minute
                zmin = zmin % 525960.0
                if zmin <= _GHGCLIM_ANCHOR_MIN[0]:
                    im1, im2, w1 = 11, 0, (_GHGCLIM_ANCHOR_MIN[0] - zmin) / 44640.0
                elif zmin > _GHGCLIM_ANCHOR_MIN[11]:
                    im1, im2, w1 = 11, 0, (548280.0 - zmin) / 44640.0
                else:
                    im1 = int(np.searchsorted(_GHGCLIM_ANCHOR_MIN, zmin)) - 1
                    im2 = im1 + 1
                    w1 = (zmin - _GHGCLIM_ANCHOR_MIN[im2]) / (_GHGCLIM_ANCHOR_MIN[im1] - _GHGCLIM_ANCHOR_MIN[im2])
                row[im1] += w1
                row[im2] += 1.0 - w1
                count += 1
        weights[month - 1] = row / count
    return weights


def _ghgclim_half_levels(pressure):
    """Climatology layer interfaces as yoeradghg.F90 INIT_RAD_GHG sets them (Pa)."""
    p = np.asarray(pressure, dtype=float)
    return np.concatenate([[0.0], 0.5 * (p[:-1] + p[1:]), [max(110000.0, 1.5 * p[-1] - 0.5 * p[-2])]])


def _ghgclim_latitude_weights(clim_lat, lat):
    """Index and weight of the next climatology latitude, linear in sin(lat), clamped (radghg.F90)."""
    sinlat = np.sin(np.deg2rad(np.asarray(clim_lat, dtype=float)))
    s = np.sin(np.deg2rad(np.asarray(lat, dtype=float)))
    idx = np.clip(np.searchsorted(sinlat, s) - 1, 0, sinlat.size - 2)
    w = np.clip((s - sinlat[idx]) / (sinlat[idx + 1] - sinlat[idx]), 0.0, 1.0)
    return idx, w


def oifs_ghg_climatology_field(data, rule):
    """CH4 or N2O mole fraction as the OpenIFS radiation used it.

    With NGHGRAD=16 (suecrad.F90) radiation takes CH4 and N2O not as global
    constants but from the latitude x pressure x month climatology
    ``greenhouse_gas_climatology_48r1.nc``. upd_ghgclim.F90 scales each gas
    by (the year's global mean)/(the climatology's own surface mean, cos-lat
    weighted over the 12 months of the bottom level, yomclim.F90) and
    interpolates it in time between mid-month anchors; radghg.F90
    interpolates linearly in sin(latitude) and maps the climatology layers
    onto the model layers by interpolating the accumulated gas mass in
    pressure. The global means are the input4MIPs values the model read
    (ece_cmip_ghg.F90, ``forcing_year`` = NCMIPFIXYR).

    This step repeats that calculation for the month means of ``data``, which
    is surface pressure on the target grid:

    - ``ghg_vertical: model_levels``: the model's mass-conserving layer
      mapping with the half-level pressures a + b*ps of the month-mean ps
      (``oifs_vtable``). The model applies it every radiation step with the
      instantaneous ps, so values differ slightly where a model layer spans
      a climatology layer interface.
    - ``ghg_vertical: pressure_levels``: the value at each of ``plevels``,
      i.e. of the climatology layer that contains it, which is what the
      mapping gives a thin layer there. Like the archived p19 fields it is
      not masked below the surface; ps only supplies the grid.

    Rule attributes: ``ghg_gas`` (ch4 or n2o), ``ghg_climatology_file``,
    ``ghg_forcing_file``, ``forcing_year``, ``year``, ``ghg_vertical`` and
    ``plevels`` or ``oifs_vtable``.
    """
    gas = rule.get("ghg_gas")
    vertical = rule.get("ghg_vertical")
    if gas not in ("ch4", "n2o") or vertical not in ("model_levels", "pressure_levels"):
        raise ValueError("oifs_ghg_climatology_field needs ghg_gas ch4|n2o and ghg_vertical model_levels|pressure_levels")
    ps = data if isinstance(data, xr.DataArray) else data[rule.model_variable]
    tdim = "time" if "time" in ps.dims else next(d for d in ps.dims if d.startswith("time"))

    # Month means of the target year, or the twelve months of a climatology.
    months = ps[tdim].dt.month.values
    if len(set(months.tolist())) != len(months):
        year = _resolve_year(rule)
        ps = ps.where(ps[tdim].dt.year == year, drop=True)
        # Native reductions, as in accumulate_monthly_climatology: flox starts a
        # Numba thread pool that strict per-process limits kill.
        with xr.set_options(use_flox=False):
            times = ps[tdim].groupby(f"{tdim}.month").first()
            ps = ps.groupby(f"{tdim}.month").mean(tdim).rename(month=tdim)
        ps = ps.assign_coords({tdim: times.values})
        months = np.arange(1, 13)[: ps.sizes[tdim]]
        if ps.sizes[tdim] != 12:
            raise ValueError(f"oifs_ghg_climatology_field: {ps.sizes[tdim]} months of surface pressure, expected 12")

    with xr.open_dataset(rule.get("ghg_climatology_file")) as clim:
        vmr = clim[f"{gas}_vmr"].transpose("month", "level", "latitude").values.astype(float)
        pressure = clim["pressure"].values.astype(float)
        clim_lat = clim["latitude"].values.astype(float)
    weight = np.cos(np.deg2rad(clim_lat))
    surface_mean = float((vmr[:, -1, :] * weight).sum() / (12.0 * weight.sum()))

    year = _resolve_year(rule)
    fixed = rule.get("forcing_year")
    fixed = None if fixed is None else int(fixed)
    with xr.open_dataset(rule.get("ghg_forcing_file"), decode_times=xr.coders.CFDatetimeCoder(use_cftime=True)) as f:
        series = ghg_annual_record(f[gas].load(), rule, gas)
    target = np.array([oifs_ghg_mole_fraction(year, m, series, fixed) for m in range(1, 13)]) * 1.0e-9

    # (output month, level, latitude): time-interpolated, scaled climatology
    field = np.einsum("oc,clj->olj", _ghgclim_time_weights(year), vmr)
    field *= (target / surface_mean)[:, None, None]
    field = field[np.asarray(months) - 1]

    half = _ghgclim_half_levels(pressure)
    spatial = [d for d in ps.dims if d != tdim]
    lat = ps["lat"].broadcast_like(ps.isel({tdim: 0})).transpose(*spatial).values.ravel()
    ilat, wlat = _ghgclim_latitude_weights(clim_lat, lat)

    if vertical == "pressure_levels":
        plev = np.asarray(rule.get("plevels"), dtype=float)
        k = np.clip(np.searchsorted(half, plev, side="right") - 1, 0, pressure.size - 1)
        sel = field[:, k, :]
        out = sel[:, :, ilat] * (1.0 - wlat) + sel[:, :, ilat + 1] * wlat
        level_dim, level = "pressure_levels", plev
        level_attrs = {"long_name": "vertical pressure levels", "units": "Pa", "positive": "down"}
    else:
        a_half, b_half = _read_oifs_vtable(_oifs_vtable_for_levels(rule, None))
        psv = ps.transpose(tdim, *spatial).values.reshape(ps.sizes[tdim], -1)
        nlev = a_half.size - 1
        out = np.empty((len(months), nlev, lat.size))
        dp_clim = np.diff(half)
        for i in range(len(months)):
            profile = field[i][:, ilat] * (1.0 - wlat) + field[i][:, ilat + 1] * wlat
            mass = np.concatenate([np.zeros((1, lat.size)), np.cumsum(profile * dp_clim[:, None], axis=0)])
            phl = a_half[None, :] + b_half[None, :] * psv[i][:, None]
            k = np.clip(np.searchsorted(half, phl, side="right") - 1, 0, pressure.size - 1)
            frac = (phl - half[k]) / (half[k + 1] - half[k])
            lo = np.take_along_axis(mass.T, k, axis=1)
            hi = np.take_along_axis(mass.T, k + 1, axis=1)
            acc = lo + frac * (hi - lo)
            out[i] = (np.diff(acc, axis=1) / np.diff(phl, axis=1)).T
        level_dim, level = "model_levels", np.arange(1.0, nlev + 1)
        level_attrs = {"long_name": "vertical model levels", "units": "-", "positive": "up"}

    shape = [ps.sizes[tdim], level.size] + [ps.sizes[d] for d in spatial]
    coords = {tdim: ps[tdim], level_dim: (level_dim, level, level_attrs)}
    coords.update({c: ps[c] for c in ps.coords if c != tdim and set(ps[c].dims) <= set(spatial)})
    result = xr.DataArray(out.reshape(shape).astype(np.float32), dims=[tdim, level_dim] + spatial, coords=coords)
    result.attrs = {"units": "mol mol-1"}
    result.name = rule.model_variable
    logger.info(
        f"{gas}: OpenIFS radiation climatology scaled by {target[0]:.4g}/{surface_mean:.4g} on {level.size} {level_dim}"
    )
    return result


def as_monthly_climatology(data, rule):
    """Label twelve monthly values of one year as the tclm climatology.

    For a quantity that does not change from year to year (a prescribed
    1850 concentration in piControl), the climatology over the window is the
    twelve values themselves. Times and ``climatology_years`` follow
    accumulate_monthly_climatology, so save writes the same climatology
    bounds.
    """
    window = rule.get("climatology_window")
    if window is None:
        raise ValueError("as_monthly_climatology needs climatology_window")
    first, last = map(int, window)
    tdim = "time" if "time" in data.dims else next(d for d in data.dims if d.startswith("time"))
    if sorted(data[tdim].dt.month.values.tolist()) != list(range(1, 13)):
        raise ValueError("as_monthly_climatology needs exactly the twelve months of one year")
    data = data.sortby(tdim)
    result = data.assign_coords({tdim: [np.datetime64(f"{first:04d}-{m:02d}-01") for m in range(1, 13)]})
    if tdim != "time":
        result = result.rename({tdim: "time"})
    rule.climatology_years = (first, last)
    return result


# --- Monthly sea-ice means (Pavan, 2026-12-29) --------------------------------
# FESOM averages an ice field over all steps of its XIOS freq_op, ice-free ones
# included, and sends missing where a_ice < 1e-6 at the end of that window
# (io_meandata.F90, io_xios_apply_ice_mask_*). XIOS then averages what it got:
# - freq_op 1d (a_ice, m_ice, m_snow, h_ice, ...): a monthly mean, stored or
#   computed here, covers the days with ice only;
# - freq_op 1mo (apnd, thdgrarea, dyngrarea, ...): a whole-month mean, missing
#   where the ice is gone at the end of the month.


def _aice_on_records(data, rule):
    """Daily a_ice on the records of ``data``, as mask_where_no_seaice aligns it.

    A daily record is matched to itself, an hourly one to the a_ice of its day.
    Missing where the day had no ice.
    """
    a_ice = _load_secondary_mf(rule, "aice_path", "aice_pattern", "aice_variable")
    a_ice = a_ice.reset_coords(drop=True).reindex(time=data["time"], method="nearest")
    if getattr(data, "chunks", None) and "time" in data.dims:
        a_ice = a_ice.chunk({"time": data.chunks[data.dims.index("time")]})
    return a_ice


def _ice_record_share(data, rule):
    """Share of the daily a_ice records of each record period of ``data`` that had ice."""
    a_ice = _load_secondary_mf(rule, "aice_path", "aice_pattern", "aice_variable").reset_coords(drop=True)
    return _mean_on_time_axis_of(a_ice.notnull().astype("f8"), data)


def ice_area_weighted_time_mean(data, rule):
    """Time mean weighted by sea-ice concentration: sum(A*x)/sum(A) per period.

    Replaces timeavg for intensive sea-ice quantities (SIMIP, Notz et al. 2016,
    Appendix C). A is the daily a_ice; records without ice have weight 0.
    Missing where the period had no ice. Variation within a day is not
    recoverable from daily records.
    """
    from pycmor.std_lib.timeaverage import timeavg

    weight = _aice_on_records(data, rule).fillna(0.0).where(data.notnull(), 0.0)
    total = (data.fillna(0.0) * weight).assign_coords(time=data["time"])
    weight = weight.assign_coords(time=data["time"])
    total.attrs, weight.attrs = data.attrs.copy(), {}
    total.name = weight.name = data.name
    total, weight = timeavg(total, rule), timeavg(weight, rule)
    result = total / weight.where(weight > 0)
    result = result.assign_coords(time=total["time"])
    result["time"].encoding = total["time"].encoding
    result.attrs = data.attrs.copy()
    note = "time mean weighted by the daily sea-ice area fraction, sum(A*x)/sum(A)"
    if rule.get("snow_cover_threshold") is not None:  # after mask_snow_free
        note += f", over the days with more than {float(rule.get('snow_cover_threshold'))} m of snow"
    result.attrs["processing_note"] = note
    result.name = data.name
    return result


def mask_snow_free(data, rule):
    """Snow thickness only where there is snow on the ice; missing elsewhere.

    CMIP7 asks for snd as a mean "where snow (for snow on sea ice only)", so
    samples of bare ice do not count. FESOM snow counts from 1 mm, the limit
    of its surface albedo and of sisnconc (``snow_cover_threshold``, m).
    """
    threshold = float(rule.get("snow_cover_threshold", 0.001))
    result = data.where(data > threshold)
    note = f"missing where there is at most {threshold} m of snow"
    result.attrs, result.name = dict(data.attrs, processing_note=note), data.name
    return result


def scale_by_ice_time_share(data, rule):
    """Whole-period mean of an extensive ice field that FESOM sends daily (m_ice).

    The stored monthly mean covers the days with ice; times their share of the
    month the other days count as 0. A field sent monthly is a whole-month mean
    already; it is recognised by its missing values in cells that had ice.
    """
    share = _ice_record_share(data, rule).reset_coords(drop=True).assign_coords(time=data["time"])
    lost = int(((share > 0) & data.isnull()).sum())
    if lost > 1e-3 * int((share > 0).sum()):
        raise ValueError(f"scale_by_ice_time_share: {lost} cells with ice are missing, the field was not sent daily")
    result = data * share
    result.attrs = data.attrs.copy()
    result.attrs["processing_note"] = "mean over the days with ice times their share of the month"
    result.name = data.name
    return result


def mask_where_no_seaice_in_period(data, rule):
    """Missing where the record period of ``data`` had no day with ice."""
    share = _ice_record_share(data, rule)
    result = data.where(share.reset_coords(drop=True).assign_coords(time=data["time"]) > 0)
    result.attrs = data.attrs.copy()
    result.name = data.name
    return result


def zero_where_no_seaice_in_period(data, rule):
    """0 where the record period had no ice; missing values in cells that had ice stay missing."""
    share = _ice_record_share(data, rule).reset_coords(drop=True).assign_coords(time=data["time"])
    result = data.where(data.notnull() | (share > 0), 0.0)
    result.attrs = data.attrs.copy()
    result.name = data.name
    return result


def add_secondary_field(data, rule):
    """``data`` plus the field at ``addend_path``/``addend_pattern`` on the same records."""
    other = _load_secondary_mf(rule, "addend_path", "addend_pattern", "addend_variable").reset_coords(drop=True)
    if not np.array_equal(other["time"].values, data["time"].values):
        raise ValueError("add_secondary_field: the two fields have different records")
    result = data + other.assign_coords(time=data["time"])
    result.attrs = data.attrs.copy()
    result.name = data.name
    return result


def clip_to_maximum(data, rule):
    """Values above ``clip_maximum`` become ``clip_maximum``; missing values stay missing."""
    top = float(rule.get("clip_maximum"))
    result = data.where(~(data > top), top)
    result.attrs = data.attrs.copy()
    result.name = data.name
    return result
