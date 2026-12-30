"""Surface and fixed-depth extraction, column integrals, monthly means of daily
streams and the lowest OpenIFS model level for the LR raw rules."""
from contextlib import ExitStack

import cftime
import numpy as np
import xarray as xr

from pycmor.awiesm3_lr import _select_years, daily_time, monthly_time, transform


def transform_and_surface(data, rule):
    data = transform(data, rule)
    return surface_only(data, rule)


def surface_only(data, rule):
    if rule.get('surface_layer', False):
        dims = [d for d in ('nz','nz1','nz_sfc','depth','olevel') if d in data.dims]
        if len(dims) != 1:
            raise ValueError(f'Expected one ocean depth dimension for surface extraction; found {dims}')
        if dims[0] == 'nz_sfc' and data.sizes['nz_sfc'] != 1:
            raise ValueError('Native daily surface stream must have exactly one nz_sfc layer')
        # First physical layer only; preserve missing values, including cavities.
        data = data.isel({dims[0]: 0}, drop=True)
    return data


def transform_and_target_depth(data, rule):
    return target_depth_only(transform(data, rule), rule)


def target_depth_only(data, rule):
    """One fixed depth (lr_target_depth, m) from CORE3 layer centres or interfaces.

    A level at the target is taken as is; otherwise linear in depth between the
    two bracketing levels. Missing below the sea floor if either level is
    missing; never extrapolated.
    """
    target = float(rule.get('lr_target_depth'))
    dims = [d for d in ('nz_200','nz','nz1','depth','olevel') if d in data.dims]
    if len(dims) != 1:
        raise ValueError(f'Expected one ocean depth dimension for depth selection; found {dims}')
    dim = dims[0]
    depth = np.abs(np.asarray(data[dim].values, dtype='f8'))
    if np.any(np.diff(depth) <= 0):
        raise ValueError('Ocean depth axis must increase downward')
    with xr.open_dataset(rule.get('grid_file'), decode_times=False) as mesh:
        levels = np.concatenate([mesh.depth.values, mesh.depth_bnds.values])
    if not all(np.isclose(levels, d, rtol=0, atol=1e-3).any() for d in depth):
        raise ValueError('Depth levels are not CORE3 layer centres or interfaces')
    attrs, name = dict(data.attrs), data.name
    exact = np.flatnonzero(np.isclose(depth, target, rtol=0, atol=1e-6))
    if exact.size:
        result = data.isel({dim: int(exact[0])}, drop=True)
    else:
        upper = int(np.searchsorted(depth, target))
        if upper == 0 or upper == depth.size:
            raise ValueError(f'{target} m is outside the source levels {depth.min()}-{depth.max()} m')
        weight = (target - depth[upper-1]) / (depth[upper] - depth[upper-1])
        result = (data.isel({dim: upper-1}, drop=True) * (1 - weight)
                  + data.isel({dim: upper}, drop=True) * weight)
    result.attrs, result.name = attrs, name
    return result


def vertical_integral(data, rule):
    """Column sum of a layer field times the layer thickness of the same month."""
    with xr.open_mfdataset(rule.get('lr_thickness_files'), combine='by_coords', join='exact',
                           chunks={'time': 1}) as ds:
        thickness = ds[rule.get('lr_thickness_variable')]
        if thickness.attrs.get('units') != rule.get('lr_thickness_units'):
            raise ValueError(f'Unexpected layer thickness units: {thickness.attrs.get("units")}')
        thickness = monthly_time(_select_years(thickness, rule), rule).astype('float64')
        dims = [d for d in ('nz','nz1','depth') if d in data.dims]
        if len(dims) != 1 or dims[0] not in thickness.dims:
            raise ValueError('Layer field and thickness need the same single vertical dimension')
        attrs, name = dict(data.attrs), data.name
        data, thickness = xr.align(data, thickness, join='exact')
        # Masked (cavity, below-bottom) layers contribute nothing; an all-masked
        # column stays missing.
        result = (data * thickness).sum(dims[0], min_count=1).load()
    result.attrs, result.name = attrs, name
    return result


def diatom_limitation(data, rule):
    """Diatom-carbon-weighted upper-ocean limitation from collocated monthly means."""
    data = transform(data, rule)
    depth_dims = [d for d in ('nz', 'nz1', 'depth') if d in data.dims]
    if len(depth_dims) != 1 or set(data.dims) != {'time', 'nod2', depth_dims[0]}:
        raise ValueError('Expected a monthly CORE3 limitation profile on ocean nodes')
    dim = depth_dims[0]
    with xr.open_dataset(rule.get('grid_file'), decode_times=False) as mesh:
        centres = mesh.depth.values
        edges = mesh.depth_bnds.values
    if (edges.shape != (centres.size + 1,) or edges[0] != 0 or not np.all(np.diff(edges) > 0)
            or centres.shape != data[dim].shape or not np.allclose(data[dim], centres, rtol=0, atol=1e-4)):
        raise ValueError('Limitation depths must match the CORE3 layer centres and interfaces')
    limit = rule.get('lr_weighted_depth')
    if not 0 < limit <= edges[-1]:
        raise ValueError('Weighted depth is outside the CORE3 water column')
    stop = np.searchsorted(edges[:-1], limit)
    upper = {dim: slice(0, stop)}
    remaining = xr.DataArray(limit - edges[:stop], dims=(dim,), coords={dim: data[dim].isel(upper)})

    with ExitStack() as stack:
        def monthly_input(key):
            ds = stack.enter_context(xr.open_mfdataset(rule.get(key + '_files'), combine='by_coords',
                                                       join='exact', chunks={'time': 1}))
            field = ds[rule.get(key + '_variable')]
            if field.attrs.get('units') != rule.get(key + '_units'):
                raise ValueError(f'Unexpected units for {field.name}: {field.attrs.get("units")}')
            field = monthly_time(_select_years(field, rule), rule)
            # XIOS uses an unindexed nod2 dimension. Checking only indexed
            # coordinates would allow a reordered latitude/longitude array.
            if field.sizes != data.sizes or not field.coords.to_dataset().equals(data.coords.to_dataset()):
                raise ValueError(f'{field.name} must match the limitation months, nodes and depth levels')
            return field.isel(upper).astype('float64')

        biomass = monthly_input('lr_biomass')
        thickness = monthly_input('lr_thickness')
        limitation = data.isel(upper)
        for field in (limitation, biomass, thickness):
            if 'time: mean' not in field.attrs.get('cell_methods', '') and field.attrs.get('online_operation') != 'average':
                raise ValueError(f'Expected a monthly mean for {field.name}')
        valid = (np.isfinite(limitation) & np.isfinite(biomass) & (biomass > 0)
                 & np.isfinite(thickness) & (thickness > 0))
        weights = (biomass * np.minimum(thickness, remaining)).where(valid)
        total = weights.sum(dim)
        mean = (limitation * weights).sum(dim) / total.where(total > 0)
        result = mean.compute(scheduler='synchronous')
    result.attrs, result.name = dict(data.attrs), data.name
    return result


def daily_to_monthly_mean(data, rule):
    """Monthly mean of a complete daily-mean stream, labelled at mid-month."""
    data = daily_time(data, rule)
    calendar = data.time.dt.calendar
    key = (data.time.dt.year * 100 + data.time.dt.month).rename('month')
    monthly = data.groupby(key).mean('time', keep_attrs=True)
    times = []
    for value in monthly.month.values:
        year, month = divmod(int(value), 100)
        start = cftime.datetime(year, month, 1, calendar=calendar)
        stop = cftime.datetime(year + (month == 12), month % 12 + 1, 1, calendar=calendar)
        times.append(start + (stop - start) / 2)
    monthly = monthly.rename(month='time').assign_coords(time=times)
    monthly.attrs = dict(data.attrs)
    return monthly


def transform_and_lowest_level(data, rule):
    return lowest_model_level(transform(data, rule), rule)


def lowest_model_level(data, rule):
    """OpenIFS model level N (the one next to the surface) of a 1..N, top-first axis."""
    if 'model_levels' not in data.dims:
        raise ValueError('Expected an OpenIFS model_levels dimension')
    levels = np.asarray(data.model_levels.values)
    if not np.array_equal(levels, np.arange(1, levels.size + 1)):
        raise ValueError('Expected model levels 1..N ordered top to surface')
    return data.isel(model_levels=-1, drop=True)


def _date_key(t):
    t = t.to_pydatetime() if hasattr(t, 'to_pydatetime') else t
    if isinstance(t, np.datetime64):
        import pandas as pd
        t = pd.Timestamp(t).to_pydatetime()
    return (t.year, t.month, t.day, t.hour, t.minute, t.second)


def _monthly_surface_climatology(paths, variable):
    """Mean surface pressure per calendar month over yearly files, every year equal.

    The same average as custom_steps.accumulate_monthly_climatology.
    """
    import netCDF4
    total = 0.0
    for path in paths:
        with netCDF4.Dataset(path) as ds:
            time = ds['time_counter']
            stamps = netCDF4.num2date(time[:], time.units, getattr(time, 'calendar', 'standard'),
                                      only_use_cftime_datetimes=True)
            if [t.month for t in stamps] != list(range(1, 13)) or len({t.year for t in stamps}) != 1:
                raise ValueError(f'mask_below_surface: {path} does not hold the twelve months of one year')
            total = total + np.ma.filled(ds[variable][:].astype(float), np.nan)
    return total / len(paths)


def mask_below_surface(data, rule):
    """Set pressure levels below the surface to missing ("where air").

    The CMIP7 pressure-level products with the ``-air`` branding have
    ``area: time: mean where air`` (or ``time: point`` for snapshots) in their
    cell_methods. OpenIFS writes every requested level everywhere and
    extrapolates below the ground, so without this the files hold values for
    1000 hPa over Tibet and Antarctica.

    A snapshot (``surface_pressure_point``) is masked exactly with the
    instantaneous surface pressure at the same time stamp. A daily or monthly
    mean is masked where the level lies below the mean surface pressure of
    that interval, from every sample of the stream in it; the mean over only
    the times with air cannot be recovered from a mean that already includes
    the extrapolated values. A monthly climatology (``surface_pressure_files``,
    one per year of its window) is masked with the mean over the years of the
    monthly surface pressure. Values above the ground are not changed.
    """
    import netCDF4
    level = [d for d in data.dims if str(d).startswith(('pressure_levels', 'plev'))]
    if not level and rule.get('target_plevel') is not None:
        # single-level products (ta700, wap500): extract_single_plevel dropped the level
        level, p = None, np.array([float(rule.get('target_plevel'))])
    elif len(level) != 1:
        raise ValueError(f'mask_below_surface: expected one pressure dimension, got {dict(data.sizes)}')
    else:
        level = level[0]
        units = str(data[level].attrs.get('units', 'Pa')).strip()
        # pint writes the spelled-out names (the prescribed GHG levels come out as 'pascal')
        scale = {'Pa': 1.0, 'pascal': 1.0, 'hPa': 100.0, 'hectopascal': 100.0, 'mbar': 100.0}.get(units)
        if scale is None:
            raise ValueError(f'mask_below_surface: pressure in {units!r}, expected Pa or hPa')
        p = data[level].values.astype(float) * scale
    variable = rule.get('surface_pressure_variable', 'sp')
    climatology = rule.get('surface_pressure_files')
    times = data['time'].values
    if not climatology:
        with netCDF4.Dataset(rule.get('surface_pressure_file')) as ds:
            sp = np.ma.filled(ds[variable][:].astype(float), np.nan)
            time = ds['time_counter']
            calendar = getattr(time, 'calendar', 'standard')
            stamps = netCDF4.num2date(time[:], time.units, calendar, only_use_cftime_datetimes=True)
        keys = [_date_key(t) for t in stamps]
    if climatology:
        months = [_date_key(t)[1] for t in times]
        if months != list(range(1, 13)):
            raise ValueError(f'mask_below_surface: a climatology needs the months 1 to 12, got {months}')
        ps = _monthly_surface_climatology(climatology, variable)
    elif rule.get('surface_pressure_point'):
        index = {k: i for i, k in enumerate(keys)}
        missing = [t for t in times if _date_key(t) not in index]
        if missing:
            raise ValueError(f'mask_below_surface: no surface pressure at {missing[:3]} ({len(missing)} stamps)')
        ps = sp[[index[_date_key(t)] for t in times]]
    else:
        frequency = str(rule.get('compound_name')).split('.')[3]
        if frequency not in ('day', 'mon'):
            raise ValueError(f'mask_below_surface: mean masking for {frequency} is not defined')
        step = (stamps[1] - stamps[0]).total_seconds() if len(stamps) > 1 else None
        epoch = 'seconds since 1800-01-01 00:00:00'
        seconds = np.asarray(cftime.date2num(list(stamps), epoch, calendar), dtype=float)
        if np.any(np.diff(seconds) <= 0):
            raise ValueError('mask_below_surface: surface pressure time axis is not increasing')
        ps = []
        for t in times:
            y, m, d = _date_key(t)[:3]
            if frequency == 'day':
                lo = cftime.datetime(y, m, d, calendar=calendar)
                hi = lo + (cftime.datetime(2001, 1, 2, calendar=calendar) - cftime.datetime(2001, 1, 1, calendar=calendar))
            else:
                lo = cftime.datetime(y, m, 1, calendar=calendar)
                hi = cftime.datetime(y + (m == 12), m % 12 + 1, 1, calendar=calendar)
            first, last = np.searchsorted(seconds, cftime.date2num([lo, hi], epoch, calendar), side='left')
            inside = list(range(first, last))
            length = (hi - lo).total_seconds()
            expected = round(length / step) if step and step <= 86400 else 1
            if len(inside) != expected:
                raise ValueError(f'mask_below_surface: {len(inside)} surface pressure samples in {lo} to {hi}, '
                                 f'expected {expected}')
            ps.append(sp[inside].mean(axis=0))
        ps = np.stack(ps)
    # a Dataset also has time_bnds; take the dimensions of its widest timed variable
    main = data if isinstance(data, xr.DataArray) else max(
        (v for v in data.data_vars.values() if 'time' in v.dims), key=lambda v: v.ndim)
    horizontal = [dim for dim in main.dims if dim not in ('time', level)]
    if tuple(data.sizes[dim] for dim in horizontal) != ps.shape[1:]:
        raise ValueError(f'mask_below_surface: surface pressure {ps.shape[1:]} does not fit {dict(data.sizes)}')
    ps = xr.DataArray(ps, dims=('time', *horizontal))
    air = (p[0] <= ps) if level is None else (xr.DataArray(p, dims=(level,)) <= ps)
    if isinstance(data, xr.Dataset):
        return data.assign({k: v.where(air) for k, v in data.data_vars.items() if set(air.dims) <= set(v.dims)})
    with xr.set_options(keep_attrs=True):
        return data.where(air)


def remove_global_area_mean(data, rule):
    """Subtract the area mean over the sea at every time: zos is dynamic sea level.

    The weights are the mesh cell_area that areacello publishes, taken over the
    nodes that hold a value (ice-shelf cavities are missing in the FESOM output),
    so the published zos has zero area mean with the published areacello.
    """
    with xr.open_dataset(rule.get('grid_file')) as mesh:
        area = mesh['cell_area'].values.astype(float)
    dims = [d for d in data.dims if data.sizes[d] == area.size]
    if len(dims) != 1:
        raise ValueError(f'Mesh cell_area of {area.size} nodes does not fit dimensions {dict(data.sizes)}')
    weight = xr.DataArray(area, dims=dims).where(data.notnull())
    mean = (data.astype(float) * weight).sum(dims[0]) / weight.sum(dims[0])
    result = data - mean.astype(data.dtype)
    result.attrs = dict(data.attrs)
    result.encoding = dict(data.encoding)
    result.name = data.name
    return result
