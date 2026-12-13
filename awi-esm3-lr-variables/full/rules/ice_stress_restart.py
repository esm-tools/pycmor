"""Recover the first monthly FESOM stress sample from the actual branch restart."""
import copy
from pathlib import Path

import netCDF4
import numpy as np
import xarray as xr


def configure(doc, config, year):
    rule = doc['rules'][0]
    product = rule['compound_name'].split('.')[1]
    experiment = Path(config['experiment'])
    leg = config['leg']
    if not leg.startswith(f'{year}0101-') or Path(rule['inputs'][0]['path']) != experiment/'outdata/fesom':
        raise ValueError('Ice restart must belong to the first leg of this experiment')
    from leg_files import leg_file  # the restart the leg started from, also without its run directory
    restart = leg_file(experiment, leg, 'fesom.{year}-01-01.ice.restart', year=year)
    components = ['sigma11', 'sigma22'] + (['sigma12'] if product == 'sistressmax' else [])
    files = {name: str(restart/(name+'.nc')) for name in ['area', *components]}
    mesh = Path(config['mesh_dir'])/'elem2d.out'
    if not mesh.is_file() or not all(Path(path).is_file() for path in files.values()):
        raise ValueError(f'MISSING_INITIAL_ICE_STRESS: {restart} or {mesh}')
    rule.update(ice_stress_restart=files, ice_stress_triangles=str(mesh))
    # The global history of this year's file, not a variable history (CF
    # Appendix A), nor the comment that every file of the dataset shares.
    rule['history_note'] = f'The January {year} sea-ice stress and ice mask use the FESOM branch restart.'
    doc['pipelines'] = copy.deepcopy(doc['pipelines'])
    steps = next(p['steps'] for p in doc['pipelines'] if p['name'] == rule['pipelines'][0])
    select = next(i for i, step in enumerate(steps) if step.endswith(':select_monthly_point_samples'))
    steps.insert(select, f'script://{Path(__file__).resolve()}:prepend_initial_stress')
    return [mesh, *map(Path, files.values())]


def initial_stress(files, triangles_path, elements):
    fields = {}
    clock = None
    for name, path in files.items():
        with netCDF4.Dataset(path) as ds:
            var = ds[name]
            dimension = 'node' if name == 'area' else 'elem'
            if var.dimensions != ('time', dimension) or var.shape[0] != 1:
                raise ValueError(f'Unexpected FESOM restart dimensions for {name}')
            stamp = (float(ds['time'][0]), int(ds['iter'][0]))
            if clock is not None and clock != stamp:
                raise ValueError('FESOM restart component times differ')
            clock = stamp
            if name != 'area' and (var.units not in ('N/m', 'N m-1') or var.shape[1] != elements):
                raise ValueError(f'Unexpected FESOM stress units or grid for {name}')
            fields[name] = np.ma.filled(var[0], np.nan).astype('float32')
    with open(triangles_path) as mesh:
        count = int(mesh.readline())
        triangles = np.loadtxt(mesh, dtype=np.int32) - 1
    area = fields['area']
    if (count != elements or triangles.shape != (elements, 3) or triangles.min() < 0
            or triangles.max() >= area.size or not np.isfinite(area).all()):
        raise ValueError('Restart ice cover and mesh connectivity do not agree')
    # FESOM io_xios_apply_ice_mask_2d_elem uses the maximum of the three nodes.
    ice = area[triangles].max(axis=1) >= 1.e-6
    if 'sigma12' in fields:
        values = np.sqrt(((fields['sigma11'] - fields['sigma22']) / 2)**2 + fields['sigma12']**2)
    else:
        values = (fields['sigma11'] + fields['sigma22']) / 2
    if not np.isfinite(values[ice]).all():
        raise ValueError('Invalid restart stress on ice-covered elements')
    return np.where(ice, values, np.nan)


def prepend_initial_stress(data, rule):
    year = int(rule.get('year_start'))
    first = data.time.isel(time=0)
    if (data.dims != ('time', 'elem') or int(first.dt.year) != year or int(first.dt.month) != 2
            or int(first.dt.day) != 1 or int(first.dt.hour) != 0):
        raise ValueError('Expected February 1 as the first regular sea-ice snapshot')
    values = initial_stress(rule.get('ice_stress_restart'), rule.get('ice_stress_triangles'), data.sizes['elem'])
    stamp = first.values[()]
    january = (np.datetime64(f'{year:04d}-01-01') if isinstance(stamp, np.datetime64)
               else stamp.replace(month=1))
    sample = data.isel(time=slice(0, 1)).copy(data=values[None, :]).assign_coords(time=[january])
    return xr.concat([sample, data], dim='time', coords='minimal', compat='equals', join='exact')
