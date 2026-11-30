"""Independent source checks for scientifically sensitive LR products.

Uses netCDF4/NumPy, never converter steps or their derived values. Checks are
bounded by an ocean surface slab. Unsupported science is explicitly recorded.
"""
from pathlib import Path
import re

import netCDF4
import numpy as np
from cf_units import Unit


SURFACE_MEANS={'ocean.tos.tavg-u-hm-sea.mon.glb': 'sst',
               'ocean.sos.tavg-u-hm-sea.mon.glb': 'sss',
               'ocean.sos.tavg-u-hm-sea.mon.30S-90S': 'sss'}


def verify_qc(paths, output, requested):
    import json
    requested=list(dict.fromkeys(k.split(':')[0] for k in requested))
    reports={}
    for p in Path(output).glob('qc_*.json'):
        reports.update(json.loads(p.read_text()))
    layout=Path(output)/'output_layout.json'
    relocations=json.loads(layout.read_text()).get('files',{}) if layout.is_file() else {}
    executions={}
    for p in Path(output).glob('checker_execution_*.json'):
        evidence=json.loads(p.read_text())
        for name in evidence.get('files',[]):
            executions[str(Path(relocations.get(name,name)).resolve())]=(p,evidence)
    checked=[]
    execution_reports=set()
    for path in paths:
        result=reports.get(str(path))
        if result is None:
            result=next((v for k,v in reports.items() if Path(k).resolve()==Path(path).resolve()),None)
        if not result:raise ValueError(f'Missing QC sidecar entry for {path}')
        present={k.split(':')[0] for k in result}
        if not set(requested)<=present:
            raise ValueError(f'Missing QC suites for {path}: {set(requested)-present}; got {present}')
        for checker in requested:
            suite=next(v for k,v in result.items() if k.split(':')[0]==checker)
            if not isinstance(suite,dict) or not suite.get('possible_points'):
                raise ValueError(f'Empty QC suite for {path}: {checker}')
        execution=executions.get(str(Path(path).resolve()))
        if execution is None:
            raise ValueError(f'Missing checker execution evidence for {path}')
        execution_path,evidence=execution
        if (evidence.get('status') not in ('COMPLETED','COMPLETED_WITH_FINDINGS')
                or evidence.get('returncode') not in (0,1)
                or evidence.get('checker_exception')):
            raise ValueError(f'Checker execution incomplete for {path}: {execution_path}')
        suites={k.split(':')[0] for k in evidence.get('requested_suites',[])}
        if not set(requested)<=suites:
            raise ValueError(f'Checker execution omitted requested suites for {path}')
        execution_reports.add(str(execution_path))
        checked.append(str(path))
    return dict(status='CHECKERS_COMPLETED',files=checked,checkers=requested,
                execution_reports=sorted(execution_reports),
                limitations='Reports exist; all findings remain visible and require review.')


def source_check(task, cfg, paths):
    compound=task['compound']
    if compound in ('land.dcw.tavg-u-hxy-lnd.day.glb', 'land.dsn.tavg-u-hxy-lnd.day.glb',
                    'land.dslw.tavg-u-hxy-lnd.day.glb'):
        return verify_storage_change(task, cfg, paths)
    if compound in ('seaIce.sistressave.tpt-u-hxy-si.mon.glb', 'seaIce.sistressmax.tpt-u-hxy-si.mon.glb'):
        return verify_ice_stress(task, cfg, paths)
    if compound in ('seaIce.sivol.tavg-u-hm-u.day.nh', 'seaIce.sivol.tavg-u-hm-u.day.sh'):
        return verify_daily_ice_volume(task, cfg, paths)
    if compound == 'ocean.basin.ti-u-hxy-u.fx.glb':
        return verify_basin(cfg, paths)
    if compound.split('.')[1] in ('detoc','dissoc','zmeso','zmicro','zooc') and '.tavg-ol-' in compound and '.day.' in compound:
        return verify_full_daily(task, cfg, paths)
    if compound not in SURFACE_MEANS:
        return dict(status='NOT_IMPLEMENTED',compared_values=0,
                    limitation='Independent value audit is separate from conversion/basic checks.')
    rule=dict(cfg.get('inherit',{}),**cfg['rules'][0])
    inputs=rule['inputs'];var=SURFACE_MEANS[compound]
    source=[]
    for inp in inputs:
        source.extend(p for p in sorted(Path(inp['path']).iterdir()) if re.fullmatch(inp['pattern'],p.name))
    if rule.get('surface_area_file'):
        with netCDF4.Dataset(rule['surface_area_file']) as mesh:
            v=mesh['nod_area'];z=next(i for i,n in enumerate(v.dimensions) if n!='nod2')
            select=[slice(None)]*v.ndim;select[z]=0
            weights=np.ma.filled(v[tuple(select)],0.).astype('f8')
    else:
        with netCDF4.Dataset(rule['grid_file']) as mesh:
            weights=np.asarray(mesh['cell_area'][:],dtype='f8')
    monthly={};source_units=None
    for path in source:
        with netCDF4.Dataset(path) as ds:
            v=ds[var];source_units=v.units
            t=next(ds[n] for n in ('time','time_counter') if n in ds.variables)
            dates=netCDF4.num2date(t[:],t.units,getattr(t,'calendar','standard'))
            for ti,date in enumerate(dates):
                if date.year != task['year']:continue
                slab=np.ma.masked_invalid(np.ma.asarray(v[ti],dtype='f8')).reshape(-1)
                valid=~np.ma.getmaskarray(slab)
                if compound.endswith('.30S-90S'):
                    latitude = np.ma.filled(ds['lat'][:], np.nan)
                    if latitude.shape != weights.shape or not np.isfinite(latitude).all():
                        raise ValueError('Missing FESOM surface latitudes')
                    valid &= latitude <= -30.
                if slab.size!=weights.size or weights[valid].sum()<=0:
                    raise ValueError('Invalid native surface mean geometry/coverage')
                mean=float(np.sum(slab.data[valid]*weights[valid])/weights[valid].sum())
                monthly.setdefault((date.year,date.month),[]).append(mean)
    expected={key:float(np.mean(values)) for key,values in monthly.items()}
    compared=0;max_error=0.
    for path in paths:
        with netCDF4.Dataset(path) as ds:
            v=ds[compound.split('.')[1]];t=ds['time']
            dates=netCDF4.num2date(t[:],t.units,t.calendar)
            for i,date in enumerate(dates):
                want=Unit(source_units).convert(expected[date.year,date.month],Unit(v.units))
                actual=float(v[i].squeeze());error=abs(want-actual)
                if not np.isclose(want,actual,rtol=2e-5,atol=2e-5):
                    raise ValueError(f'{compound}: area-weighted source mean {want} != {actual}')
                compared+=1;max_error=max(max_error,error)
    if compared!=12:raise ValueError('Surface mean check needs all twelve months')
    return dict(status='PASS',compared_values=compared,max_absolute_error=max_error,
                scope='Every monthly scalar, calculated independently from all exposed native surface nodes.')


def _primary_files(rule):
    return sorted({p for inp in rule['inputs'] for p in Path(inp['path']).iterdir()
                   if p.is_file() and re.fullmatch(inp['pattern'], p.name)})


def _compare_values(expected, actual, label):
    expected=np.ma.masked_invalid(np.ma.asarray(expected,dtype='f8'))
    actual=np.ma.masked_invalid(np.ma.asarray(actual,dtype='f8'))
    if expected.shape != actual.shape or not np.array_equal(
            np.ma.getmaskarray(expected),np.ma.getmaskarray(actual)):
        raise ValueError(label+': source/output shape or missing-value masks differ')
    if not np.allclose(expected.compressed(),actual.compressed(),rtol=2e-5,atol=2e-5):
        raise ValueError(label+': independent raw-value mismatch')
    return float(np.max(np.abs(expected.compressed()-actual.compressed()))) if expected.count() else 0.


def _model_land(rule):
    """The land the conversion masked to (F64), from the same OpenIFS geography."""
    import importlib.util
    spec=importlib.util.spec_from_file_location(
        'lr_requested_land_audit',Path(__file__).resolve().parents[1]/'rules/requested_land.py')
    land=importlib.util.module_from_spec(spec);spec.loader.exec_module(land)
    return land._geography(rule['land_grib_program'],rule['land_grib_file'],rule['land_grid_file'])[0]


def verify_storage_change(task, cfg, paths):
    """Independently check every daily water-storage difference, including Jan 1."""
    from contextlib import ExitStack
    from input_streams import date_tuple
    rule=dict(cfg.get('inherit',{}),**cfg['rules'][0])
    land=_model_land(rule) if rule.get('lr_mask_to_model_land') else None
    output_name=task['compound'].split('.')[1]
    weights = {'dcw': {'src': 1.}, 'dsn': {'sd': 1.},
               'dslw': dict(zip(('swvl1', 'swvl2', 'swvl3', 'swvl4'), (.07, .21, .72, 1.89)))}[output_name]
    files=_primary_files(rule)
    boundary = rule.get('land_boundary_records', {})
    initial_year = rule.get('missing_initial_storage_day')
    compared=0;maximum=0.;seen=[]
    with ExitStack() as stack:
        sources = {}
        dates = None
        for path in files:
            source = stack.enter_context(netCDF4.Dataset(path))
            st = next(source[n] for n in ('time','time_counter') if n in source.variables)
            times = [date_tuple(d) for d in netCDF4.num2date(st[:], st.units, getattr(st,'calendar','standard'))]
            if dates is not None and times != dates:
                raise ValueError('Storage inputs have different dates')
            dates = times
            for name in weights.keys() & source.variables.keys():
                if name in sources:
                    raise ValueError(f'Duplicate storage input: {name}')
                sources[name] = source[name]
        if sources.keys() != weights.keys():
            raise ValueError('Missing storage inputs for audit')
        previous = None
        if initial_year is None:
            previous = sum(weight * np.ma.asarray(
                stack.enter_context(netCDF4.Dataset(boundary[name]['file']))[name][boundary[name]['index']],
                dtype='f8') for name, weight in weights.items())
        elif dates[0][:3] != (initial_year, 1, 1):
            raise ValueError('Unexpected initial storage date')
        for path in sorted(paths):
            output=stack.enter_context(netCDF4.Dataset(path));t=output['time'];v=output[output_name]
            for ti,date in enumerate(netCDF4.num2date(t[:],t.units,getattr(t,'calendar','standard'))):
                key=date_tuple(date);si=len(seen)
                if si >= len(dates) or key != dates[si]:
                    raise ValueError('Storage audit date mismatch')
                current = sum(weight * np.ma.asarray(sources[name][si], dtype='f8') for name, weight in weights.items())
                want = (np.ma.masked_all(current.shape) if previous is None else (current-previous)*1000.)
                if land is not None:
                    want=np.ma.masked_where(~land.reshape(want.shape),want)
                error=_compare_values(want,np.ma.asarray(v[ti]).reshape(want.shape),output_name)
                previous=current
                maximum=max(maximum,error);compared+=want.count();seen.append(key)
        if seen!=dates:raise ValueError('Storage audit does not cover every original daily record')
    return dict(status='PASS',compared_values=int(compared),max_absolute_error=maximum,
                missing_initial_day=initial_year is not None, valid_days=len(seen)-int(initial_year is not None),
                scope='Every daily time, native cell and missing-value mask.')


def verify_ice_stress(task, cfg, paths):
    """Check the point time, mask and two stress invariants on the native elements."""
    from contextlib import ExitStack
    from input_streams import date_tuple
    rule = dict(cfg['inherit'], **cfg['rules'][0])
    product = task['compound'].split('.')[1]
    year = task['year']
    patterns = {'11': rule['inputs'][0]['pattern'], '22': rule['sgm22_pattern']}
    if product == 'sistressmax':
        patterns['12'] = rule['sgm12_pattern']
    rows = {}
    with ExitStack() as stack:
        for component, pattern in patterns.items():
            directory = Path(rule['inputs'][0]['path'] if component == '11' else rule[f'sgm{component}_path'])
            for source in directory.iterdir():
                if not re.fullmatch(pattern, source.name):
                    continue
                ds = stack.enter_context(netCDF4.Dataset(source))
                t = ds['time']
                for i, date in enumerate(netCDF4.num2date(t[:], t.units, t.calendar)):
                    if date.year == year:
                        rows.setdefault(date_tuple(date), {})[component] = (ds['sgm'+component], i)
        restart = rule.get('ice_stress_restart')
        first = (year, 1, 1, 0, 0, 0)
        if restart:
            with netCDF4.Dataset(restart['area']) as ds:
                area = np.asarray(ds['area'][0])
            tri = np.loadtxt(rule['ice_stress_triangles'], skiprows=1, dtype=int)-1
            open_water = np.all(area[tri] < 1e-6, axis=1)
            rows[first] = {c: (stack.enter_context(netCDF4.Dataset(restart['sigma'+c]))['sigma'+c], 0)
                           for c in patterns}
        seen = []
        compared = 0
        maximum = 0.
        for path in sorted(paths):
            ds = stack.enter_context(netCDF4.Dataset(path))
            t = ds['time']
            for i, date in enumerate(netCDF4.num2date(t[:], t.units, t.calendar)):
                key = date_tuple(date)
                fields = {c: np.ma.asarray(v[j], dtype='f8') for c, (v, j) in rows[key].items()}
                expected = ((fields['11']+fields['22'])/2 if product == 'sistressave' else
                            np.hypot((fields['11']-fields['22'])/2, fields['12']))
                if restart and key == first:
                    expected = np.ma.masked_where(open_water, expected)
                maximum = max(maximum, _compare_values(expected, ds[product][i], product))
                compared += expected.count()
                seen.append(key)
        if seen != [(year, m, 1, 0, 0, 0) for m in range(1, 13)]:
            raise ValueError('Ice stress audit requires twelve month-start instants')
    return dict(status='PASS', compared_values=int(compared), max_absolute_error=maximum,
                scope='Every sea-ice stress value and mask at the twelve original month-start instants.')


def verify_daily_ice_volume(task, cfg, paths):
    """Recalculate every hemispheric daily integral from m_ice and surface area."""
    from contextlib import ExitStack
    from input_streams import date_tuple
    rule=dict(cfg.get('inherit',{}),**cfg['rules'][0])
    checked=0;maximum=0.;wanted={}
    with ExitStack() as stack:
        mesh=stack.enter_context(netCDF4.Dataset(rule['grid_file']))
        lat=next(mesh[n] for n in ('lat','latitude') if n in mesh.variables)[:]
        if rule.get('surface_area_file'):
            diag=stack.enter_context(netCDF4.Dataset(rule['surface_area_file']))
            area=diag['nod_area'];select=[slice(None)]*area.ndim
            select[next(i for i,n in enumerate(area.dimensions) if n!='nod2')]=0
            weights=np.ma.filled(area[tuple(select)],0.).astype('f8')
        else:
            weights=np.ma.filled(next(mesh[n] for n in ('cell_area','cluster_area') if n in mesh.variables)[:],0.).astype('f8')
        north=task['compound'].endswith('.nh')
        weights=weights*((lat>=0) if north else (lat<0))
        for filename in _primary_files(rule):
            source=stack.enter_context(netCDF4.Dataset(filename));v=source['m_ice']
            t=next(source[n] for n in ('time','time_counter') if n in source.variables)
            for ti,date in enumerate(netCDF4.num2date(t[:],t.units,getattr(t,'calendar','standard'))):
                key=date_tuple(date)
                if key in wanted:raise ValueError('Duplicate source ice-volume date')
                wanted[key]=float(np.sum(np.ma.filled(v[ti],0.)*weights))
        seen=[]
        for filename in sorted(paths):
            output=stack.enter_context(netCDF4.Dataset(filename));v=output['sivol'];t=output['time']
            for ti,date in enumerate(netCDF4.num2date(t[:],t.units,getattr(t,'calendar','standard'))):
                key=date_tuple(date)
                want=Unit('m3').convert(wanted[key],Unit(v.units))
                maximum=max(maximum,_compare_values(want,float(v[ti]),'daily sivol'))
                seen.append(key);checked+=1
        if seen!=sorted(wanted):raise ValueError('Ice-volume audit does not cover all daily records')
    return dict(status='PASS',compared_values=checked,max_absolute_error=maximum,
                scope='Every daily hemisphere integral, independently summed over native surface areas.')


def verify_full_daily(task, cfg, paths):
    """Compare every value of the five large daily REcoM products by slabs."""
    from contextlib import ExitStack
    rule=dict(cfg['inherit'],**cfg['rules'][0]);variable=task['compound'].split('.')[1]
    terms=rule.get('lr_terms') or [dict(files=rule['lr_source_files'],
        variable=rule['model_variable'],coefficient=rule.get('lr_scale',1.))]
    compared=0;maximum=0.
    with ExitStack() as stack:
        inputs=[]
        for term in terms:
            for filename in term['files']:
                ds=stack.enter_context(netCDF4.Dataset(filename));t=next(ds[n] for n in ('time','time_counter') if n in ds.variables)
                dates=netCDF4.num2date(t[:],t.units,getattr(t,'calendar','standard'))
                lookup={(d.year,d.month,d.day):i for i,d in enumerate(dates)}
                inputs.append((term,ds,lookup))
        for filename in paths:
            ds=stack.enter_context(netCDF4.Dataset(filename));v=ds[variable];t=ds['time']
            dates=netCDF4.num2date(t[:],t.units,t.calendar)
            # Locate output depth and horizontal dimensions independently.
            z=next(n for n,c in ds.variables.items() if c.ndim==1 and getattr(c,'standard_name','')=='depth')
            lat=next(ds[n] for n in ('latitude','lat') if n in ds.variables)
            output_order=[('vertical' if d==ds[z].dimensions[0] else 'horizontal'
                           if d==lat.dimensions[0] else d) for d in v.dimensions[1:]]
            for ti,date in enumerate(dates):
                expected=None
                for term,source,lookup in inputs:
                    key=(date.year,date.month,date.day)
                    if key not in lookup:continue
                    sv=source[term['variable']]
                    frame=np.ma.masked_invalid(np.ma.asarray(sv[lookup[key]],dtype='f8'))
                    order=['vertical' if d in ('nz','nz1','lev','depth','olevel') else
                           'horizontal' if d in ('nod2','cell','ncells') else d for d in sv.dimensions[1:]]
                    frame=frame.transpose([order.index(d) for d in output_order])*term['coefficient']
                    expected=frame if expected is None else expected+frame
                if expected is None:raise ValueError('Daily raw timestamp missing')
                if not rule.get('lr_terms'):expected+=rule.get('lr_offset',0.)
                actual=np.ma.masked_invalid(v[ti])
                if actual.shape!=expected.shape or not np.array_equal(np.ma.getmaskarray(actual),np.ma.getmaskarray(expected)):
                    raise ValueError(f'{variable}: daily shape/NaN mask changed at {date}')
                delta=np.ma.abs(actual-expected)
                invalid=np.ma.filled(delta>(3e-5*np.ma.abs(expected)+1e-30),False)
                if invalid.any():raise ValueError(f'{variable}: raw-value mismatch at {date}; {int(invalid.sum())} values')
                maximum=max(maximum,float(np.ma.max(delta)))
                compared+=int(actual.size)
    return dict(status='PASS',compared_values=compared,max_absolute_error=maximum,
                scope='All daily times, native nodes and depth layers, including identical missing-value masks; bounded one-day slabs.')


def verify_basin(cfg, paths):
    import json
    rule=dict(cfg['inherit'],**cfg['rules'][0]);meta=json.loads(Path(cfg['general']['CMIP7_DReq_metadata']).read_text())['Compound Name'][rule['compound_name']]
    norm=lambda s:s.lower().removesuffix('_ocean')
    want={norm(k):int(v) for k,v in zip(meta['flag_meanings'].split(),meta['flag_values'].split())}
    with netCDF4.Dataset(rule['basin_mask_file']) as ds:
        v=ds['basin'];original=np.asarray(v[:]);expected=np.full(original.shape,-1,dtype='i4')
        for meaning,code in zip(v.flag_meanings.split(),v.flag_values):
            expected[original==code]=want[norm(meaning)]
    if (expected<0).any():raise ValueError('Unclassified source basin flags')
    with netCDF4.Dataset(paths[0]) as ds:
        out=ds['basin']
        if not np.array_equal(out[:].reshape(-1),expected.reshape(-1)):raise ValueError('Basin values differ from DReq code mapping')
        if list(map(int,out.flag_values))!=list(map(int,meta['flag_values'].split())) or out.flag_meanings!=meta['flag_meanings']:
            raise ValueError('Basin flag metadata differs from DReq')
    return dict(status='PASS',compared_values=int(expected.size),scope='Every node recoded independently by CF meaning into DReq codes.')
