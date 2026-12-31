"""Small non-submitting regression tests for the all-catalog entry point."""
import os
import sys
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import netCDF4
import yaml

import full_cmorization as f

REPO = Path(__file__).resolve().parents[3]


def configured_metadata(test):
    path = os.environ.get('PYCMOR_LR_CONFIG')
    if not path:
        test.skipTest('Set PYCMOR_LR_CONFIG for the metadata-dependent rule inventory test')
    config = f.load_config(Path(path))
    if not Path(config['metadata']).is_file():
        test.skipTest('Configured DReq metadata is not installed')
    return config


class Tests(unittest.TestCase):
    def test_single_year_keeps_archived_leg_and_excludes_multi_year_products(self):
        leg = '31500101-31591231'
        self.assertEqual(f.catalog_years(leg, {}), range(3150, 3160))
        self.assertEqual(f.catalog_years(leg, {'processing_year': 3152}), range(3152, 3153))
        for value in (3149, 3160, True, '3152'):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, 'processing_year'):
                f.catalog_years(leg, {'processing_year': value})
        rows = self.catalog_without_metadata(processing_year=2610)
        windows = [row for row in rows if row['compound'].split('.')[2].startswith('tclm-')
                   or row['compound'].split('.')[-2] == 'dec']
        self.assertTrue(windows)
        self.assertTrue(all(row['status'] == 'NOT_APPLICABLE' and
                            row['reason'].startswith('OUTSIDE_PROCESSING_YEAR') for row in windows))

    def test_missing_groundwater_is_reported_for_every_year_without_a_proxy(self):
        with tempfile.TemporaryDirectory() as directory:
            base=Path(directory);period='26100101-26141231'
            for component in ('oifs','fesom',f'lpj_guess/{period}'):
                (base/'outdata'/component).mkdir(parents=True)
            campaign=base/'campaign'
            (campaign/'grids').mkdir(parents=True)
            (campaign/'reproduce').mkdir()
            # No geometry is required when no requested field is available.
            (campaign/'grids/full_TCO95_grid.nc').touch()
            metadata=base/'metadata.json';f.write(metadata,{'Compound Name':{}})
            config=dict(repo=str(REPO),metadata=str(metadata),mesh_dir=str(base),ghg_dir=str(base))
            load_module=f.module
            def module(path,name):
                result=load_module(path,name)
                if name=='full_raw_rules':
                    result.grids=lambda: {}
                return result
            with patch.object(f,'module',side_effect=module):
                tasks,coverage,_=f.build_catalog(config,base,period,{},campaign)
            groundwater=[row for row in coverage if row['compound']=='land.dgw.tavg-u-hxy-lnd.day.glb']
            self.assertEqual([row['year'] for row in groundwater],list(range(2610,2615)))
            self.assertTrue(all(row['status']=='BLOCKED' and 'GROUNDWATER_MAPPING' in row['reason']
                                for row in groundwater))
            self.assertEqual(tasks,[])

    def catalog_without_metadata(self, **options):
        with tempfile.TemporaryDirectory() as directory:
            base=Path(directory);period='26100101-26101231'
            for component in ('oifs','fesom',f'lpj_guess/{period}'):
                (base/'outdata'/component).mkdir(parents=True)
            campaign=base/'campaign'
            (campaign/'grids').mkdir(parents=True)
            (campaign/'reproduce').mkdir()
            (campaign/'grids/full_TCO95_grid.nc').touch()
            metadata=base/'metadata.json';f.write(metadata,{'Compound Name':{}})
            config=dict(repo=str(REPO),metadata=str(metadata),mesh_dir=str(base),ghg_dir=str(base),**options)
            load_module=f.module
            def module(path,name):
                result=load_module(path,name)
                if name=='full_raw_rules':
                    result.grids=lambda: {}
                return result
            with patch.object(f,'module',side_effect=module):
                return f.build_catalog(config,base,period,{},campaign)[1]

    def test_explicit_product_scope_keeps_blocked_products_visible(self):
        target = 'land.dgw.tavg-u-hxy-lnd.day.glb'
        rows = self.catalog_without_metadata(requested_products=[target])
        self.assertEqual([(r['compound'], r['status']) for r in rows], [(target, 'BLOCKED')])
        with self.assertRaisesRegex(ValueError, 'Unknown requested_products'):
            self.catalog_without_metadata(requested_products=['typo'])

    def test_30s_subsets_are_not_applicable_and_not_expanded(self):
        target = 'atmos.clt.tavg-u-hxy-u.1hr.30S-90S'
        rows = self.catalog_without_metadata(requested_products=[target], explicit_south30=True)
        self.assertTrue(rows and all(r['status'] == 'NOT_APPLICABLE' for r in rows if r['compound'] == target))
        self.assertTrue(all(r['reason'].startswith('NOT_DELIVERED_REGIONAL_SUBSET')
                            for r in rows if r['compound'] == target))

    def test_areacella_is_delivered_on_each_grid_a_recipe_route_converts(self):
        name = 'atmos.areacella.ti-u-hxy-u.fx.glb'
        pipe = dict(name='areacella_pipeline', uses='pycmor.core.pipeline.AreacellaFxPipeline')
        def route(tier, rule, grid, inputs, status='READY', kind='cmip7xml'):
            doc = dict(inherit=dict(grid_label=grid, grid=f'{grid} grid'), rules=[rule],
                       pipelines=[pipe, dict(name=f'{tier}_other', steps=[tier])])
            return dict(route=kind, tier=tier, source=f'{tier}.yaml', compound=name, year=3150,
                        status=status, doc=doc, inputs=inputs)
        native = route('core_atm', dict(compound_name=name, pipelines=['areacella_pipeline']), 'g235', ['rsdt.nc'])
        regular = route('core_land', dict(compound_name=name, grid_label='g271', grid='regular',
                                          pipelines=['areacella_pipeline']), 'g235', ['lsm.nc'])
        same = route('extra', dict(compound_name=name, pipelines=['areacella_pipeline']), 'g235', ['x.nc'])
        raw = route('fx_lpj', dict(compound_name=name, grid_label='g150', pipelines=['lr_fx']), 'g150', ['l.nc'],
                    kind='raw')
        blocked = route('cap7', dict(compound_name=name, grid_label='g131', pipelines=['areacella_pipeline']),
                        'g131', ['b.nc'], status='BLOCKED')
        good = f.add_grid_routes(native, [native, same, regular, raw, blocked])
        rules = good['doc']['rules']
        self.assertEqual([(r['grid_label'], r['grid']) for r in rules], [('g235', 'g235 grid'), ('g271', 'regular')])
        self.assertEqual(good['inputs'], ['rsdt.nc', 'lsm.nc'])
        self.assertEqual([p['name'] for p in good['doc']['pipelines']],
                         ['areacella_pipeline', 'core_atm_other'])
        self.assertEqual(good['grid_routes'], [dict(tier='core_land', source='core_land.yaml', grid_label='g271')])
        self.assertEqual((good['tier'], native['doc']['rules'][0].get('grid_label')), ('core_atm', None))
        # Each grid then becomes its own single-rule conversion.
        with tempfile.TemporaryDirectory() as tmp:
            paths = f.cli_recipes(good['doc'], Path(tmp)/'recipe.yaml')
            grids = [yaml.safe_load(p.read_text())['inherit']['grid_label'] for p in paths]
            self.assertEqual(grids, ['g235', 'g271'])
        self.assertIs(f.add_grid_routes(native, [native, same]), native)
        self.assertIs(f.add_grid_routes(raw, [raw, native]), raw)
        clash = route('core_land', dict(compound_name=name, grid_label='g271', pipelines=['areacella_pipeline']),
                      'g235', ['lsm.nc'])
        clash['doc']['pipelines'][0] = dict(name='areacella_pipeline', steps=['other'])
        with self.assertRaisesRegex(ValueError, 'differs between grids'):
            f.add_grid_routes(native, [native, clash])

    def test_native_runner_uses_one_compound_per_grid_and_stops_on_error(self):
        name = 'ocean.so.tavg-ol-hxy-sea.day.glb'
        native = dict(compound_name=name, grid_label='g236', pipelines=['native'])
        mapped = dict(compound_name=name, grid_label='g131', grid_file='regular.nc', pipelines=['mapped'])
        doc = dict(rules=[native, mapped], inherit=dict(grid_label='g236', grid_file='native.nc'))
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            path = base/'recipe.yaml'
            path.write_text(yaml.safe_dump(doc))
            self.assertEqual(f.cli_recipes(dict(doc, rules=[native]), path), [path])
            grids = [yaml.safe_load(p.read_text()) for p in f.cli_recipes(doc, path)]
            self.assertEqual([g['rules'] for g in grids], [[native], [mapped]])
            self.assertEqual([g['inherit']['grid_file'] for g in grids], ['native.nc', 'regular.nc'])
            self.assertEqual([g['inherit']['grid_label'] for g in grids], ['g236', 'g131'])
            with self.assertRaisesRegex(ValueError, 'distinct explicit output grids'):
                f.cli_recipes(dict(doc, rules=[native, native]), path)
            with (base/'log').open('w') as log, patch.object(f.subprocess, 'run') as run:
                run.side_effect = [f.subprocess.CompletedProcess([], 0), f.subprocess.CompletedProcess([], 2)]
                result = f.run_native_recipe(doc, path, 'python', 'native_cli.py', base, {}, log, 50)
                self.assertEqual(result.returncode, 2)
                self.assertEqual([Path(call.args[0][-1]).stem for call in run.call_args_list],
                                 ['recipe-g236', 'recipe-g131'])
                self.assertLessEqual(run.call_args_list[1].kwargs['timeout'], run.call_args_list[0].kwargs['timeout'])

    def test_grid_validation_requires_every_requested_grid(self):
        rules = [dict(grid_label=label) for label in ('g236', 'g131')]
        with tempfile.TemporaryDirectory() as tmp:
            files = []
            for rule in rules:
                path = Path(tmp) / rule['grid_label'] / 'v20261123' / 'so.nc'
                path.parent.mkdir(parents=True)
                with netCDF4.Dataset(path, 'w') as ds:
                    ds.grid_label = rule['grid_label']
                files.append(path)
            grids = f.files_by_recipe_grid(dict(rules=rules), list(reversed(files)))
            self.assertEqual(grids, [(rules[0], [files[0]]), (rules[1], [files[1]])])
            with self.assertRaisesRegex(ValueError, 'Missing requested output grid'):
                f.files_by_recipe_grid(dict(rules=rules), files[:1])
            with netCDF4.Dataset(files[1], 'a') as ds:
                ds.grid_label = 'g236'
            with self.assertRaisesRegex(ValueError, 'unexpected output grid'):
                f.files_by_recipe_grid(dict(rules=rules), files)

    def test_april_selection_is_scoped_and_flagged(self):
        import csv
        selected=set()
        files=list((REPO/'awi-esm3-veg-hr-variables').glob('*/cmip7_*.csv'))
        files+=[p for c in ('obgc','co2','icebergs_cavities') for p in (REPO/'awi-esm3-lr-variables'/c).glob('*.csv')]
        for path in files:
            with path.open(newline='') as stream:
                selected.update(r['cmip7_compound_name'] for r in csv.DictReader(stream) if r.get('cmip7_compound_name'))
        coverage=self.catalog_without_metadata()
        flags={row['compound']:row['selection'] for row in coverage}
        self.assertLessEqual(selected,set(flags))
        self.assertEqual({c for c,flag in flags.items() if flag},selected)
        self.assertIn(False,flags.values())
        # Silent gap of the April selection: no LR rule, still a visible selected row.
        self.assertTrue(flags['atmos.wsg.tmax-h10m-hxy-u.1hr.glb'])
        self.assertTrue(flags['atmos.tas.tavg-h2m-hxy-u.1hr.glb'])
        self.assertNotIn('land.tas.tavg-h2m-hxy-u.1hr.glb',flags)

    def test_reviewed_exclusion_replaces_bare_unmapped(self):
        exclusions=f.support_module('coverage_policy').load_exclusions(f.ROOT/'config/exclusions.yaml')
        coverage=self.catalog_without_metadata()
        excluded=[r for r in coverage if r.get('exclusion')]
        self.assertTrue(excluded)
        for row in excluded:
            entry=exclusions[row['compound']]
            self.assertEqual(row['exclusion'],entry['category'])
            self.assertEqual(row['reason'],f"EXCLUDED_{entry['category'].upper()}: {entry['reason']}")
            self.assertEqual(row['status'],'BLOCKED')
        for row in coverage:
            if row['reason']==f.support_module('coverage_policy').UNMAPPED:
                self.assertTrue(row['compound'] not in exclusions
                                or exclusions[row['compound']]['category']=='global_equivalent')

    def test_exclusions_file_is_reviewed_and_complete(self):
        policy=f.support_module('coverage_policy')
        exclusions=policy.load_exclusions(f.ROOT/'config/exclusions.yaml')
        self.assertEqual({e['category'] for e in exclusions.values()},set(policy.EXCLUSION_CATEGORIES))
        self.assertEqual(exclusions['ocean.ficeberg.tavg-ol-hxy-sea.3hr.glb']['category'],'dropped_by_jan')
        for compound in ('ocean.ficeberg.tavg-ol-hxy-sea.mon.glb','seaIce.sistressave.tpt-u-hxy-si.mon.glb'):
            self.assertNotIn(compound,exclusions)
        with tempfile.TemporaryDirectory() as directory:
            bad=Path(directory)/'exclusions.yaml'
            bad.write_text('schema_version: 1\nexclusions:\n  a.b.c.mon.glb: {category: unclear, reason: x}\n')
            with self.assertRaisesRegex(ValueError,'known category'):
                policy.load_exclusions(bad)
            bad.write_text('schema_version: 1\nexclusions:\n  a.b.c.mon.glb: {category: not_simulated, reason: " "}\n')
            with self.assertRaisesRegex(ValueError,'reason'):
                policy.load_exclusions(bad)

    def test_global_equivalent_exclusion_needs_the_ready_global_product(self):
        policy=f.support_module('coverage_policy')
        exclusions={'a.x.t.mon.30S-90S':dict(category='global_equivalent',reason='global a.x.t.mon.glb'),
                    'a.y.t.mon.glb':dict(category='output_gap',reason='needs code')}
        self.assertEqual(policy.unmapped_reason('a.x.t.mon.30S-90S',exclusions),(None,policy.UNMAPPED))
        self.assertEqual(policy.unmapped_reason('a.y.t.mon.glb',exclusions),('output_gap','EXCLUDED_OUTPUT_GAP: needs code'))
        self.assertEqual(policy.unmapped_reason('a.z.t.mon.glb',exclusions),(None,policy.UNMAPPED))

    def test_report_counts_unmapped_without_reason_and_selection(self):
        with tempfile.TemporaryDirectory() as d:
            base=Path(d)
            f.write(base/'coverage.json',[
                dict(compound='a.x.t.mon.glb',year=2595,status='BLOCKED',reason='UNMAPPED: no implemented rule',selection=True),
                dict(compound='a.x.t.mon.glb',year=2596,status='BLOCKED',reason='UNMAPPED: no implemented rule',selection=True),
                dict(compound='a.y.t.mon.glb',year=2595,status='BLOCKED',reason='EXCLUDED_NOT_SIMULATED: no',
                     exclusion='not_simulated',selection=False),
                dict(compound='a.z.t.mon.glb',year=2595,status='BLOCKED',reason='MISSING_INPUT: x',selection=True)])
            self.assertEqual(f.report(base),3)
            summary=f.read(base/'report/summary.json')
            self.assertEqual(summary['unmapped_without_reason'],1)
            self.assertEqual(summary['unmapped_without_reason_products'],['a.x.t.mon.glb'])
            self.assertEqual(summary['selected_products'],2)
            self.assertEqual(summary['excluded_products'],{'not_simulated':1})
            self.assertIn('UNMAPPED without a reviewed reason (config/exclusions.yaml): 1 products',
                          (base/'report/STATUS.txt').read_text())
            with (base/'report/products.csv').open() as stream:
                self.assertIn('selection',stream.readline())

    def test_full_catalog_not_profile_subset(self):
        files=list((REPO/'awi-esm3-lr-variables').glob('*/cmip7xml*.yaml'))
        compounds={r['compound_name'] for p in files for r in yaml.safe_load(p.read_text())['rules']}
        self.assertEqual(len(files),17)
        self.assertEqual(len(compounds),626)  # Includes 9 new native ocean products and 7 sea-ice budget terms; no cls, clis, clws (F99).

    def test_recom_seven_rules_retained(self):
        raw=f.module(f.RULES/'raw_adapter.py','test_raw_seven')
        config=configured_metadata(self)
        raw.configure(f.ROOT, REPO, '/unused', '25950101-25991231', config)
        names={r['name'] for r in raw.recom_rules()}
        self.assertTrue({'calc','chl','chl_surface','detoc','phyc','pp','zooc'} <= names)

    def test_serial_runtime_fix(self):
        self.assertFalse(f.SERIAL['parallel'])
        self.assertFalse(f.SERIAL['enable_dask'])
        self.assertIn("scheduler='synchronous'",(f.RULES/'native_cli.py').read_text())

    def test_monthly_gap_and_duplicate_rejected(self):
        dates=[(2000,m,15,0,0,0) for m in range(1,13)]
        f.cover_dates(dates,2000,'mon')
        for bad in (dates[:-1],dates+[dates[-1]],dates[::-1]):
            with self.assertRaises(ValueError): f.cover_dates(bad,2000,'mon')

    def test_daily_leap_year(self):
        import cftime
        dates=cftime.num2date(list(range(366)), 'days since 2000-01-01',calendar='standard')
        values=[(d.year,d.month,d.day,d.hour,d.minute,d.second) for d in dates]
        f.cover_dates(values,2000,'day')
        with self.assertRaises(ValueError):f.cover_dates(values[:-1],2000,'day')

    def test_hourly_360day_calendar(self):
        import cftime
        dates=cftime.num2date(list(range(0,360*24,3)), 'hours since 2001-01-01',calendar='360_day')
        values=[(d.year,d.month,d.day,d.hour,d.minute,d.second) for d in dates]
        f.cover_dates(values,2001,'3hr','360_day')

    def test_old_parent_metadata_removed(self):
        d={'general':{},'inherit':{'parent_time_units':'days since 1350-01-01',
             'branch_time_in_parent':120522.},'rules':[{}],
             'pycmor':{'dask_cluster':'slurm'},'jobqueue':{'slurm':{}},
             'pipelines':[{'name':'x','workflow_backend':'prefect'}]}
        config={'metadata':'/a','cv_dir':'/b'}
        result=f.new_doc(d,config,2595,'x')
        self.assertNotIn('parent_time_units',result['inherit'])
        self.assertNotIn('jobqueue',result)
        self.assertEqual(result['inherit']['year_start'],2595)
        self.assertEqual(result['inherit']['variant_label'],'r1i1p1f1')
        self.assertEqual(result['inherit']['activity_id'],'CMIP')
        self.assertEqual(result['rules'][0]['pipelines'],['full_native_default'])
        self.assertEqual(result['pipelines'][0]['workflow_backend'],'native')
        self.assertIn('parent_time_units',d['inherit'])

    def test_checker_gets_its_own_esgvoc_home_only_when_configured(self):
        d={'general':{},'inherit':{},'rules':[{}],'pipelines':[{'name':'x'}]}
        plain=f.new_doc(d,{'metadata':'/a','cv_dir':'/b'},2595,'x')
        self.assertNotIn('qc_esgvoc_home',plain['inherit'])
        split=f.new_doc(d,{'metadata':'/a','cv_dir':'/b','qc_esgvoc_home':'/qc/esgvoc'},2595,'x')
        self.assertEqual(split['inherit']['qc_esgvoc_home'],'/qc/esgvoc')

    def test_missing_secondary_not_ready(self):
        rep=f.module(REPO/'examples/repoint_hr_year.py','test_repointer')
        with tempfile.TemporaryDirectory() as directory:
            base=Path(directory);(base/'temp.fesom.2595.nc').touch()
            doc={'inherit':{},'rules':[{'compound_name':'ocean.tos.x.fx.glb',
                 'inputs':[{'path':directory,'pattern':r'temp\.fesom\.\d{4}\.nc'}],
                 'second_input_path':directory,'second_input_pattern':r'salt\.fesom\.\d{4}\.nc'}]}
            with self.assertRaisesRegex(ValueError,'MISSING_SECONDARY'):
                f.dependencies(doc,2595,rep)

    def test_unused_inherited_basin_mask_is_not_a_dependency(self):
        custom=str(REPO/'examples/custom_steps.py')
        d={'inherit':{'basin_mask_file':'/missing.nc'},
           'rules':[{'pipelines':['p']}], 'pipelines':[{'name':'p','steps':[
                f'script://{custom}:compute_volcello_fx']}]}
        f.prune_unused_inherited_basin_mask(d)
        self.assertNotIn('basin_mask_file',d['inherit'])

    def test_required_basin_mask_stays_a_dependency(self):
        custom=str(REPO/'examples/custom_steps.py')
        for function in ('load_basin_mask','compute_msftm_density'):
            d={'inherit':{'basin_mask_file':'/missing.nc'},
               'rules':[{'pipelines':['p']}], 'pipelines':[{'name':'p','steps':[
                    f'script://{custom}:{function}']}]}
            f.prune_unused_inherited_basin_mask(d)
            self.assertIn('basin_mask_file',d['inherit'])

    def test_pins_secondary_year(self):
        rep=f.module(REPO/'examples/repoint_hr_year.py','test_repointer2')
        with tempfile.TemporaryDirectory() as directory:
            base=Path(directory)
            for name in ('temp.fesom.2595.nc','salt.fesom.2595.nc','salt.fesom.2596.nc'):
                (base/name).write_bytes(b'not-empty')
            doc={'inherit':{},'rules':[{'compound_name':'ocean.tos.x.fx.glb',
                 'inputs':[{'path':directory,'pattern':r'temp\.fesom\.\d{4}\.nc'}],
                 'salt_path':directory,'salt_pattern':r'salt\.fesom\.\d{4}\.nc'}]}
            files=f.dependencies(doc,2595,rep)
            self.assertEqual({p.name for p in files},{'temp.fesom.2595.nc','salt.fesom.2595.nc'})

    def test_report_not_silent_success_for_missing(self):
        with tempfile.TemporaryDirectory() as d:
            base=Path(d)
            f.write(base/'coverage.json',[dict(compound='x',year=2595,status='BLOCKED',reason='missing')])
            self.assertEqual(f.report(base),3)
            self.assertEqual(f.read(base/'report/summary.json')['status'],'INCOMPLETE')

    def test_output_root_unique_by_experiment(self):
        import hashlib
        a=hashlib.sha256(b'/one/experiment').hexdigest()[:8]
        b=hashlib.sha256(b'/two/experiment').hexdigest()[:8]
        self.assertNotEqual(a,b)

    def test_conversion_completion_is_separate_from_request_gaps(self):
        with tempfile.TemporaryDirectory() as directory:
            base=Path(directory);output=base/'output.nc';output.write_bytes(b'validated output')
            f.write(base/'coverage.json',[
                dict(compound='ocean.tos.x.mon.glb',year=2000,status='READY',key='task',reason=''),
                dict(compound='ocean.missing.x.mon.glb',year=2000,status='BLOCKED',reason='not archived')])
            f.write(base/'status/task.json',dict(key='task',status='PASS',validation=dict(
                files=[str(output)],output_state=f.file_state([str(output)]))))
            self.assertEqual(f.report(base),0)
            summary=f.read(base/'report/summary.json')
            self.assertEqual(summary['conversion_status'],'COMPLETE')
            self.assertEqual(summary['requested_scope_status'],'INCOMPLETE')
            output.unlink()
            self.assertEqual(f.report(base),1)
            self.assertEqual(f.read(base/'report/summary.json')['counts']['FAILED'],1)

    def test_production_validation_requires_depth_metadata(self):
        compound = 'ocean.thetao.tavg-ol-hxy-sea.fx.glb'
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            output = base / 'output'
            output.mkdir()
            metadata = base / 'metadata.json'
            f.write(metadata, {'Compound Name': {compound: dict(
                units='degC', standard_name='sea_water_potential_temperature',
                dimensions='olevel')}})
            recipe = base / 'recipe.yaml'
            recipe.write_text(yaml.safe_dump(dict(
                general={'CMIP7_DReq_metadata': str(metadata)},
                inherit=dict(source_id='TEST', experiment_id='test'))))
            with netCDF4.Dataset(output / 'thetao.nc', 'w') as ds:
                ds.source_id = 'TEST'
                ds.experiment_id = 'test'
                ds.createDimension('nz', 2)
                z = ds.createVariable('nz', 'f8', ('nz',))
                z[:] = [2.5, 10.0]
                v = ds.createVariable('thetao', 'f4', ('nz',))
                v.units = 'degC'
                v.standard_name = 'sea_water_potential_temperature'
                v[:] = [5., 4.]
            task = dict(compound=compound, year=2000)
            with self.assertRaisesRegex(ValueError, 'missing ocean depth axis'):
                f.validate_output(task, recipe, output)
            with netCDF4.Dataset(output / 'thetao.nc', 'a') as ds:
                ds['nz'].standard_name = 'depth'
                ds['nz'].units = 'm'
                ds['nz'].positive = 'down'
            self.assertEqual(len(f.validate_output(task, recipe, output)['files']), 1)

    def test_production_validation_counts_g150_as_regular_grid(self):
        # WAM rules carry the native 29530 sea points in lr_grid_cells; the
        # delivered g150 product is the full 360 x 180 regular grid.
        compound = 'ocean.swh.tavg-u-hxy-sea.mon.glb'
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            output = base / 'output'
            output.mkdir()
            metadata = base / 'metadata.json'
            f.write(metadata, {'Compound Name': {compound: dict(
                units='m', standard_name='sea_surface_wave_significant_height',
                dimensions='longitude latitude time')}})
            recipe = base / 'recipe.yaml'
            recipe.write_text(yaml.safe_dump(dict(
                general={'CMIP7_DReq_metadata': str(metadata)},
                inherit=dict(source_id='TEST', experiment_id='test'),
                rules=[dict(grid_label='g150', lr_grid_cells=29530)])))
            with netCDF4.Dataset(output / 'swh.nc', 'w') as ds:
                ds.source_id = 'TEST'
                ds.experiment_id = 'test'
                ds.createDimension('time', 1)
                ds.createDimension('lat', 180)
                ds.createDimension('lon', 360)
                t = ds.createVariable('time', 'f8', ('time',))
                t.units = 'days since 2000-01-01'
                t.calendar = 'proleptic_gregorian'
                t[:] = [15.5]
                ds.createVariable('lat', 'f8', ('lat',))[:] = [i + 0.5 for i in range(-90, 90)]
                ds.createVariable('lon', 'f8', ('lon',))[:] = [i + 0.5 for i in range(360)]
                v = ds.createVariable('swh', 'f4', ('time', 'lat', 'lon'))
                v.units = 'm'
                v.standard_name = 'sea_surface_wave_significant_height'
            task = dict(compound=compound, year=2000)
            with patch.object(f, 'cover_dates'):
                self.assertEqual(len(f.validate_output(task, recipe, output)['files']), 1)
            with netCDF4.Dataset(output / 'swh.nc', 'a') as ds:
                ds.createDimension('lat2', 90)
                ds.renameVariable('lat', 'lat_full')
                ds.createVariable('lat', 'f8', ('lat2',))[:] = list(range(-89, 90, 2))
            with patch.object(f, 'cover_dates'):
                with self.assertRaisesRegex(ValueError, 'g150 requires 64800 cells; got 32400'):
                    f.validate_output(task, recipe, output)

    def test_submit_helper_is_only_submission_interface(self):
        config=dict(account='test-account', partition='test-partition', qos='boost',
                    memory='1G', walltime='00:01:00')
        with patch.object(f.subprocess,'check_output',return_value='123;cluster\n') as mock:
            self.assertEqual(f.batch(config,'true','/tmp/test.log','cmor-test',['--dependency=afterok:999']),'123')
            cmd=mock.call_args.args[0]
            self.assertIn('--dependency=afterok:999',cmd)
            self.assertIn('--qos=boost',cmd)
            self.assertEqual(cmd[-2],'--wrap')
            self.assertTrue(cmd[-1].endswith(' true'))
            self.assertIn('OMP_NUM_THREADS=1',cmd[-1])

    def test_planner_jobs_are_small_and_workers_take_the_configured_size(self):
        config=dict(account='account',partition='shared',memory='32G',walltime='00:01:00')
        with patch.object(f.subprocess,'check_output',return_value='123\n') as call:
            f.batch(config,'true','/tmp/out','worker')
            worker=call.call_args.args[0]
            f.batch(config,'true','/tmp/out','plan',**f.light_job(config))
            planner=call.call_args.args[0]
            f.batch(dict(config,planner_memory='8G',planner_cpus=2),'true','/tmp/out','plan',
                    **f.light_job(dict(config,planner_memory='8G',planner_cpus=2)))
            configured=call.call_args.args[0]
        self.assertIn('--mem=32G',worker);self.assertIn('--cpus-per-task=1',worker)
        self.assertIn('--mem=12G',planner);self.assertIn('--cpus-per-task=4',planner)
        self.assertIn('--mem=8G',configured);self.assertIn('--cpus-per-task=2',configured)

    def test_planner_and_workers_receive_the_pinned_native_environment(self):
        config=dict(account='account',partition='smp',memory='1G',walltime='00:01:00',repo='/frozen/repo',
                    native_io=dict(plugin_path='/plugins',hdf5_prefix='/hdf5',netcdf_prefix='/netcdf'))
        with patch.object(f.subprocess,'check_output',return_value='123\n') as call:
            f.batch(config,'python process.py','/tmp/out','test')
        command=call.call_args.args[0][-1]
        self.assertIn('PYTHONPATH=/frozen/repo/src:',command)
        self.assertIn('HDF5_PLUGIN_PATH=/plugins',command)
        self.assertIn('LD_LIBRARY_PATH=/hdf5/lib:/netcdf/lib:',command)


class PortableConfigTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.base = Path(self.directory.name)
        self.config_file = self.base / 'site.json'
        self.paths = dict(metadata='metadata.json', cv_dir='cv', mesh_dir='mesh',
                          ghg_dir='ghg', results='results', esgvoc_home='cache')
        self.config = dict(self.paths, drs_version='v20261201', grib_get_data=sys.executable)

    def test_config_uses_checkout_and_config_relative_paths(self):
        f.write(self.config_file, self.config)
        loaded = f.load_config(self.config_file)
        self.assertEqual(loaded['repo'], str(REPO))
        for key, value in self.paths.items():
            self.assertEqual(loaded[key], str(self.base / value))
        self.assertEqual(loaded['drs_version'], 'v20261201')
        self.assertIsNone(loaded['commit'])
        self.assertFalse(loaded['allow_dirty'])

    def test_config_resolves_and_checks_the_checker_esgvoc_home(self):
        (self.base/'qc-esgvoc').mkdir()
        f.write(self.config_file, dict(self.config, qc_esgvoc_home='qc-esgvoc'))
        with self.assertRaisesRegex(ValueError, 'qc_esgvoc_home has no esgvoc dbs'):
            f.load_config(self.config_file)
        (self.base/'qc-esgvoc'/'dbs').mkdir()
        self.assertEqual(f.load_config(self.config_file)['qc_esgvoc_home'], str(self.base/'qc-esgvoc'))

    def test_config_requires_one_drs_version_for_all_legs(self):
        f.write(self.config_file, self.paths)
        with self.assertRaisesRegex(ValueError, 'drs_version'):
            f.load_config(self.config_file)
        for value in ('20261201', 'v2026-12-01', 20261201):
            f.write(self.config_file, dict(self.config, drs_version=value))
            with self.assertRaisesRegex(ValueError, 'vYYYYMMDD'):
                f.load_config(self.config_file)

    def test_config_requires_an_ecCodes_program_for_the_land_mask(self):
        f.write(self.config_file, dict(self.config, grib_get_data=str(self.base / 'no-such-program')))
        with self.assertRaisesRegex(ValueError, 'not an executable ecCodes program'):
            f.load_config(self.config_file)

    def test_config_preserves_virtual_environment_python_symlink(self):
        interpreter = self.base / 'venv/bin/python'
        interpreter.parent.mkdir(parents=True)
        interpreter.symlink_to(sys.executable)
        f.write(self.config_file, dict(self.config, python='venv/bin/python'))
        self.assertEqual(f.load_config(self.config_file)['python'], str(interpreter))

    def test_config_refuses_results_in_source_repository(self):
        f.write(self.config_file, dict(self.config, results=str(REPO / 'test-results')))
        with self.assertRaisesRegex(ValueError, 'outside the source repository'):
            f.load_config(self.config_file)

    def test_config_requires_explicit_site_settings(self):
        with self.assertRaisesRegex(ValueError, 'Pass --config'):
            f.load_config(None)

    def test_snapshot_includes_new_sources_and_verifies_from_frozen_location(self):
        repository = self.base / 'repo'
        helper = repository / 'awi-esm3-lr-variables/full/scripts/helper.py'
        helper.parent.mkdir(parents=True)
        helper.write_text('value = 1\n')
        (repository / 'pyproject.toml').write_text('[project]\nname = "fixture"\n')
        manifest = f.code_manifest(repository)
        self.assertIn(str(helper.relative_to(repository)), manifest)
        campaign = self.base / 'campaign'
        config = dict(repo=str(repository), commit='fixture-head')
        f.write(campaign / 'plan.json', {'signature': dict(config=config,
                source_files=manifest, metadata_files={}, snapshot_files={})})
        with patch.object(f.subprocess, 'check_output', return_value='fixture-head\n'), \
             patch.object(f, 'REPO', self.base / 'relocated-frozen-driver'):
            self.assertEqual(f.verify_campaign(campaign), config)
            helper.write_text('value = 2\n')
            with self.assertRaisesRegex(ValueError, 'changed since planning'):
                f.verify_campaign(campaign)


if __name__=='__main__':unittest.main()


class ReviewStepTests(unittest.TestCase):
    """The masks and the zos mean go right before set_global; nothing else changes."""

    def land(self):
        from types import SimpleNamespace
        return SimpleNamespace(_check_file=str, _run_flag=lambda log, name: True)

    def test_default_pipeline_gets_the_mean_removal_before_set_global(self):
        from pycmor.core.pipeline import DefaultPipeline
        doc = dict(inherit=dict(grid_label='g236', grid_file='/mesh/mesh.nc'),
                   rules=[dict(compound_name='ocean.zos.tavg-u-hxy-sea.mon.glb', lr_remove_global_area_mean=True,
                               inputs=[dict(path='/out/fesom', pattern='ssh')], pipelines=['full_native_default'])],
                   pipelines=[dict(name='full_native_default', uses='pycmor.core.pipeline.DefaultPipeline',
                                   workflow_backend='native')])
        files = f.install_review_steps(doc, 3150, '/exp', '31500101-31591231', '/grid.nc', '/camp', {}, self.land())
        self.assertEqual(files, ['/mesh/mesh.nc'])
        rule, = doc['rules']
        pipeline = next(p for p in doc['pipelines'] if p['name'] == rule['pipelines'][0])
        steps = list(DefaultPipeline.STEPS)
        at = steps.index('pycmor.std_lib.attributes.set_global')
        self.assertEqual(pipeline['steps'], steps[:at] + ['script:///camp/reproduce/extra_steps.py:remove_global_area_mean']
                         + steps[at:])
        self.assertEqual(pipeline['workflow_backend'], 'native')
        self.assertNotIn('uses', pipeline)

    def test_regular_grid_land_and_native_snow_masks(self):
        steps = ['load', 'compute_snd', 'pycmor.std_lib.attributes.set_global', 'save']
        doc = dict(inherit=dict(grid_label='g271'),
                   rules=[dict(compound_name='landIce.snd.tavg-u-hxy-lnd.mon.glb', lr_mask_to_model_land=True,
                               inputs=[dict(path='/out/oifs', pattern='sd')], pipelines=['snd_pipeline'])],
                   pipelines=[dict(name='snd_pipeline', steps=list(steps))])
        files = f.install_review_steps(doc, 3150, '/exp', '31500101-31591231', '/grid.nc', '/camp', {}, self.land())
        self.assertEqual(files, ['/out/oifs/atm_remapped_1m_lsm_3150-3150.nc'])
        self.assertEqual(doc['pipelines'][0]['steps'], steps, 'the shared pipeline stays as it was')
        self.assertEqual(doc['pipelines'][1]['steps'][2], 'script:///camp/reproduce/requested_land.py:mask_to_model_land')
        doc = dict(inherit=dict(grid_label='g235'),
                   rules=[dict(compound_name='landIce.tsn.tavg-u-hxy-lnd.day.glb', lr_mask_to_model_land=True,
                               lr_mask_where_no_snow=True, inputs=[dict(path='/out/oifs', pattern='tsns')],
                               pipelines=['p'])],
                   pipelines=[dict(name='p', steps=list(steps))])
        with patch.object(f.shutil, 'which', return_value='/bin/grib_get_data'):
            files = f.install_review_steps(doc, 3150, '/exp', '31500101-31591231', '/grid.nc', '/camp', {}, self.land())
        self.assertIn('/exp/run_31500101-31591231/work/ICMGGawi3INIT', files)
        self.assertIn('/out/oifs/atmos_day_snw_3150-3150.nc', files)
        self.assertEqual([s.rsplit(':', 1)[1] for s in doc['pipelines'][1]['steps'][2:4]],
                         ['mask_to_model_land', 'mask_where_no_snow'])

    def test_monthly_snow_mask_and_the_land_or_sea_ice_mask(self):
        steps = ['load', 'pycmor.std_lib.attributes.set_global', 'save']

        def install(compound, experiment, **flags):
            doc = dict(inherit=dict(grid_label='g235'),
                       rules=[dict(compound_name=compound, inputs=[dict(path='/out/oifs', pattern='x')],
                                   pipelines=['p'], **flags)],
                       pipelines=[dict(name='p', steps=list(steps))])
            with patch.object(f.shutil, 'which', return_value='/bin/grib_get_data'):
                files = f.install_review_steps(doc, 3150, experiment, '31500101-31591231', '/grid.nc', '/camp', {},
                                               self.land())
            return doc, files

        doc, files = install('landIce.sbl.tavg-u-hxy-lnd.mon.glb', '/exp', lr_mask_to_model_land=True,
                             lr_mask_where_no_snow=True)
        self.assertIn('/out/oifs/atmos_mon_land_snw_3150-3150.nc', files)
        doc, files = install('land.tslsi.tpt-u-hxy-lsi.3hr.glb', '/exp', lr_mask_to_land_or_sea_ice=True)
        rule = doc['rules'][0]
        self.assertEqual((rule['sea_ice_source'], rule['sea_ice_file'], rule['sea_ice_weights']),
                         ('fesom', '/exp/outdata/fesom/a_ice.fesom.3150.nc',
                          '/exp/restart/oasis3mct/rmp_feom_to_A096_GAUSWGT_25.nc'))
        self.assertIn('/exp/run_31500101-31591231/work/ICMGGawi3INIT', files)
        self.assertEqual([s.rsplit(':', 1)[1] for s in doc['pipelines'][1]['steps'][1:2]], ['mask_to_land_or_sea_ice'])
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp)/'input/amip').mkdir(parents=True)
            (Path(tmp)/'input/amip/siconc_clim.nc').touch()
            rule = install('land.tslsi.tavg-u-hxy-lsi.day.glb', tmp, lr_mask_to_land_or_sea_ice=True)[0]['rules'][0]
            self.assertEqual((rule['sea_ice_source'], Path(rule['sea_ice_weights']).name),
                             ('amip', 'rmp_AMIP_to_A096_GAUSWGT_25.nc'))

    def test_where_air_pressure_levels_get_the_surface_mask(self):
        cases = [('atmos.ta.tpt-p3-hxy-air.6hr.glb', 'g235', 'atmos_6h_pt_sp', True),
                 ('atmos.ua.tpt-p6-hxy-air.3hr.glb', 'g235', 'atmos_3h_pt_sp', True),
                 ('atmos.ta.tavg-p19-hxy-air.mon.glb', 'g271', 'atm_remapped_1m_sp', False),
                 ('atmos.ta.tavg-p19-hxy-air.day.glb', 'g271', 'atm_remapped_1d_sp', False),
                 ('atmos.zg.tavg-p19-hxy-air.day.glb', 'g235', 'atmos_1h_sfc_sp', False),
                 ('atmos.ta.tavg-700hPa-hxy-air.day.glb', 'g271', 'atm_remapped_1d_sp', False),
                 ('atmos.wap.tavg-500hPa-hxy-air.day.glb', 'g271', 'atm_remapped_1d_sp', False)]
        for compound, grid, stream, point in cases:
            with self.subTest(compound=compound):
                doc = dict(inherit=dict(grid_label=grid),
                           rules=[dict(compound_name=compound, inputs=[dict(path='/out/oifs', pattern='x')],
                                       pipelines=['p'])],
                           pipelines=[dict(name='p', steps=['load', 'pycmor.std_lib.attributes.set_global'])])
                files = f.install_review_steps(doc, 3150, '/exp', 'p', '/g', '/camp', {}, self.land())
                self.assertEqual(files, [f'/out/oifs/{stream}_3150-3150.nc'])
                self.assertIs(doc['rules'][0]['surface_pressure_point'], point)
                self.assertEqual(doc['pipelines'][1]['steps'][1],
                                 'script:///camp/reproduce/extra_steps.py:mask_below_surface')
        for compound in ('atmos.hus.tavg-p19-hxy-u.mon.glb', 'atmosChem.ch4.tclm-u-hm-air.mon.glb',
                         'atmos.ta.tavg-al-hxy-u.mon.glb'):
            self.assertIsNone(f.below_surface_stream(dict(compound_name=compound), dict(inherit={})))

    def test_where_air_climatology_reads_the_surface_pressure_of_every_year(self):
        def doc(grid):
            return dict(inherit=dict(grid_label=grid),
                        rules=[dict(compound_name='atmosChem.ch4.tclm-p19-hxy-air.mon.glb', climatology_window=[3150, 3152],
                                    inputs=[dict(path='/out/oifs', pattern='x')], pipelines=['p'])],
                        pipelines=[dict(name='p', steps=['load', 'pycmor.std_lib.attributes.set_global'])])
        one = doc('g271')
        files = f.install_review_steps(one, 3152, '/exp', 'p', '/g', '/camp', {}, self.land())
        self.assertEqual(files, [f'/out/oifs/atm_remapped_1m_sp_{y}-{y}.nc' for y in (3150, 3151, 3152)])
        self.assertEqual(one['rules'][0]['surface_pressure_files'], files)
        self.assertEqual(one['pipelines'][1]['steps'][1], 'script:///camp/reproduce/extra_steps.py:mask_below_surface')
        with self.assertRaisesRegex(ValueError, 'no surface climatology'):
            f.install_review_steps(doc('g235'), 3152, '/exp', 'p', '/g', '/camp', {}, self.land())

    def test_rules_without_review_steps_are_untouched(self):
        doc = dict(inherit={}, rules=[dict(compound_name='land.gpp.tavg-u-hxy-lnd.mon.glb', pipelines=['p'],
                                           inputs=[dict(path='/x', pattern='y')])], pipelines=[dict(name='p', steps=[])])
        before = yaml.safe_dump(doc)
        self.assertEqual(f.install_review_steps(doc, 3150, '/exp', 'p', '/g', '/c', {}, self.land()), [])
        self.assertEqual(yaml.safe_dump(doc), before)
