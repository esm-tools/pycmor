"""What DKRZ's QA of esm-piControl 3150-3179 found: the repair of written files and the fixes for new ones."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

import netCDF4
import numpy as np
import yaml

import explicit_south30
import full_cmorization as f
import grid_auxiliary
import repair_published as repair

REPO = Path(__file__).resolve().parents[3]
MEMBER = 'MIP-DRS7/CMIP7/CMIP/AWI/AWI-ESM3-5-2-cc-LR/esm-piControl/r1i1p1f1'
TAIL = 'AWI-ESM3-5-2-cc-LR_esm-piControl_r1i1p1f1'


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


WAVE = load(REPO / 'awi-esm3-lr-variables/full/rules/wave_steps.py', '_repair_wave_steps')


class Rule(dict):
    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None


def write(member, region, freq, var, branding, grid, period, variable_attrs=None, horizontal=None, **global_attrs):
    directory = member / region / freq / var / branding / grid / 'v20261201'
    directory.mkdir(parents=True, exist_ok=True)
    name = f'{var}_{branding}_{freq}_{region}_{grid}_{TAIL}' + (f'_{period}' if period else '') + '.nc'
    with netCDF4.Dataset(directory / name, 'w') as ds:
        ds.setncatts(dict(variable_id=var, branded_variable=f'{var}_{branding}', frequency=freq, region=region,
                          grid_label=grid, nominal_resolution='100 km', tracking_id='hdl:21.14107/old',
                          history='2026-12-09T19:40:13Z: pycmor CMIP7 rewrite', **global_attrs))
        dims = (horizontal or (lambda ds: ds.createDimension('ncells', 3) and ('ncells',)))(ds)
        v = ds.createVariable(var, 'f4', dims, fill_value=np.float32(1e20))
        v.setncatts({'units': '1', **(variable_attrs or {})})
        v[:] = np.ones([len(ds.dimensions[d]) for d in dims], 'f4')
    return directory / name


def elements(ds):
    ds.createDimension('elem', 4)
    ds.createDimension('vertices', 3)
    for name, bounds in (('latitude', 'vertices_latitude'), ('longitude', 'vertices_longitude')):
        c = ds.createVariable(name, 'f8', ('elem',))
        c.setncatts(dict(standard_name=name, bounds=bounds))
        c[:] = np.arange(4.)
        b = ds.createVariable(bounds, 'f8', ('elem', 'vertices'))
        b[:] = np.arange(12.).reshape(4, 3)
    return ('elem',)


def one_degree(ds):
    for name, n, centres in (('lat', 180, WAVE.G150_LAT), ('lon', 360, WAVE.G150_LON)):
        ds.createDimension(name, n)
    ds.createDimension('bnds', 2)
    for name, centres in (('lat', WAVE.G150_LAT), ('lon', WAVE.G150_LON)):
        c = ds.createVariable(name, 'f8', (name,))
        c.setncatts(dict(standard_name='latitude' if name == 'lat' else 'longitude', bounds=f'{name}_bnds'))
        c[:] = centres
        b = ds.createVariable(f'{name}_bnds', 'f8', (name, 'bnds'))
        b[:] = np.stack([centres - 0.5, centres + 0.5], axis=1)
    return ('lat', 'lon')


class RepairTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.member = root / MEMBER
        m = self.member
        self.template = write(m, 'glb', 'fx', 'areacello', 'ti-u-hxy-u', 'g236', None,
                              dict(standard_name='cell_area', units='m2', comment='Cell areas.',
                                   coordinates='longitude latitude'), realm='ocean')
        self.hfx = write(m, 'glb', 'mon', 'hfx', 'tavg-ol-hxy-sea', 'g238', '315001-315012', horizontal=elements)
        self.stress = write(m, 'glb', 'mon', 'sistressave', 'tpt-u-hxy-si', 'g238', '315001-315012',
                            dict(history='The January 3150 sea-ice stress and ice mask use the FESOM branch restart.'),
                            horizontal=elements)
        self.swh = write(m, 'glb', 'mon', 'swh', 'tavg-u-hxy-sea', 'g150', '315001-315012', horizontal=one_degree)
        self.dcw = write(m, 'glb', 'day', 'dcw', 'tavg-u-hxy-lnd', 'g235', '31500101-31501231',
                         dict(history='The 3150-01-01 change is missing because the previous daily mean storage '
                                      'was unavailable.', comment='Request text.'))
        note = 'Lowest model level (about 10 m above the surface), not interpolated to 2 m.'
        self.note = note
        self.o3 = write(m, 'glb', 'day', 'o3', 'tmax-h2m-hxy-u', 'g235', '31500101-31501231',
                        dict(comment=f'{note} {note}'))
        self.sos = write(m, '30S-90S', 'mon', 'sos', 'tavg-u-hm-sea', 'g010', '315001-315012')
        self.dreq = root / 'metadata.json'
        rows = [('hfx_tavg-ol-hxy-sea', 'mon', 'area: areacello volume: volcello'),
                ('sistressave_tpt-u-hxy-si', 'mon', 'area: areacello'),
                ('swh_tavg-u-hxy-sea', 'mon', 'area: areacello')]
        self.dreq.write_text(json.dumps({'Compound Name': {
            f'x.{b}.{q}.glb': dict(branded_variable_name=b, frequency=q, region='glb', cell_measures=c)
            for b, q, c in rows}}))
        self.diag = root / 'fesom.mesh.diag.nc'
        with netCDF4.Dataset(self.diag, 'w') as ds:
            ds.createDimension('elem', 4)
            ds.createVariable('elem_area', 'f8', ('elem',))[:] = [1e9, 2e9, 3e9, 4e9]

    def tearDown(self):
        self.tmp.cleanup()

    def run_repair(self, *extra):
        # cmip7repack is not needed to test the rest: true takes its arguments and succeeds.
        return repair.main([str(self.member), '--dreq', str(self.dreq), '--jobs', '1', '--repack', 'true', *extra])

    def attrs(self, path):
        with netCDF4.Dataset(path) as ds:
            return {k: ds.getncattr(k) for k in ds.ncattrs()}, {k: ds[ds.variable_id].getncattr(k)
                                                                for k in ds[ds.variable_id].ncattrs()}

    def test_dry_run_changes_nothing(self):
        before = {p: self.attrs(p) for p in (self.hfx, self.dcw, self.o3, self.sos)}
        self.assertEqual(self.run_repair('--mesh-diag', str(self.diag)), 0)
        self.assertEqual({p: self.attrs(p) for p in before}, before)
        self.assertEqual(repair.fx_files(self.member, 'g238'), [])

    def test_repairs_and_a_second_run_finds_nothing(self):
        self.assertEqual(self.run_repair('--mesh-diag', str(self.diag), '--apply'), 0)
        # areacello on the element grid: elem_area, template attributes, product coordinates.
        fx, = repair.fx_files(self.member, 'g238')
        with netCDF4.Dataset(fx) as ds:
            np.testing.assert_allclose(ds['areacello'][:], [1e9, 2e9, 3e9, 4e9])
            self.assertEqual((ds.grid_label, ds.realm, ds['areacello'].comment), ('g238', 'ocean', 'Cell areas.'))
            self.assertEqual(ds['areacello'].coordinates, 'latitude longitude')
            np.testing.assert_array_equal(ds['vertices_latitude'][:], np.arange(12.).reshape(4, 3))
            self.assertNotEqual(ds.tracking_id, 'hdl:21.14107/old')
        fx150, = repair.fx_files(self.member, 'g150')
        with netCDF4.Dataset(fx150) as ds:
            area = np.asarray(ds['areacello'][:], dtype=float)
            self.assertEqual(area.shape, (180, 360))
            np.testing.assert_allclose(area.sum(), 4 * np.pi * repair.EARTH_RADIUS**2, rtol=1e-6)
            # the same values the workflow writes from now on
            np.testing.assert_allclose(area, WAVE.g150_cell_area(None, Rule(model_variable='areacello')).values,
                                       rtol=1e-6)
        # products: cell_measures restricted to the published area measure
        g, v = self.attrs(self.hfx)
        self.assertEqual((v['cell_measures'], g['external_variables']), ('area: areacello', 'areacello'))
        self.assertNotEqual(g['tracking_id'], 'hdl:21.14107/old')
        self.assertTrue(g['history'].splitlines()[0].split(': ', 1)[1].startswith('repair_published.py'))
        self.assertEqual(g['history'].splitlines()[1], '2026-12-09T19:40:13Z: pycmor CMIP7 rewrite')
        self.assertEqual(self.attrs(self.swh)[1]['cell_measures'], 'area: areacello')
        # the variable history notes go to the global history
        g, v = self.attrs(self.stress)
        self.assertNotIn('history', v)
        self.assertIn('sistressave:history moved here: The January 3150 sea-ice stress', g['history'])
        g, v = self.attrs(self.dcw)
        self.assertEqual(('history' in v, v['comment']), (False, 'Request text.'))
        self.assertIn('The 3150-01-01 change is missing', g['history'])
        self.assertEqual(self.attrs(self.o3)[1]['comment'], self.note)
        # the 30S-90S mean on its registered single cell
        self.assertFalse(self.sos.exists())
        self.assertFalse(self.sos.parent.parent.exists())
        moved, = self.member.glob('30S-90S/mon/sos/tavg-u-hm-sea/g015/v20261201/*.nc')
        self.assertEqual(moved.name, self.sos.name.replace('_30S-90S_g010_', '_30S-90S_g015_'))
        self.assertEqual(self.attrs(moved)[0]['grid_label'], 'g015')
        with netCDF4.Dataset(moved) as ds:
            np.testing.assert_array_equal(ds['sos'][:], np.ones(3))

        state = {p: self.attrs(p) for p in (self.hfx, self.dcw, self.o3, moved, fx)}
        self.assertEqual(self.run_repair('--mesh-diag', str(self.diag), '--apply'), 0)
        self.assertEqual({p: self.attrs(p) for p in state}, state)

    def test_element_products_wait_without_the_mesh_diagnostics(self):
        self.assertEqual(self.run_repair('--apply'), 2)
        self.assertEqual(repair.fx_files(self.member, 'g238'), [])
        g, v = self.attrs(self.hfx)
        self.assertNotIn('cell_measures', v)
        # A file that waits for its measure gets no other repair yet; the next run does all.
        self.assertIn('history', self.attrs(self.stress)[1])
        self.assertEqual(self.attrs(self.swh)[1]['cell_measures'], 'area: areacello')
        self.assertEqual(self.run_repair('--mesh-diag', str(self.diag), '--apply'), 0)
        self.assertEqual(self.attrs(self.hfx)[1]['cell_measures'], 'area: areacello')
        self.assertNotIn('history', self.attrs(self.stress)[1])

    def test_doubled_comment_is_only_an_exact_repeat(self):
        self.assertEqual(repair.undoubled('a b a c'), None)
        self.assertEqual(repair.undoubled('a b a b'), 'a b')
        self.assertEqual(repair.undoubled('a b. a b.'), 'a b.')
        self.assertEqual(repair.undoubled('Same. Other.'), None)


class ExperimentRepairTests(unittest.TestCase):
    """The global experiment takes the esgvoc description (ATTR004, ATTR007b)."""
    WANTED = 'Pre-industrial control simulation with prescribed carbon dioxide emissions.'

    def setUp(self):
        import sqlite3
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.member = root / MEMBER
        common = dict(experiment_id='esm-piControl')
        self.old = write(self.member, 'glb', 'mon', 'tas', 'tavg-h2m-hxy-u', 'g235', '315001-315012',
                         **dict(common, experiment='DECK: Earth System Model pre-industrial control'))
        self.right = write(self.member, 'glb', 'mon', 'pr', 'tavg-u-hxy-u', 'g235', '315001-315012',
                           **dict(common, experiment=self.WANTED))
        self.dreq = root / 'metadata.json'
        self.dreq.write_text(json.dumps({'Compound Name': {}}))
        # an esgvoc home: the newest cmip7 database counts, ids are lower case
        self.home = root / 'esgvoc'
        for version, text in (('2.5.8', 'Older text.'), ('2.5.11', self.WANTED)):
            db = self.home / 'dbs' / 'cmip7' / f'{version}.db'
            db.parent.mkdir(parents=True, exist_ok=True)
            with sqlite3.connect(db) as con:
                con.execute('CREATE TABLE pcollections (pk INTEGER, id TEXT, data_descriptor_id TEXT)')
                con.execute('CREATE TABLE pterms (pk INTEGER, id TEXT, specs TEXT, collection_pk INTEGER)')
                con.execute("INSERT INTO pcollections VALUES (1, 'experiment', 'experiment'), (2, 'x', 'activity')")
                con.execute('INSERT INTO pterms VALUES (1, ?, ?, 1), (2, ?, ?, 2)',
                            ('esm-picontrol', json.dumps(dict(description=text)),
                             'esm-picontrol', json.dumps(dict(description='An activity.'))))

    def tearDown(self):
        self.tmp.cleanup()

    def run_repair(self, *extra):
        return repair.main([str(self.member), '--dreq', str(self.dreq), '--jobs', '1', *extra])

    def globals(self, path):
        with netCDF4.Dataset(path) as ds:
            return {k: ds.getncattr(k) for k in ds.ncattrs()}

    def test_newest_database_and_lower_case_ids(self):
        self.assertEqual(repair.experiment_descriptions(self.home)['esm-picontrol'], self.WANTED)
        older = self.home / 'dbs/cmip7/2.5.8.db'
        self.assertEqual(repair.experiment_descriptions(older)['esm-picontrol'], 'Older text.')

    def test_experiment_is_repaired_only_where_it_differs(self):
        before = self.globals(self.right)
        self.assertEqual(self.run_repair('--apply'), 0)
        self.assertEqual(self.globals(self.old)['experiment'], 'DECK: Earth System Model pre-industrial control')
        self.assertEqual(self.run_repair('--esgvoc', str(self.home)), 0)
        self.assertNotEqual(self.globals(self.old)['experiment'], self.WANTED)
        self.assertEqual(self.run_repair('--esgvoc', str(self.home), '--apply'), 0)
        g = self.globals(self.old)
        self.assertEqual(g['experiment'], self.WANTED)
        self.assertNotEqual(g['tracking_id'], 'hdl:21.14107/old')
        self.assertIn('global experiment ->', g['history'].splitlines()[0])
        self.assertEqual(self.globals(self.right), before)
        after = self.globals(self.old)
        self.assertEqual(self.run_repair('--esgvoc', str(self.home), '--apply'), 0)
        self.assertEqual(self.globals(self.old), after)

    def test_an_unknown_experiment_stops_the_run(self):
        self.member = self.member.parent.parent / 'esm-other' / 'r1i1p1f1'
        self.member.mkdir(parents=True)
        self.assertEqual(self.run_repair('--esgvoc', str(self.home)), 1)


class FixTests(unittest.TestCase):
    def test_lr_grids_publish_areacello_on_the_element_and_wave_grids(self):
        self.assertEqual(grid_auxiliary.LR_GRIDS['g238']['cell_measures'], {'area': 'areacello'})
        self.assertEqual(grid_auxiliary.LR_GRIDS['g150']['cell_measures'], {'area': 'areacello'})
        self.assertEqual(grid_auxiliary.LR_GRIDS['g015']['cell_measures'], {})

    def test_ocean_tier_converts_areacello_on_all_three_grids(self):
        doc = yaml.safe_load((REPO / 'awi-esm3-lr-variables/core_ocean/cmip7xml_awiesm3-lr_ocean.yaml').read_text())
        rules = [r for r in doc['rules'] if r['compound_name'] == f.AREACELLO]
        labels = [r.get('grid_label', doc['inherit']['grid_label']) for r in rules]
        self.assertEqual(labels, ['__LR_GRID_OCEAN__', '__LR_GRID_OCEAN_ELEM__', 'g150'])
        pipelines = {p['name']: p for p in doc['pipelines']}
        for rule in rules:
            self.assertIn(rule['pipelines'][0], pipelines)
        elem = rules[1]
        self.assertIn('pycmor.std_lib.cell_measures.compute_areacello_elements',
                      pipelines[elem['pipelines'][0]]['steps'])
        self.assertTrue(elem['elem_area_file'].endswith('/core3/fesom.mesh.diag.nc'))

    def test_a_blocked_areacello_grid_blocks_the_product(self):
        def route(label, status='READY', reason=None):
            doc = dict(inherit=dict(grid_label='g236'), pipelines=[dict(name=f'p{label}', steps=[])],
                       rules=[dict(compound_name=f.AREACELLO, grid_label=label, pipelines=[f'p{label}'])])
            r = dict(route='cmip7xml', tier='core_ocean', source='x.yaml', compound=f.AREACELLO, year=3150,
                     status=status, doc=doc, inputs=[f'{label}.nc'])
            return dict(r, reason=reason) if reason else r
        ready = [route('g236'), route('g238'), route('g150')]
        self.assertIsNone(f.measure_grid_gap(f.AREACELLO, ready[0], ready))
        routes = [ready[0], route('g238', 'BLOCKED', 'MISSING_INPUT: core3/fesom\\.mesh\\.diag\\.nc'), ready[2]]
        gap = f.measure_grid_gap(f.AREACELLO, routes[0], routes)
        self.assertEqual(gap, 'MISSING_MEASURE_GRID: areacello not READY on g238: '
                              'MISSING_INPUT: core3/fesom\\.mesh\\.diag\\.nc')
        self.assertIsNone(f.measure_grid_gap('atmos.areacella.ti-u-hxy-u.fx.glb', routes[0], routes))

    def test_configured_levante_inputs_are_not_template_leftovers(self):
        config = dict(mesh_dir='/work/ab0246/a270092/input/fesom2/core3', drs_version='v20261201')
        exp, campaign = '/work/bb1469/exp', '/work/bb1469/results/c'
        self.assertFalse(f.template_path_left('/work/ab0246/a270092/input/fesom2/core3/mesh.nc', config, exp, campaign))
        self.assertTrue(f.template_path_left('/work/ab0246/a270092/input/fesom2/dars2/mesh.nc', config, exp, campaign))
        self.assertTrue(f.template_path_left('/home/a/a270092/.cache/x.json', config, exp, campaign))
        self.assertFalse(f.template_path_left('/albedo/pool/mesh.nc', config, exp, campaign))

    def test_30s_subsets_are_not_delivered_but_the_area_mean_is(self):
        self.assertTrue(f.regional_subset('atmos.clt.tavg-u-hxy-u.1hr.30S-90S'))
        self.assertTrue(f.regional_subset('ocnBgchem.intdic.tavg-u-hxy-sea.mon.30S-90S'))
        self.assertTrue(f.regional_subset('land.orog.ti-u-hxy-u.fx.30S-90S'))
        self.assertFalse(f.regional_subset('ocean.sos.tavg-u-hm-sea.mon.30S-90S'))
        self.assertFalse(f.regional_subset('atmos.clt.tavg-u-hxy-u.mon.glb'))

    def test_southern_salinity_mean_is_written_on_g015(self):
        with tempfile.TemporaryDirectory() as tmp:
            campaign = Path(tmp)
            (campaign / 'recipes').mkdir()
            tasks, rows = [], []
            for compound, label in (('ocean.sos.tavg-u-hm-sea.mon.glb', 'g010'),
                                    ('ocean.tos.tavg-u-hxy-sea.mon.glb', 'g236')):
                recipe = campaign / 'recipes' / f'3150__{compound}.yaml'
                recipe.write_text(yaml.safe_dump(dict(inherit=dict(grid_label=label),
                                                      rules=[dict(compound_name=compound)])))
                tasks.append(dict(key=f'3150__{compound}', recipe=str(recipe), tier='core_ocean'))
                rows.append(dict(compound=compound.replace('.glb', '.30S-90S'), year=3150,
                                 equivalent_compound=compound))
            explicit_south30.add_tasks(tasks, rows, campaign, lambda p: 'sha')
            mean, subset = (yaml.safe_load(Path(t['recipe']).read_text())['rules'][0] for t in tasks[2:])
            self.assertEqual((mean['grid_label'], mean['south30_surface_mean']), ('g015', True))
            # cut from the global file, keeps the global grid until its regional grid is registered
            self.assertNotIn('grid_label', subset)

    def test_rule_comment_set_by_set_variable_is_not_added_again(self):
        custom = load(REPO / 'examples/custom_steps.py', '_repair_custom_steps')
        import xarray as xr
        note = 'Lowest model level (about 10 m above the surface), not interpolated to 2 m.'
        data = xr.Dataset({'o3': ('cell', [1.], {'comment': note})})
        custom.apply_variable_attributes(data, Rule(cmor_variable='o3', model_variable='o3',
                                                    variable_attributes={'comment': note}))
        self.assertEqual(data.o3.attrs['comment'], note)

    def test_history_note_goes_to_the_global_history(self):
        from pycmor.core.rule import Rule as PycmorRule
        from pycmor.std_lib.global_attributes import CMIP7GlobalAttributes
        rule = PycmorRule(cmor_variable='dcw', history_note='The 3150-01-01 change is missing.')
        attrs = rule.global_attributes_set_on_rule()
        self.assertEqual(attrs['history_note'], 'The 3150-01-01 change is missing.')
        ga = CMIP7GlobalAttributes.__new__(CMIP7GlobalAttributes)
        ga.rule_dict = dict(attrs, creation_date='2026-12-11T10:00:00Z')
        self.assertEqual(ga.get_history(),
                         '2026-12-11T10:00:00Z: pycmor CMIP7 rewrite. The 3150-01-01 change is missing.')
        ga.rule_dict = dict(creation_date='2026-12-11T10:00:00Z')
        self.assertEqual(ga.get_history(), '2026-12-11T10:00:00Z: pycmor CMIP7 rewrite')


if __name__ == '__main__':
    unittest.main()


class AlignedDecadeTests(unittest.TestCase):
    def test_only_the_leg_that_ends_a_decade_plans_it(self):
        import decadal_support
        self.assertEqual(decadal_support.window_for_period('18550101-18591231', 'aligned'), (1850, 1859))
        self.assertIsNone(decadal_support.window_for_period('18500101-18541231', 'aligned'))
        self.assertIsNone(decadal_support.window_for_period('20200101-20211231', 'aligned'))
        self.assertEqual(decadal_support.window_for_period('31500101-31591231', None), (3150, 3159))
