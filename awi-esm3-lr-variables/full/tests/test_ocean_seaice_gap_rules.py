"""Corrected and added LR ocean/sea-ice recipes (gap closure, package P3)."""
import copy
from datetime import timedelta
import importlib.util
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import cftime
import numpy as np
import xarray as xr
import yaml

from scientific_review import review_document


LR = Path(__file__).resolve().parents[2]
REPO = LR.parent
SPEC = importlib.util.spec_from_file_location('gap_custom_steps', REPO/'examples/custom_steps.py')
CUSTOM = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CUSTOM)
REVIEW = json.loads((LR/'full/config/scientific_review.json').read_text())
PROFILE = 'awiesm3-v3.5.2-cc-94377dfc'
IDENTITY = dict(fesom_sha256=REVIEW['compatible_profiles'][PROFILE]['fesom_sha256'], vector_frame='geographic')
CONFIG = dict(scientific_profile=PROFILE)


class Rule(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self, key, default)


def catalogue_rule(compound):
    found = [(path, r) for path in sorted(LR.glob('*/cmip7xml*.yaml'))
             for r in yaml.safe_load(path.read_text())['rules'] if r['compound_name'] == compound]
    if len(found) != 1:
        raise AssertionError(f'{compound}: expected one catalogue rule, found {len(found)}')
    return found[0]


def reviewed(compound):
    path, rule = catalogue_rule(compound)
    doc = yaml.safe_load(path.read_text())
    one = dict(doc, rules=[copy.deepcopy(rule)])
    return review_document(one, IDENTITY, CONFIG)['rules'][0]


class ReviewRepairTests(unittest.TestCase):
    def test_repair_releases_only_the_route_that_declares_it(self):
        compound = 'ocean.volcello.tavg-ol-hxy-sea.mon.glb'
        rule = reviewed(compound)
        self.assertEqual(rule['lr_scientific_review'][0]['action'], 'repaired_recipe')
        self.assertIn('nod_area', rule['lr_scientific_review'][0]['repair'])
        with self.assertRaisesRegex(ValueError, 'SCIENTIFIC_MAPPING_DISABLED: F34'):
            review_document({'rules': [dict(compound_name=compound)]}, IDENTITY, CONFIG)

    def test_finding_text_is_kept(self):
        finding = next(f for f in REVIEW['findings'] if f['id'] == 'F34')
        self.assertEqual(finding['action'], 'blocked_invalid_mapping')
        self.assertIn('4.7068%', finding['detail'])
        self.assertEqual(set(finding['repaired']), set(finding['products']))


def mesh_files(tmp):
    """Two nodes, three layers; node 1 is an ice-shelf cavity starting at layer 1."""
    mesh = xr.Dataset({
        'cell_area': ('ncells', [10., 20.]),
        'depth_bnds': ('nlev_bnds', [0., 10., 30., 60.]),
        'depth': ('nlev', [5., 20., 45.]),
        'depth_lev': ('ncells', [3, 3]),
        'cav_nod_lev': ('ncells', [0., 1.]),
        'cav_nod_mask': ('ncells', [0., 1.]),
        'lat': ('ncells', [-50., -75.]), 'lon': ('ncells', [0., 10.]),
    })
    diag = xr.Dataset({'nod_area': (('nz', 'nod2'), [[9., 0.], [8., 18.], [7., 17.], [0., 0.]])})
    mesh.to_netcdf(Path(tmp)/'mesh.nc')
    diag.to_netcdf(Path(tmp)/'fesom.mesh.diag.nc')
    return Path(tmp)/'mesh.nc', Path(tmp)/'fesom.mesh.diag.nc'


class VolcelloTests(unittest.TestCase):
    def test_fx_uses_depth_dependent_area(self):
        with tempfile.TemporaryDirectory() as tmp:
            mesh, diag = mesh_files(tmp)
            rule = Rule(model_variable='volcello', depth_lev_counts_levels=True, volume_area_file=str(diag))
            out = CUSTOM.compute_volcello_fx(xr.open_dataset(mesh), rule)
            np.testing.assert_allclose(out.values, [[90., np.nan], [160., 360.], [210., 510.]])
            legacy = CUSTOM.compute_volcello_fx(xr.open_dataset(mesh), Rule(model_variable='volcello',
                                                                              depth_lev_counts_levels=True))
            np.testing.assert_allclose(legacy.values, [[100., np.nan], [200., 400.], [300., 600.]])

    def test_time_varying_uses_depth_dependent_area(self):
        with tempfile.TemporaryDirectory() as tmp:
            _, diag = mesh_files(tmp)
            hnode = xr.DataArray([[[10., 20., 30.], [np.nan, 20., 30.]]], dims=('time', 'nod2', 'nz'),
                                 coords={'time': [0]}, name='hnode', attrs={'units': 'm'})
            out = CUSTOM.compute_volcello_time(hnode, Rule(volume_area_file=str(diag)))
            self.assertEqual(out.dims, ('time', 'nod2', 'nz'))
            np.testing.assert_allclose(out.values, [[[90., 160., 210.], [np.nan, 360., 510.]]])
            self.assertEqual(out.attrs['units'], 'm3')

    def test_catalogue_rules(self):
        for compound in ('ocean.volcello.ti-ol-hxy-sea.fx.glb', 'ocean.volcello.tavg-ol-hxy-sea.mon.glb',
                         'ocean.volcello.tavg-ol-hxy-sea.yr.glb', 'ocean.volcello.tavg-ol-hxy-sea.dec.glb'):
            with self.subTest(compound=compound):
                _, rule = catalogue_rule(compound)
                self.assertTrue(rule['volume_area_file'].endswith('fesom.mesh.diag.nc'))
                if compound.split('.')[-2] != 'yr':
                    self.assertIn('repaired_recipe', {r['action'] for r in reviewed(compound)['lr_scientific_review']})


def daily_and_monthly(year=2001):
    days = [cftime.DatetimeGregorian(year, 1, 1, 12) + timedelta(days=i) for i in range(59)]
    months = [cftime.DatetimeGregorian(year, 1, 16, 12), cftime.DatetimeGregorian(year, 2, 15)]
    return days, months


class SeaIceConcentrationTests(unittest.TestCase):
    def setUp(self):
        days, months = daily_and_monthly()
        # node 0: ice only in January (A=0.5 for 31 days); node 1: never ice
        aice = np.zeros((59, 2)); aice[:31, 0] = 0.5
        self.aice = xr.DataArray(aice, dims=('time', 'nod2'), coords={'time': days}, name='a_ice')
        self.monthly = lambda v: xr.DataArray(v, dims=('time', 'nod2'), coords={'time': months}, name='x',
                                              attrs={'units': '1'})

    def run_step(self, data, **rule):
        with patch.object(CUSTOM, '_load_secondary_mf', return_value=self.aice):
            return CUSTOM.combine_with_ice_concentration(data, Rule(**rule))

    def test_pond_fraction_of_ice_area(self):
        out = self.run_step(self.monthly([[0.1, 0.0], [0.0, 0.0]]), ice_concentration_operation='divide')
        np.testing.assert_allclose(out.values, [[0.2, np.nan], [np.nan, np.nan]])
        self.assertEqual(list(out.time.values), list(self.monthly([[0, 0], [0, 0]]).time.values))

    def test_snowfall_onto_ice_is_weighted_and_masked(self):
        out = self.run_step(self.monthly([[2e-8, 2e-8], [2e-8, 2e-8]]), ice_concentration_operation='multiply',
                            ice_concentration_mask=True)
        np.testing.assert_allclose(out.values, [[1e-8, np.nan], [np.nan, np.nan]])

    def test_missing_concentration_record_fails(self):
        with self.assertRaisesRegex(ValueError, 'No sea-ice concentration'):
            self.aice = self.aice.isel(time=slice(0, 31))
            self.run_step(self.monthly([[1., 1.], [1., 1.]]), ice_concentration_operation='divide')

    def test_snow_heat_content_uses_model_snow_density(self):
        m_snow = xr.DataArray([[0.1, 0.0]], dims=('time', 'nod2'), name='m_snow')
        out = CUSTOM.compute_sisnhc(m_snow, Rule(rho_snow=290., L_f=334000., model_variable='sisnhc'))
        np.testing.assert_allclose(out.values, [[-0.1 * 290 * 334000., 0.]])
        self.assertIn('*m_snow,', out.attrs['processing_note'])

    def test_snow_heat_content_is_per_grid_cell_in_both_frequencies(self):
        # CMIP7: "divided by grid-cell area" (F82); h_snow is per ice-covered area.
        for frequency in ('mon', 'day'):
            with self.subTest(frequency=frequency):
                rule = reviewed(f'seaIce.sisnhc.tavg-u-hxy-si.{frequency}.glb')
                self.assertEqual(rule['model_variable'], 'm_snow')
                self.assertRegex(rule['inputs'][0]['pattern'], '^m_snow')

    def test_ice_heat_content_scales_with_grid_cell_ice_volume(self):
        m_ice = xr.DataArray([[1.0, 0.0]], dims=('time', 'nod2'))
        ist = xr.DataArray([[263.15, 271.]], dims=('time', 'nod2'))
        sss = xr.DataArray([[34., 34.]], dims=('time', 'nod2'))
        with patch.object(CUSTOM, '_load_secondary_mf', side_effect=[ist, sss]):
            out = CUSTOM.compute_sihc(m_ice, Rule(model_variable='sihc'))
        t_mean = (263.15 + 273.15 - 0.054 * 34) / 2
        np.testing.assert_allclose(out.values, [[910. * (2090. * (t_mean - 273.15) - 334000.), 0.]])

    def test_catalogue_routes_are_released(self):
        expected = {'seaIce.sihc.tavg-u-hxy-sea.mon.glb': ('F14', 'm_ice_day'),
                    'seaIce.sisnhc.tavg-u-hxy-si.day.glb': ('F10', 'm_snow'),
                    'seaIce.simpconc.tavg-u-hxy-si.mon.glb': ('F21', 'apnd'),
                    'seaIce.prsn.tavg-u-hxy-si.mon.glb': ('F56', 'snow')}
        for compound, (finding, stream) in expected.items():
            with self.subTest(compound=compound):
                rule = reviewed(compound)
                self.assertIn(stream, rule['inputs'][0]['pattern'])
                actions = {r['id']: r['action'] for r in rule['lr_scientific_review']}
                self.assertEqual(actions[finding], 'repaired_recipe')
        with self.assertRaisesRegex(ValueError, 'F21'):
            review_document({'rules': [dict(compound_name='seaIce.simpeffconc.tavg-u-hxy-si.mon.glb')]},
                            IDENTITY, CONFIG)


class IceShelfTests(unittest.TestCase):
    def test_fixed_and_monthly_ice_shelf_percentage(self):
        with tempfile.TemporaryDirectory() as tmp:
            mesh, _ = mesh_files(tmp)
            rule = Rule(grid_file=str(mesh), model_variable='sftflf')
            fx = CUSTOM.compute_ice_shelf_area_percent(xr.open_dataset(mesh), rule)
            np.testing.assert_allclose(fx.values, [0., 100.])
            fw = xr.DataArray(np.ones((12, 2)), dims=('time', 'nod2'), name='fw')
            mon = CUSTOM.compute_ice_shelf_area_percent(fw, Rule(grid_file=str(mesh), model_variable='fw'))
            np.testing.assert_allclose(mon.values, np.tile([0., 100.], (12, 1)))
            self.assertEqual(mon.attrs['units'], '%')

    def test_inverted_or_inconsistent_mask_value_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            mesh, _ = mesh_files(tmp)
            with self.assertRaisesRegex(ValueError, 'does not mark Antarctic'):
                CUSTOM.compute_ice_shelf_area_percent(xr.open_dataset(mesh), Rule(grid_file=str(mesh),
                                                                                   cavity_mask_value=0))

    def test_land_ice_flux_only_on_cavity_nodes(self):
        with tempfile.TemporaryDirectory() as tmp:
            mesh, _ = mesh_files(tmp)
            fw = xr.DataArray([[1e-6, -5e-8]], dims=('time', 'nod2'), name='fw', attrs={'units': 'm s-1'})
            kept = CUSTOM.keep_ice_shelf_cavity_nodes(fw, Rule(grid_file=str(mesh)))
            out = CUSTOM.scale_by_constant(kept, Rule(scale_factor=-1000., scaled_units='kg m-2 s-1'))
            np.testing.assert_allclose(out.values, [[0., 5e-5]])

    def test_catalogue_rules(self):
        for compound, stream in (('landIce.sftflf.ti-u-hxy-u.fx.glb', 'mesh.nc'),
                                 ('landIce.sftflf.tavg-u-hxy-u.mon.glb', 'fw\\.fesom'),
                                 ('ocean.flandice.tavg-u-hxy-sea.mon.glb', 'fw\\.fesom'),
                                 ('ocean.flandice.tavg-u-hxy-sea.3hr.glb', 'fw_3h\\.fesom')):
            with self.subTest(compound=compound):
                rule = reviewed(compound)
                self.assertTrue(rule['inputs'][0]['pattern'].startswith(stream))


class OceanDerivedTests(unittest.TestCase):
    def test_open_water_weighted_monthly_mean(self):
        days, _ = daily_and_monthly()
        hours = [days[0] + timedelta(hours=h - 12 + 0.5) for h in range(59 * 24)]
        hourly = xr.DataArray(np.tile(np.r_[np.zeros(12), np.full(12, 200.)], 59)[:, None] * [1., 1.],
                              dims=('time', 'cell'), coords={'time': hours}, name='rsds')
        aice = np.zeros((59, 2)); aice[:10, 0] = 1.0; aice[10:31, 0] = 0.5
        aice = xr.DataArray(aice, dims=('time', 'nod2'), coords={'time': days}, name='a_ice')
        with patch.object(CUSTOM, '_load_secondary_mf', return_value=aice):
            daily = CUSTOM.reduce_to_ice_concentration_records(hourly, Rule())
            np.testing.assert_allclose(daily.values, 100.)
            daily = daily.rename(cell='nod2') * xr.DataArray([[1.] * 2] * 10 + [[1., 1.]] * 21 + [[3., 3.]] * 28,
                                                             dims=('time', 'nod2'))
            monthly = CUSTOM.open_water_weighted_monthly_mean(daily, Rule())
        self.assertEqual(monthly.sizes['time'], 2)
        np.testing.assert_allclose(monthly.values, [[100., 100.], [300., 300.]])
        aice[:31, 0] = 1.0
        with patch.object(CUSTOM, '_load_secondary_mf', return_value=aice):
            monthly = CUSTOM.open_water_weighted_monthly_mean(daily, Rule())
        self.assertTrue(np.isnan(monthly.values[0, 0]))

    def test_catalogue_rules(self):
        for compound, stream in (('ocean.tauuo.tavg-u-hxy-sea.3hr.glb', 'tx_sur_3h'),
                                 ('ocean.tauvo.tavg-u-hxy-sea.3hr.glb', 'ty_sur_3h'),
                                 ('ocean.mlotst.tmax-u-hxy-sea.mon.glb', 'MLD4'),
                                 ('ocean.mlotst.tmin-u-hxy-sea.mon.glb', 'MLD4')):
            with self.subTest(compound=compound):
                self.assertTrue(reviewed(compound)['inputs'][0]['pattern'].startswith(stream))


class ZostogaTests(unittest.TestCase):
    def files(self, tmp, warming):
        mesh, diag = mesh_files(tmp)
        out = Path(tmp) / 'outdata'; out.mkdir()
        times = [cftime.DatetimeGregorian(2001, m, 15) for m in (1, 2)]
        def write(name, year, values, t=times):
            xr.Dataset({name: (('time', 'nod2', 'nz'), values)},
                       coords={'time': t, 'nz': [5., 20., 45.]}).to_netcdf(out / f'{name}.fesom.{year}.nc')
        base = np.array([[10., 5., 2.], [np.nan, 0., -1.]])
        write('temp', 1990, np.stack([base, base]), [cftime.DatetimeGregorian(1990, m, 15) for m in (1, 2)])
        write('temp', 2001, np.stack([base, base + warming]))
        write('salt', 2001, np.full((2, 2, 3), 35.))
        write('hnode', 2001, np.stack([[[10., 20., 30.], [np.nan, 20., 30.]]] * 2))
        rule = Rule(model_variable='zostoga', grid_file=str(mesh), volume_area_file=str(diag),
                    salt_path=str(out), salt_pattern=r'salt\.fesom\.2001\.nc', salt_variable='salt',
                    hnode_path=str(out), hnode_pattern=r'hnode\.fesom\.2001\.nc', hnode_variable='hnode',
                    zostoga_reference_path=str(out), zostoga_reference_pattern=r'temp\.fesom\.(?:1990)\.nc$')
        with xr.open_dataset(out / 'temp.fesom.2001.nc', use_cftime=True) as ds:
            temp = ds['temp'].load()
        return temp, rule

    def test_fixed_reference_gives_zero_then_rise_on_warming(self):
        with tempfile.TemporaryDirectory() as tmp:
            temp, rule = self.files(tmp, 1.0)
            CUSTOM._load_secondary_mf_clear_cache()
            out = CUSTOM.compute_zostoga_fixed_reference(temp, rule)
        self.assertEqual(out.sizes['time'], 2)
        self.assertAlmostEqual(float(out[0]), 0.0, places=12)
        # Thermal expansion ~1.7e-4 per K at 10 C; the column (60 m) and area
        # weights give a few millimetres for 1 K over the surface area of 9.
        self.assertGreater(float(out[1]), 1e-3)
        self.assertLess(float(out[1]), 5e-2)

    def test_review_freezes_one_reference_for_all_tasks(self):
        rule = reviewed('ocean.zostoga.tavg-u-hm-sea.mon.glb')
        self.assertEqual(rule['zostoga_reference_years'], [2690, 2699])
        self.assertTrue(rule['zostoga_reference_pattern'].startswith('temp\\.fesom\\.(?:2690|2691'))
        self.assertIn('repaired_recipe', {r['action'] for r in rule['lr_scientific_review']})
        path, raw = catalogue_rule('ocean.zostoga.tavg-u-hm-sea.mon.glb')
        one = dict(yaml.safe_load(path.read_text()), rules=[copy.deepcopy(raw)])
        out = review_document(one, IDENTITY, dict(CONFIG, zostoga_reference_years=[2840, 2849]))['rules'][0]
        self.assertIn('2849', out['zostoga_reference_pattern'])
        self.assertEqual(out['zostoga_reference_path'], raw['inputs'][0]['path'])

    def test_reference_from_another_run(self):
        path, raw = catalogue_rule('ocean.zostoga.tavg-u-hm-sea.mon.glb')
        one = dict(yaml.safe_load(path.read_text()), rules=[copy.deepcopy(raw)])
        control = '/runs/esm-piControl/outdata/fesom'
        out = review_document(one, IDENTITY, dict(CONFIG, zostoga_reference_years=[3240, 3249],
                                                  zostoga_reference_path=control))['rules'][0]
        self.assertEqual(out['zostoga_reference_path'], control)
        self.assertTrue(out['zostoga_reference_pattern'].startswith('temp\\.fesom\\.(?:3240|3241'))
        self.assertIn('3249', out['zostoga_reference_pattern'])
        # The experiment's own temperature stays the primary input.
        self.assertNotEqual(out['inputs'][0]['path'], control)


class Teos10Tests(unittest.TestCase):
    def test_conversions_match_gsw(self):
        import gsw
        with tempfile.TemporaryDirectory() as tmp:
            mesh, _ = mesh_files(tmp)
            sp = xr.DataArray(np.full((1, 2, 3), 35.), dims=('time', 'nod2', 'nz'),
                              coords={'nz': [5., 20., 45.]}, name='salt').chunk()
            p = gsw.p_from_z(-np.array([5., 20., 45.]), np.array([[-50.], [-75.]]))
            lon, lat = np.array([[0.], [10.]]), np.array([[-50.], [-75.]])
            for target, function in (('absolute_salinity', gsw.SA_from_SP), ('preformed_salinity', gsw.Sstar_from_SP)):
                out = CUSTOM.convert_to_teos10(sp, Rule(grid_file=str(mesh), teos10_variable=target))
                np.testing.assert_allclose(out.values[0], function(35., p, lon, lat))
                self.assertEqual(out.dims, sp.dims)
            theta = sp.copy(data=np.full((1, 2, 3), 10.)).rename('temp')
            with patch.object(CUSTOM, '_load_secondary_mf', return_value=sp):
                ct = CUSTOM.convert_to_teos10(theta, Rule(grid_file=str(mesh), teos10_variable='conservative_temperature'))
            np.testing.assert_allclose(ct.values[0], gsw.CT_from_pt(gsw.SA_from_SP(35., p, lon, lat), 10.))
            self.assertNotAlmostEqual(float(ct.values[0, 0, 0]), 10.0, places=3)

    def test_catalogue_rules(self):
        for compound, target in (('ocean.absscint.tavg-op4-hxy-sea.mon.glb', 'absolute_salinity'),
                                 ('ocean.pfscint.tavg-op4-hxy-sea.mon.glb', 'preformed_salinity'),
                                 ('ocean.chcint.tavg-op4-hxy-sea.mon.glb', 'conservative_temperature')):
            with self.subTest(compound=compound):
                rule = reviewed(compound)
                self.assertEqual(rule['teos10_variable'], target)
                self.assertAlmostEqual(rule['scale_factor'] / (4111624. if 'chcint' in compound else 1.03), 1., 6)


class OverburdenTests(unittest.TestCase):
    def test_surface_and_bottom_pressure(self):
        _, months = daily_and_monthly()
        days, _ = daily_and_monthly()
        # Regular-grid monthly msl, periodic in longitude: 1e5 + 100*lat at the nodes.
        lat, lon = np.array([-80., -40.]), np.array([5., 185.])
        field = 1.0e5 + 100. * lat[:, None] + 0. * lon[None, :]
        sp = xr.DataArray(np.stack([field, field]), dims=('time', 'lat', 'lon'),
                          coords={'time': [cftime.DatetimeGregorian(2001, 1, 16), cftime.DatetimeGregorian(2001, 2, 14)],
                                  'lat': lat, 'lon': lon})
        m_ice = xr.DataArray([[1.0, 0.0], [2.0, 0.0]], dims=('time', 'nod2'), coords={'time': months})
        m_snow = xr.DataArray(np.r_[np.full((31, 2), 0.2), np.zeros((28, 2))] * [1., 0.], dims=('time', 'nod2'),
                              coords={'time': days})
        pbo = xr.DataArray([[4.0e7, 1.0e6], [4.0e7, 1.0e6]], dims=('time', 'nod2'), coords={'time': months},
                           name='pbo', attrs={'units': 'Pa'})
        loads = {'atm_pressure_path': sp, 'mice_path': m_ice, 'msnow_path': m_snow}
        with tempfile.TemporaryDirectory() as tmp:
            mesh, _ = mesh_files(tmp)
            with patch.object(CUSTOM, '_load_secondary_mf', side_effect=lambda rule, key, *a: loads[key]):
                surface = CUSTOM.compute_overburden_pressure(pbo, Rule(grid_file=str(mesh), overburden_mode='surface'))
                bottom = CUSTOM.compute_overburden_pressure(pbo, Rule(grid_file=str(mesh), overburden_mode='bottom'))
        g = 9.81
        atm = 1e5 + 100. * np.array([-50., -75.])
        expected = np.array([[atm[0] + g * (910 * 1.0 + 290 * 0.2), atm[1] + 1030 * g * 10.],
                             [atm[0] + g * 910 * 2.0, atm[1] + 1030 * g * 10.]])
        np.testing.assert_allclose(surface.values, expected)
        np.testing.assert_allclose(bottom.values, expected + pbo.values)
        self.assertEqual(surface.attrs['units'], 'Pa')

    def test_catalogue_rules(self):
        for compound, mode, finding in (('ocean.pso.tavg-u-hxy-sea.mon.glb', 'surface', 'F30'),
                                        ('ocean.pbo.tavg-u-hxy-sea.mon.glb', 'bottom', 'F31')):
            with self.subTest(compound=compound):
                rule = reviewed(compound)
                self.assertEqual(rule['overburden_mode'], mode)
                self.assertEqual({r['id']: r['action'] for r in rule['lr_scientific_review']}[finding],
                                 'repaired_recipe')


class BasinTransportTests(unittest.TestCase):
    """Decomposition identities on a two-triangle mesh with a patched geometry."""

    def run_component(self, component, temp_nodes, u, v, bu, bv):
        mesh = SimpleNamespace(e_i=np.array([[0, 1, 2], [1, 3, 2]]), n_y=np.array([-1., -1., 2., 2.]), n2dn=4)
        mdiag = xr.Dataset({
            'edges': (('n2', 'edg_n'), np.array([[0, 1, 1], [2, 2, 3]])),
            'edge_tri': (('n2', 'edg_n'), np.array([[0, 0, 1], [-1, 1, -1]])),
            'edge_dx_lr': (('n2', 'edg_n'), np.array([[3., 2., 4.], [0., 5., 0.]])),
            'edge_dy_lr': (('n2', 'edg_n'), np.array([[1., -1., 2.], [0., 1., 0.]])),
        })
        months = [cftime.DatetimeGregorian(2001, 1, 15)]
        temp = xr.DataArray(temp_nodes[None], dims=('time', 'nod2', 'nz'), coords={'time': months}, name='temp')
        elem_t = temp_nodes[mesh.e_i].mean(axis=1)
        elem = lambda a: xr.DataArray(np.asarray(a, dtype=float)[None], dims=('time', 'elem', 'nz'),
                                      coords={'time': months})
        fields = {'u': elem(u), 'v': elem(v), 'bolus_u': elem(bu), 'bolus_v': elem(bv),
                  'tracer_u': elem((np.asarray(u) + bu) * elem_t), 'tracer_v': elem((np.asarray(v) + bv) * elem_t)}
        with tempfile.TemporaryDirectory() as tmp:
            xr.Dataset({'depth_bnds': ('nlev_bnds', [0., 10., 30.])}).to_netcdf(Path(tmp) / 'mesh.nc')
            rule = Rule(model_variable='temp', transport_component=component, transport_tracer='temp',
                        mesh_path=tmp, grid_file=str(Path(tmp) / 'mesh.nc'))
            with patch('tripyview.load_mesh_fesom2', return_value=mesh), \
                    patch.object(CUSTOM, '_build_tripyview_mdiag', return_value=mdiag), \
                    patch.object(CUSTOM, '_basin_edges_and_nodes', return_value=(np.ones(3, bool), mesh.n_y)), \
                    patch('shapefile.Reader', return_value=None), \
                    patch.object(CUSTOM, '_load_secondary_mf', side_effect=lambda r, key, *a: fields[key[:-5]]):
                return CUSTOM.compute_basin_transport_component(temp, rule)['temp']

    def test_overturning_plus_gyre_is_the_online_total(self):
        temp = np.array([[10., 2.], [12., 3.], [20., 4.], [8., 1.]])
        u, v = [[0.1, 0.0], [0.2, -0.1]], [[0.3, 0.1], [-0.2, 0.05]]
        bu, bv = np.array([[0.01, 0.0], [0.0, 0.02]]), np.array([[0.0, 0.01], [0.02, 0.0]])
        parts = {c: self.run_component(c, temp, u, v, bu, bv) for c in ('overturning', 'gyre', 'bolus')}
        line = {k: float(x.sel(lat=0.5).isel(time=0, basin=2)) for k, x in parts.items()}
        self.assertNotAlmostEqual(line['gyre'], 0.0)
        uniform = self.run_component('gyre', np.full((4, 2), 5.), u, v, bu, bv)
        np.testing.assert_allclose(uniform.sel(lat=0.5).values, 0.0, atol=1e-6)
        self.assertTrue(np.isnan(float(parts['overturning'].sel(lat=60.5).isel(time=0, basin=2))))
        zero_bolus = self.run_component('bolus', temp, u, v, 0 * bu, 0 * bv)
        np.testing.assert_allclose(zero_bolus.sel(lat=0.5).values, 0.0)

    def test_catalogue_rules(self):
        for compound in ('ocean.htovovrt.tavg-u-hyb-sea.mon.glb', 'ocean.htovgyre.tavg-u-hyb-sea.mon.glb',
                         'ocean.sltovovrt.tavg-u-hyb-sea.mon.glb', 'ocean.sltovgyre.tavg-u-hyb-sea.mon.glb',
                         'ocean.hfbasinpadv.tavg-u-hyb-sea.mon.glb', 'ocean.hfbasinpmadv.tavg-u-hyb-sea.mon.glb'):
            with self.subTest(compound=compound):
                self.assertEqual(reviewed(compound)['grid_label'], 'g239')


class SnowIceInterfaceTests(unittest.TestCase):
    def test_interface_temperature_and_snow_cover(self):
        ist = xr.DataArray([[250., 260., 255.]], dims=('time', 'nod2'), name='ist')
        h = xr.DataArray([[2.0, 1.0, 0.0]], dims=('time', 'nod2'))
        hsn = xr.DataArray([[0.0, 0.31, 0.2]], dims=('time', 'nod2'))
        sss = xr.DataArray([[34., 34., 34.]], dims=('time', 'nod2'))
        loads = {'hice_path': h, 'hsnow_path': hsn, 'sss_path': sss}
        with patch.object(CUSTOM, '_load_secondary_mf', side_effect=lambda rule, key, *a: loads[key]):
            out = CUSTOM.compute_sitempsnic(ist, Rule())
        tf = -0.0575 * 34 + 1.7105e-3 * 34 ** 1.5 - 2.155e-4 * 34 ** 2 + 273.15
        expected = tf + (260. - tf) * 1.0 / (1.0 + 2.1656 / 0.31 * 0.31)
        np.testing.assert_allclose(out.values, [[250., expected, np.nan]])
        cover = CUSTOM.compute_snow_cover_percent(xr.DataArray([[0.0, 0.0005, 0.002, np.nan]], dims=('time', 'nod2')),
                                                  Rule())
        np.testing.assert_allclose(cover.values, [[0., 0., 100., np.nan]])

    def test_catalogue_rules(self):
        self.assertTrue(reviewed('seaIce.sitempsnic.tavg-u-hxy-si.mon.glb')['inputs'][0]['pattern'].startswith('ist'))
        self.assertTrue(reviewed('seaIce.snc.tavg-u-hxy-si.mon.glb')['inputs'][0]['pattern'].startswith('h_snow'))


if __name__ == '__main__':
    unittest.main()
