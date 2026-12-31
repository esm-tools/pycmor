"""Resolved plus parameterized transport (msftm, umo, vmo, wmo) and the monthly half-level pressure."""
import importlib.util
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

import numpy as np
import xarray as xr
import yaml

FULL = Path(__file__).resolve().parents[1]
REPO = FULL.parents[1]
SPEC = importlib.util.spec_from_file_location('custom_steps_under_test', REPO / 'examples/custom_steps.py')
CUSTOM = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CUSTOM)


class Rule(dict):
    __getattr__ = dict.get


def catalogue(name):
    os.environ.setdefault('PYCMOR_HOME', str(REPO))
    return yaml.safe_load((FULL.parent / name).read_text())


def rule_and_steps(doc, compound):
    rule = next(r for r in doc['rules'] if r['compound_name'] == compound)
    return rule, next(p for p in doc['pipelines'] if p['name'] == rule['pipelines'][0])['steps']


class ResidualTransport(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.time = xr.date_range('2000-01-15', periods=2, freq='30D', use_cftime=True)
        # Two triangles on 4 nodes, 3 layers. Triangle 0 has all layers, triangle 1 only the upper two.
        # A third triangle starts below an ice shelf (layer 1).
        xr.Dataset({
            'face_nodes': (('n3', 'elem'), np.array([[1, 2, 1], [2, 3, 2], [3, 4, 4]])),
            'elem_area': ('elem', [1., 3., 2.]), 'nlevels': ('elem', [4, 3, 4]), 'ulevels': ('elem', [1, 1, 2]),
            'nod_area': (('nz', 'nod2'), np.ones((4, 4)))}).to_netcdf(self.dir / 'diag.nc')

    def tearDown(self):
        CUSTOM._load_secondary_mf_clear_cache()
        self.tmp.cleanup()

    def bolus(self, values, dims, time=None):
        xr.Dataset({'b': (('time',) + dims, values)}, coords={'time': self.time if time is None else time}).to_netcdf(
            self.dir / 'b.fesom.2000.nc')
        return Rule(bolus_path=str(self.dir), bolus_pattern=r'b\.fesom\.\d{4}\.nc', bolus_variable='b',
                    bolus_mesh_file=str(self.dir / 'diag.nc'), model_variable='msftmz', resolved_variable='w')

    def test_element_velocity_goes_to_the_nodes_like_unod(self):
        b = np.broadcast_to(np.array([[10.], [20.], [40.]]), (2, 3, 3)) * np.array([1., 2.])[:, None, None]
        rule = self.bolus(b, ('elem', 'nz'))
        u = xr.DataArray(np.ones((2, 3, 4)), dims=('time', 'nz1', 'nod2'), coords={'time': self.time}, name='unod')
        u[:, 2, 3] = np.nan
        out = CUSTOM.add_bolus_velocity(u, rule)
        self.assertEqual(out.dims, u.dims)
        self.assertEqual(out.name, 'unod')
        # node 0: triangles 0 (area 1) and 2 (area 2, not in layer 0)
        np.testing.assert_allclose(out[0, :, 0], 1 + np.array([10., 30., 30.]))
        # node 1: all three; triangle 1 not in layer 2
        np.testing.assert_allclose(out[0, :, 1], 1 + np.array([17.5, 150 / 6, 30.]))
        # node 2: triangles 0 and 1
        np.testing.assert_allclose(out[0, :, 2], 1 + np.array([17.5, 17.5, 10.]))
        np.testing.assert_allclose(out[1, :2, 3], 1 + 2 * np.array([20., 28.]))
        self.assertTrue(np.isnan(out[0, 2, 3]))

    def test_node_velocity_of_a_dataset(self):
        rule = self.bolus(np.full((2, 4, 4), .5), ('nod2', 'nz'))
        w = xr.Dataset({'w': (('time', 'nz', 'nod2'), np.ones((2, 4, 4)))}, coords={'time': self.time})
        out = CUSTOM.add_bolus_velocity(w, rule)
        self.assertEqual(out['w'].dims, ('time', 'nz', 'nod2'))
        np.testing.assert_allclose(out['w'], 1.5)

    def test_other_months_or_levels_are_refused(self):
        u = xr.DataArray(np.ones((2, 4, 4)), dims=('time', 'nz', 'nod2'), coords={'time': self.time}, name='w')
        rule = self.bolus(np.ones((2, 4, 4)), ('nod2', 'nz'),
                          xr.date_range('2000-05-15', periods=2, freq='30D', use_cftime=True))
        with self.assertRaisesRegex(ValueError, 'same months'):
            CUSTOM.add_bolus_velocity(u, rule)
        CUSTOM._load_secondary_mf_clear_cache()
        with self.assertRaisesRegex(ValueError, 'levels'):
            CUSTOM.add_bolus_velocity(u.isel(nz=slice(0, 3)), self.bolus(np.ones((2, 4, 4)), ('nod2', 'nz')))

    def test_wmo_needs_the_area_of_every_depth(self):
        w = xr.DataArray(np.ones((4, 4)), dims=('nz1', 'nod2'), name='w')
        with self.assertRaisesRegex(ValueError, 'volume_area_file'):
            CUSTOM.compute_vertical_mass_transport(w, Rule())
        with self.assertRaisesRegex(ValueError, 'nod_area has shape'):
            CUSTOM.compute_vertical_mass_transport(w.isel(nz1=slice(0, 3)),
                                                   Rule(volume_area_file=str(self.dir / 'diag.nc')))

    def test_catalogue(self):
        core = catalogue('core_ocean/cmip7xml_awiesm3-lr_ocean.yaml')
        lrcs = catalogue('lrcs_ocean/cmip7xml_awiesm3-lr_lrcs_ocean.yaml')
        for doc, compound, part, after in (
                (core, 'ocean.umo.tavg-ol-hxy-sea.mon.glb', 'bolus_u', ':compute_mass_transport'),
                (core, 'ocean.vmo.tavg-ol-hxy-sea.mon.glb', 'bolus_v', ':compute_mass_transport'),
                (core, 'ocean.wmo.tavg-ol-hxy-sea.mon.glb', 'bolus_w', ':compute_vertical_mass_transport'),
                (lrcs, 'ocean.sfx.tavg-ol-hxy-sea.mon.glb', 'bolus_u', ':compute_salt_transport'),
                (lrcs, 'ocean.sfy.tavg-ol-hxy-sea.mon.glb', 'bolus_v', ':compute_salt_transport'),
                (lrcs, 'ocean.sfx.tavg-u-hxy-sea.mon.glb', 'bolus_u', ':compute_salt_transport_integrated'),
                (lrcs, 'ocean.sfy.tavg-u-hxy-sea.mon.glb', 'bolus_v', ':compute_salt_transport_integrated'),
                (lrcs, 'ocean.msftm.tavg-ol-hyb-sea.mon.glb', 'bolus_w', ':compute_msftmz')):
            rule, steps = rule_and_steps(doc, compound)
            self.assertEqual(rule['bolus_variable'], part)
            self.assertRegex(f'{part}.fesom.1990.nc', rule['bolus_pattern'])
            add = next(i for i, s in enumerate(steps) if s.endswith(':add_bolus_velocity'))
            self.assertTrue(steps[add + 1].endswith(after), compound)
        # the parameterized part itself stays the bolus velocity alone
        _, steps = rule_and_steps(lrcs, 'ocean.msftmmpa.tavg-ol-hyb-sea.mon.glb')
        self.assertFalse(any(s.endswith(':add_bolus_velocity') for s in steps))

    def test_basin_transports_turn_the_edges_to_the_frame_of_the_velocity(self):
        lrcs = catalogue('lrcs_ocean/cmip7xml_awiesm3-lr_lrcs_ocean.yaml')
        for name in ('hfbasin', 'sltbasin', 'htovovrt', 'htovgyre', 'sltovovrt', 'sltovgyre', 'hfbasinpadv',
                     'hfbasinpmadv'):
            rule, _ = rule_and_steps(lrcs, f'ocean.{name}.tavg-u-hyb-sea.mon.glb')
            self.assertEqual(rule['edge_frame'], 'geographic', name)

    def test_overturning_has_the_velocity_at_the_bering_strait(self):
        lrcs = catalogue('lrcs_ocean/cmip7xml_awiesm3-lr_lrcs_ocean.yaml')
        for compound, names in (('msftm.tavg-ol', 'u v bolus_u bolus_v'), ('msftmmpa.tavg-ol', 'bolus_u bolus_v'),
                                ('msftm.tavg-rho', 'u v bolus_u bolus_v dens_h'),
                                ('msftmmpa.tavg-rho', 'bolus_u bolus_v dens_h')):
            rule, _ = rule_and_steps(lrcs, f'ocean.{compound}-hyb-sea.mon.glb')
            self.assertEqual(rule['edge_frame'], 'geographic')
            for name in names.split():
                stream = {'dens_h': 'std_dens_H'}.get(name, name)
                self.assertRegex(f'{stream}.fesom.1990.nc', f"^{rule[f'{name}_pattern']}$")
                self.assertEqual(rule[f'{name}_variable'], stream)
                self.assertTrue(rule[f'{name}_path'])

    def test_edge_vectors_in_the_geographic_frame(self):
        lon, lat = np.array([10., 12., 11., 13.]), np.array([40., 40., 42., 42.])
        rng = np.random.default_rng(1)
        cross = rng.normal(size=(4, 3)) * 1e4
        cross[2:, 0] = np.nan
        links = np.array([[1., 1., 2.], [np.nan, 2., 1.]])
        xr.Dataset({
            'face_nodes': (('n3', 'elem'), np.array([[1, 2], [2, 4], [3, 3]])),
            'edge_nodes': (('n2', 'edg_n'), np.array([[1, 2, 3], [2, 3, 4]])),
            'edge_face_links': (('n2', 'edg_n'), links), 'edge_cross_dxdy': (('n4', 'edg_n'), cross),
            'lon': ('nod2', lon), 'lat': ('nod2', lat)}).to_netcdf(self.dir / 'edges.nc')
        mesh = SimpleNamespace(n_x=lon, n_y=lat)
        stored = CUSTOM._build_tripyview_mdiag(mesh, self.dir / 'edges.nc')
        np.testing.assert_array_equal(stored['edge_dx_lr'], cross[[0, 2]])
        turned = CUSTOM._build_tripyview_mdiag(mesh, self.dir / 'edges.nc', 'geographic')
        self.assertTrue(np.isnan(turned['edge_dx_lr'][1, 0]))
        # A velocity turned like the edges gives the same flux through them.
        faces = np.array([[0, 1], [1, 3], [2, 2]])
        coeffs = CUSTOM._fesom_vector_r2g_coeffs(*CUSTOM._spherical_centroids(lon, lat, faces))
        u, v = np.array([.3, -.1]), np.array([.2, .4])
        ug, vg = CUSTOM._rotate_pair(u, v, coeffs)
        self.assertGreater(np.abs(ug - u).max(), .01)
        for side, edges in ((0, slice(0, 3)), (1, slice(1, 3))):
            e = (links[side, edges] - 1).astype(int)
            flux = [a[e] * m['edge_dy_lr'].values[side, edges] - b[e] * m['edge_dx_lr'].values[side, edges]
                    for a, b, m in ((u, v, stored), (ug, vg, turned))]
            np.testing.assert_allclose(flux[1], flux[0], rtol=1e-10)
        with self.assertRaisesRegex(ValueError, 'edge_frame'):
            CUSTOM._build_tripyview_mdiag(mesh, self.dir / 'edges.nc', 'geo')

    def test_monthly_half_level_pressure_is_the_mean_pressure_on_the_half_levels(self):
        doc = catalogue('cap7_atm/cmip7xml_awiesm3-lr_cap7_atm.yaml')
        rule, steps = rule_and_steps(doc, 'atmos.phalf.tavg-alh-hxy-u.mon.glb')
        self.assertRegex('atmos_1h_sfc_sp_1990-1990.nc', rule['inputs'][0]['pattern'])
        names = [s.rsplit(':', 1)[-1].rsplit('.', 1)[-1] for s in steps]
        self.assertLess(names.index('timeavg'), names.index('oifs_half_level_pressure'))
        self.assertLess(names.index('oifs_half_level_pressure'), names.index('add_hybrid_sigma_coordinate'))

    def test_daily_half_level_pressure_reads_the_hourly_mean_ps_and_three_hourly_is_excluded(self):
        doc = catalogue('cap7_atm/cmip7xml_awiesm3-lr_cap7_atm.yaml')
        rule, steps = rule_and_steps(doc, 'atmos.phalf.tavg-alh-hxy-u.day.glb')
        self.assertRegex('atmos_1h_sfc_sp_1990-1990.nc', rule['inputs'][0]['pattern'])
        # The formula term ps is that of the pressure itself.
        self.assertEqual(rule['ps_pattern'], rule['inputs'][0]['pattern'])
        self.assertTrue(any(s.endswith('oifs_half_level_pressure') for s in steps))
        # The request exempts eta-coordinate models; ap, b and the 3-hourly ps give it.
        compound = 'atmos.phalf.tpt-alh-hxy-u.3hr.glb'
        self.assertNotIn(compound, {r['compound_name'] for r in doc['rules']})
        excluded = yaml.safe_load((FULL / 'config/exclusions.yaml').read_text())['exclusions']
        self.assertEqual(excluded[compound]['category'], 'not_simulated')


if __name__ == '__main__':
    unittest.main()
