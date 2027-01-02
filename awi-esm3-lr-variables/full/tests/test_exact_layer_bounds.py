"""Ocean-level products: mesh interfaces as lev_bnds, interface fields on the layers (Pavan, 2026-12-28)."""
import importlib.util
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

import numpy as np
import xarray as xr
import yaml

import full_cmorization as f
from pycmor.awiesm3_lr import exact_vertical_bounds


REPO = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location('layer_custom_steps', REPO / 'examples/custom_steps.py')
CUSTOM = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CUSTOM)
EDGES = np.array([0., 5., 10., 20., 40.])
CENTRES = (EDGES[:-1] + EDGES[1:]) / 2


class Rule(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self, key, default)


def catalogue(name):
    return yaml.safe_load((REPO / 'awi-esm3-lr-variables' / name).read_text())


def steps_of(doc, compound):
    rule = next(r for r in doc['rules'] if r['compound_name'] == compound)
    pipelines = {p['name']: p for p in doc['pipelines']}
    return [s for name in rule['pipelines'] for s in pipelines[name]['steps']]


class ExactLayerBoundsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.mesh_dir = Path(self.tmp.name)
        xr.Dataset({'nz': ('nz', -EDGES), 'nz1': ('nz1', -CENTRES)}).to_netcdf(self.mesh_dir / 'fesom.mesh.diag.nc')
        self.mesh = self.mesh_dir / 'mesh.nc'
        xr.Dataset({'depth': ('level', CENTRES), 'depth_bnds': ('interface', EDGES),
                    'cell_area': ('nod2', [1e6, 2e6])}).to_netcdf(self.mesh)

    def tearDown(self):
        self.tmp.cleanup()

    def doc(self, compound, pipeline):
        return {'rules': [{'compound_name': compound, 'pipelines': [pipeline['name']]}], 'pipelines': [pipeline]}

    def test_default_pipeline_gets_the_mesh_interfaces_before_saving(self):
        doc = self.doc('ocean.thetao.tavg-ol-hxy-sea.mon.glb',
                       {'name': 'full_native_default', 'uses': 'pycmor.core.pipeline.DefaultPipeline'})
        files = f.install_exact_layer_bounds(doc, {'mesh_dir': str(self.mesh_dir)})
        rule = doc['rules'][0]
        self.assertEqual(files, [str(self.mesh_dir / 'fesom.mesh.diag.nc')])
        self.assertTrue(rule['lr_exact_ocean_depth'])
        steps = next(p for p in doc['pipelines'] if p['name'] == rule['pipelines'][0])['steps']
        self.assertEqual(steps[steps.index(f.EXACT_BOUNDS_STEP) + 1], 'pycmor.std_lib.files.save_dataset')

    def test_step_is_not_added_twice_and_other_products_are_untouched(self):
        pipe = {'name': 'p', 'steps': ['a', f.EXACT_BOUNDS_STEP, 'pycmor.std_lib.files.save_dataset']}
        doc = self.doc('ocean.wo.tavg-ol-hxy-sea.mon.glb', pipe)
        f.install_exact_layer_bounds(doc, {'mesh_dir': str(self.mesh_dir)})
        self.assertEqual(doc['pipelines'][-1]['steps'].count(f.EXACT_BOUNDS_STEP), 1)
        for compound in ('ocean.msftm.tavg-ol-hyb-sea.mon.glb', 'ocean.tos.tavg-u-hxy-sea.mon.glb',
                         'atmos.ta.tavg-p19-hxy-air.mon.glb'):
            doc = self.doc(compound, {'name': 'p', 'steps': ['pycmor.std_lib.files.save_dataset']})
            self.assertEqual(f.install_exact_layer_bounds(doc, {'mesh_dir': str(self.mesh_dir)}), [])
            self.assertEqual(doc['rules'][0]['pipelines'], ['p'])

    def test_interface_field_lands_on_the_layers_with_mesh_bounds(self):
        n2 = xr.DataArray(np.array([[1., 1., 3., 5., 5.]]).T * [1, 2], dims=('nz1', 'nod2'), name='N2')
        layers = CUSTOM.average_w_interfaces_to_midpoints(n2, Rule(grid_file=str(self.mesh)))
        np.testing.assert_allclose(layers.values[:, 0], [1., 2., 4., 5.])
        np.testing.assert_allclose(layers.nz1, CENTRES)
        self.assertIn('FESOM w', layers.attrs['processing_note'])
        noted = CUSTOM.average_w_interfaces_to_midpoints(n2, Rule(grid_file=str(self.mesh), layer_mean_note='N2'))
        self.assertEqual(noted.attrs['processing_note'], 'N2')
        out = exact_vertical_bounds(layers, Rule(lr_exact_ocean_depth=True,
                                                 ocean_geometry_file=str(self.mesh_dir / 'fesom.mesh.diag.nc')))
        np.testing.assert_array_equal(out.nz1_bnds, np.column_stack((EDGES[:-1], EDGES[1:])))

    def test_interface_field_left_on_the_interfaces_cannot_pass(self):
        w = xr.DataArray(np.zeros(5), dims='lev', coords={'lev': EDGES}, name='w')
        with self.assertRaisesRegex(ValueError, 'tracer centers'):
            exact_vertical_bounds(w, Rule(lr_exact_ocean_depth=True,
                                          ocean_geometry_file=str(self.mesh_dir / 'fesom.mesh.diag.nc')))

    def test_wmo_lands_on_the_layers_once(self):
        area = np.array([4e6, 3e6, 2e6, 1e6, 0.])[:, None] * [1., 1.]
        diag = self.mesh_dir / 'area.nc'
        xr.Dataset({'nod_area': (('nz', 'nod2'), area)}).to_netcdf(diag)
        w = xr.DataArray(np.array([[0., 2., 4., 6., 0.]]).T * [1, 1], dims=('nz1', 'nod2'), name='w')
        rule = Rule(grid_file=str(self.mesh), volume_area_file=str(diag), reference_density=1000.)
        wmo = CUSTOM.compute_vertical_mass_transport(w, rule)
        np.testing.assert_allclose(wmo.values[:, 0], np.array([3., 7., 7., 3.]) * 1000. * 1e6)
        np.testing.assert_allclose(wmo.nz1, CENTRES)

    def test_catalogue_moves_the_interface_fields_onto_the_layers(self):
        lrcs = catalogue('lrcs_ocean/cmip7xml_awiesm3-lr_lrcs_ocean.yaml')
        for compound in ('ocean.obvfsq.tavg-ol-hxy-sea.mon.glb', 'ocean.difvho.tavg-ol-hxy-sea.yr.glb',
                         'ocean.difvso.tavg-ol-hxy-sea.yr.glb'):
            steps = steps_of(lrcs, compound)
            self.assertTrue(steps[2].endswith(':average_w_interfaces_to_midpoints'), compound)
            rule = next(r for r in lrcs['rules'] if r['compound_name'] == compound)
            self.assertIn('FESOM computes ' + rule['model_variable'], rule['layer_mean_note'])
        steps = steps_of(catalogue('core_ocean/cmip7xml_awiesm3-lr_ocean.yaml'), 'ocean.wmo.tavg-ol-hxy-sea.mon.glb')
        self.assertTrue(any(s.endswith(':compute_vertical_mass_transport') for s in steps))
        self.assertFalse(any(s.endswith((':average_w_interfaces_to_midpoints', ':compute_mass_transport')) for s in steps))


if __name__ == '__main__':
    unittest.main()
