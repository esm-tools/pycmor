"""Water flux under ice shelves (F104), sea-ice water fluxes (F105), layers from the ice base (F106),
fire emission factors (F107) (Jan, 2027-01-02)."""

from pathlib import Path
import sys
import tempfile
import unittest

import numpy as np
import xarray as xr

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent / 'rules')]
import ocean_validation
from test_ocean_seaice_gap_rules import CUSTOM, LR, REVIEW, Rule, catalogue_rule, mesh_files, reviewed

FINDINGS = {f['id']: f for f in REVIEW['findings']}


class WaterFluxTests(unittest.TestCase):
    def test_ice_shelf_nodes_get_their_own_factor(self):
        fw = xr.DataArray(np.array([[1.0, 2.0], [np.nan, 3.0]], dtype='f4'), dims=('time', 'nod2'), name='fw').chunk(
            {'time': 1}
        )
        with tempfile.TemporaryDirectory() as tmp:
            mesh, _ = mesh_files(tmp)
            rule = Rule(
                grid_file=str(mesh), scale_factor=-1025.0, ice_shelf_scale_factor=-1000.0, scaled_units='kg m-2 s-1'
            )
            out = CUSTOM.scale_by_constant(fw, rule)
            shelf = CUSTOM.scale_by_constant(CUSTOM.keep_ice_shelf_cavity_nodes(fw, rule), Rule(scale_factor=-1000.0))
        np.testing.assert_allclose(out.values, [[-1025.0, -2000.0], [np.nan, -3000.0]])
        np.testing.assert_allclose(shelf.values[:, 1], out.values[:, 1])
        self.assertEqual((out.dims, out.name, out.dtype, out.attrs['units']), (fw.dims, 'fw', fw.dtype, 'kg m-2 s-1'))

    def test_constant_factor_is_unchanged(self):
        data = xr.DataArray([[1.0, np.nan]], dims=('time', 'nod2'), name='x')
        np.testing.assert_allclose(CUSTOM.scale_by_constant(data, Rule(scale_factor=3.0)).values, [[3.0, np.nan]])

    def test_catalogue(self):
        wfo = reviewed('ocean.wfo.tavg-u-hxy-sea.mon.glb')
        self.assertEqual((wfo['scale_factor'], wfo['ice_shelf_scale_factor']), (-1025.0, -1000.0))
        self.assertEqual(
            reviewed('ocean.flandice.tavg-u-hxy-sea.mon.glb')['scale_factor'], wfo['ice_shelf_scale_factor']
        )
        for compound in FINDINGS['F105']['products']:
            with self.subTest(compound=compound):
                self.assertEqual(catalogue_rule(compound)[1]['scale_factor'], 1025.0)
        for finding in ('F104', 'F105', 'F106', 'F107'):
            for compound in FINDINGS[finding]['products']:
                with self.subTest(compound=compound):
                    catalogue_rule(compound)


class LayerTests(unittest.TestCase):
    """Four layers of 200, 200, 400 and 2200 m; node 1 has 400 m of ice shelf, node 2 is land."""

    def integrate(self, **attrs):
        values = np.array([[1.0, 2.0, 3.0, 4.0], [np.nan, np.nan, 3.0, 4.0], [np.nan] * 4], dtype='f4')
        data = xr.DataArray(np.stack([values, values]), dims=('time', 'nod2', 'nz'), name='temp', attrs=attrs).chunk(
            {'time': 1}
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'mesh.nc'
            xr.Dataset(
                {'depth_bnds': ('b', [0.0, 200.0, 400.0, 800.0, 3000.0]), 'depth': ('z', [100.0, 300.0, 600.0, 1900.0])}
            ).to_netcdf(path)
            return CUSTOM.integrate_over_pressure_layers(data, Rule(grid_file=str(path), model_variable='temp')).load()

    def test_layers_start_at_the_ice_base(self):
        out = self.integrate(processing_note='first')
        self.assertEqual(set(out.dims), {'pdepth', 'time', 'nod2'})
        got = out.transpose('time', 'nod2', 'pdepth').values
        open_ocean = [200 + 2 * 100, 2 * 100 + 3 * 300, 3 * 100 + 4 * 1200, 4 * 1000]
        under_ice = [3 * 300, 3 * 100 + 4 * 300, 4 * 1300, 4 * 600]
        for t in range(2):
            np.testing.assert_allclose(got[t], [open_ocean, under_ice, [np.nan] * 4])
        self.assertAlmostEqual(sum(under_ice), 3 * 400 + 4 * 2200)
        self.assertEqual(out.attrs['processing_note'], 'first. ' + CUSTOM._OPLAYER4_ICE_NOTE)

    def test_open_ocean_has_no_note_and_no_value_below_the_floor(self):
        data = xr.DataArray([[[1.0, np.nan, np.nan, np.nan]]], dims=('time', 'nod2', 'nz'), name='salt')
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'mesh.nc'
            xr.Dataset(
                {'depth_bnds': ('b', [0.0, 200.0, 400.0, 800.0, 3000.0]), 'depth': ('z', [100.0, 300.0, 600.0, 1900.0])}
            ).to_netcdf(path)
            out = CUSTOM.integrate_over_pressure_layers(data, Rule(grid_file=str(path), model_variable='salt'))
        np.testing.assert_allclose(out.values.ravel(), [200.0, np.nan, np.nan, np.nan])
        self.assertNotIn('processing_note', out.attrs)


class FireTests(unittest.TestCase):
    def test_factors(self):
        carbon = xr.Dataset({'Total': ('time', [0.488])})
        for species, grams in dict(bc=0.37, ch4=1.94, co=63.0, dms=0.0013, oa=2.62 * 1.6, so2=0.48, nmvoc=3.4).items():
            with self.subTest(species=species):
                out = CUSTOM.compute_fire_emission(carbon, Rule(emission_species=species, model_variable='Total'))
                np.testing.assert_allclose(out['Total'].values, [grams / 1000.0])


class ValidationTests(unittest.TestCase):
    def test_three_hourly_step_and_check_agree(self):
        source = Path(ocean_validation.__file__).read_text()
        self.assertIn("-1000. if upper[node] > 0 else -1025.", source)
        steps = (LR / 'full/rules/ocean_steps.py').read_text()
        self.assertIn("np.where(cavity, -1000.0, -1025.0)", steps)


if __name__ == '__main__':
    unittest.main()
